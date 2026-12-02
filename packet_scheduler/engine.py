"""离散事件调度仿真引擎。

时间模型
========
- 链路速率归一化为 1 单位/tick，包 size 即完整传输所需 tick 数。
- 时间被划分为固定长度的“轮次（时间片）”，每轮给每个类别独立刷新预算。
- 帧一旦开始传输就不可抢占；一个包可以连续占用链路跨越多轮，
  跨越部分按实际发生的 tick 计入所在轮次的自身预算（可形成负预算/债务）。

三种策略
========
- fixed: 固定份额。每类只能花自己的预算，份额用尽即停，空闲也不挪用。
- borrow: 按剩余期限借用。自身份额用尽时，若队首包剩余裕量
  （deadline - 当前时刻 - size）不超过 urgency_threshold，
  可借用其他类别当前轮未使用的预算；语音优先于数据。
- fifo: 基线对照。所有包共享一条 FIFO 队列，用于展示队首阻塞，
  语音包排在大数据帧后面无法越过它。

丢弃规则（仅语音）
==================
轮到发送时，若包已过期（t >= deadline）或已不可能按时发完
（t + size > deadline），立即丢弃；不发起传输、不扣任何预算，
因此丢弃不可能消耗任何一轮（包括下一轮）的预算。
"""

from __future__ import annotations

import heapq
from collections import deque
from dataclasses import dataclass, field

from .model import DATA, VOICE, Drop, Packet, RoundStat, Segment, Snapshot

FIXED = "fixed"
BORROW = "borrow"
FIFO = "fifo"


@dataclass
class ClassStats:
    arrived: int = 0
    delivered: int = 0
    bytes_sent: int = 0
    dropped: int = 0
    delays: list = field(default_factory=list)
    slacks: list = field(default_factory=list)
    borrowed: int = 0


@dataclass
class SimResult:
    policy: str
    slot: int
    horizon: int
    budgets: dict
    class_stats: dict
    segments: list
    drops: list
    round_stats: list
    snapshots: list
    pending: dict

    @property
    def busy_ticks(self) -> int:
        return sum(s.duration for s in self.segments)

    @property
    def idle_ticks(self) -> int:
        return self.horizon - self.busy_ticks

    def utilization(self) -> float:
        return self.busy_ticks / self.horizon if self.horizon else 0.0

    def table_rows(self):
        rows = []
        for cls in (VOICE, DATA):
            st = self.class_stats[cls]
            avg_delay = sum(st.delays) / st.delivered if st.delivered else 0.0
            avg_slack = sum(st.slacks) / st.delivered if st.delivered else 0.0
            rows.append(
                {
                    "cls": cls,
                    "arrived": st.arrived,
                    "delivered": st.delivered,
                    "dropped": st.dropped,
                    "bytes": st.bytes_sent,
                    "avg_delay": avg_delay,
                    "avg_slack": avg_slack,
                    "borrowed": st.borrowed,
                }
            )
        return rows


class Scheduler:
    def __init__(
        self,
        packets: list[Packet],
        slot: int = 10,
        budgets: dict | None = None,
        policy: str = FIXED,
        urgency_threshold: int = 4,
        horizon: int | None = None,
    ):
        if policy not in (FIXED, BORROW, FIFO):
            raise ValueError(f"未知策略 {policy!r}")
        if slot <= 0:
            raise ValueError("slot 必须为正数")
        self.packets = sorted(packets, key=lambda p: (p.arrival, p.pid))
        self.slot = slot
        self.budgets_cfg = dict(budgets or {VOICE: 4, DATA: 6})
        self.policy = policy
        self.urgency_threshold = urgency_threshold
        if horizon is None:
            last = max((p.arrival for p in self.packets), default=0)
            horizon = ((last // slot) + 3) * slot
        self.horizon = horizon

    # ------------------------------------------------------------------ #
    def run(self) -> SimResult:
        events: list = []
        seq = 0

        def push(now, kind, payload=None):
            nonlocal seq
            # 同时刻事件顺序：轮次边界 < 到达 < 帧完成。
            # 边界必须最先处理：先结算旧轮/刷新预算，再让新到达入队，
            # 最后处理帧完成，避免把边界后新启动的帧误判为跨片。
            order = {"boundary": 0, "arrival": 1, "free": 2}[kind]
            heapq.heappush(events, (now, order, seq, kind, payload))
            seq += 1

        for p in self.packets:
            push(p.arrival, "arrival", p)

        queues = {VOICE: deque(), DATA: deque()}
        shared: deque[Packet] = deque()
        budget = dict(self.budgets_cfg)
        in_flight: tuple[Packet, Segment] | None = None
        cstats = {VOICE: ClassStats(), DATA: ClassStats()}
        for p in self.packets:
            cstats[p.cls].arrived += 1
        segments: list[Segment] = []
        drops: list[Drop] = []
        round_stats: list[RoundStat] = []
        snapshots: list[Snapshot] = []

        cur_round = 0
        cur_stat = RoundStat(
            round_index=0, begin=0, end=self.slot,
            initial_budget=dict(budget),
            own_used={c: 0 for c in budget},
            lent={c: 0 for c in budget},
            debt={c: 0 for c in budget},
        )
        round_stats.append(cur_stat)
        snapshots.append(Snapshot(0, 0, dict(budget)))
        push(self.slot, "boundary")

        def purge_voice(now):
            """丢弃语音队首中已过期或来不及发完的包；不扣预算。"""
            while True:
                if self.policy == FIFO:
                    if not shared or shared[0].cls != VOICE:
                        return
                    pkt = shared[0]
                else:
                    if not queues[VOICE]:
                        return
                    pkt = queues[VOICE][0]
                if now < pkt.deadline and now + pkt.size <= pkt.deadline:
                    return
                reason = (
                    "deadline 已到，过期丢弃"
                    if now >= pkt.deadline
                    else "剩余时间不足以发完整帧，提前丢弃"
                )
                self._drop(pkt, reason, now, cur_round,
                           queues, shared, drops, cur_stat, cstats)

        def select_and_send(now):
            nonlocal in_flight
            if in_flight is not None:
                return
            purge_voice(now)
            if self.policy == FIFO:
                if not shared:
                    return
                pkt = shared.popleft()
                lender, loan = None, 0
            else:
                choice = self._select(now, queues, budget)
                if choice is None:
                    return
                pkt, lender, loan = choice
                queues[pkt.cls].popleft()
            in_flight = self._start(pkt, now, lender, loan, budget,
                                    cur_stat, cstats, segments, push,
                                    self.slot)

        while events:
            now, order, _s, kind, payload = heapq.heappop(events)
            if now >= self.horizon:
                break

            if kind == "arrival":
                pkt: Packet = payload
                (shared if self.policy == FIFO else queues[pkt.cls]).append(pkt)
                select_and_send(now)

            elif kind == "free":
                pkt, seg = in_flight
                assert seg.finish == now
                st = cstats[pkt.cls]
                st.delivered += 1
                st.bytes_sent += pkt.size
                st.delays.append(now - pkt.arrival)
                st.slacks.append(pkt.deadline - now)
                in_flight = None
                select_and_send(now)

            else:  # boundary：轮次（时间片）切换
                cur_round = now // self.slot
                # 1) 先建立新一轮：预算独立刷新，不继承上一轮的余量或债务
                budget = dict(self.budgets_cfg)
                cur_stat = RoundStat(
                    round_index=cur_round, begin=now, end=now + self.slot,
                    initial_budget=dict(budget),
                    own_used={c: 0 for c in budget},
                    lent={c: 0 for c in budget},
                    debt={c: 0 for c in budget},
                )
                round_stats.append(cur_stat)
                snapshots.append(Snapshot(cur_round, now, dict(budget)))
                if now + self.slot <= self.horizon:
                    push(now + self.slot, "boundary")
                # 2) 在途帧不可抢占：越过边界的部分计入新一轮自身预算。
                #    只结算当前轮实际承担的区间（到下一个边界为止），
                #    若帧还会继续跨越更后面的边界，由后续 boundary 事件续算。
                #    这笔占用相对新一轮的新帧而言就是“债务”。
                if in_flight is not None:
                    pkt, seg = in_flight
                    if seg.finish > now:
                        seg.spans_round = True
                        next_boundary = now + self.slot
                        charge = min(seg.finish, next_boundary) - now
                        budget[pkt.cls] -= charge
                        cur_stat.own_used[pkt.cls] += charge
                        cur_stat.debt[pkt.cls] += charge
                # 3) 新预算到位，链路空闲则尝试发送，并清理过期语音队首
                if in_flight is None:
                    select_and_send(now)
                purge_voice(now)
                # 丢弃可能腾出队首，若链路仍空闲再尝试一次
                if in_flight is None:
                    select_and_send(now)

        pending = (
            {"shared": [p.pid for p in shared]}
            if self.policy == FIFO
            else {c: [p.pid for p in q] for c, q in queues.items()}
        )
        return SimResult(
            policy=self.policy, slot=self.slot, horizon=self.horizon,
            budgets=dict(self.budgets_cfg), class_stats=cstats,
            segments=segments, drops=drops, round_stats=round_stats,
            snapshots=snapshots, pending=pending,
        )

    # ------------------------------------------------------------------ #
    def _select(self, now, queues, budget):
        """返回 (packet, lender, loan) 或 None。语音优先于数据。

        - 语音帧有硬期限：本轮必须凑得齐全部 size（自身预算 + 可借用份额），
          凑不齐就不启动，留给 purge_voice 在到期时丢弃。
        - 数据帧无硬期限：只要自身预算 > 0 就允许启动，不足部分作为
          跨轮债务由后续轮次的自身预算偿还（帧不可切开的直接代价）。
        """
        for cls in (VOICE, DATA):
            if not queues[cls]:
                continue
            pkt = queues[cls][0]
            own = budget[cls]
            if own >= pkt.size:
                return pkt, None, 0
            if cls == DATA and own > 0:
                # 用掉本轮剩余自身预算，缺口在跨轮续传时形成债务
                return pkt, None, 0
            if self.policy == BORROW:
                slack = pkt.deadline - (now + pkt.size)
                shortfall = pkt.size - own
                spare = sum(v for c, v in budget.items() if c != cls)
                if slack <= self.urgency_threshold and spare >= shortfall:
                    lender = next(c for c in budget if c != cls and budget[c] > 0)
                    return pkt, lender, shortfall
        return None

    @staticmethod
    def _drop(pkt, reason, now, rnd, queues, shared, drops, cur_stat, cstats):
        if shared and shared[0] is pkt:
            shared.popleft()
        elif queues[pkt.cls] and queues[pkt.cls][0] is pkt:
            queues[pkt.cls].popleft()
        drops.append(Drop(
            pid=pkt.pid, cls=pkt.cls, reason=reason, at=now,
            arrival=pkt.arrival, deadline=pkt.deadline,
            size=pkt.size, round_index=rnd,
        ))
        cur_stat.dropped.append(pkt.pid)
        cstats[pkt.cls].dropped += 1

    @staticmethod
    def _start(pkt, now, lender, loan, budget, cur_stat, cstats,
               segments, push, slot):
        # 帧在发起轮实际占用的 tick（可能在轮末就被边界截断）
        round_end = cur_stat.begin + slot
        in_this_round = min(pkt.size, round_end - now)
        own_pay = min(budget[pkt.cls], in_this_round)
        budget[pkt.cls] -= own_pay
        cur_stat.own_used[pkt.cls] += own_pay
        if loan:
            # 借用只可能发生在帧能于本轮完整发完的语音场景，
            # 因此 loan 对应的占用也全部落在本轮内
            budget[lender] -= loan
            cur_stat.lent[lender] += loan
            cstats[pkt.cls].borrowed += loan
        seg = Segment(
            pid=pkt.pid, cls=pkt.cls, start=now, finish=now + pkt.size,
            round_index=cur_stat.round_index,
            start_round_budget=dict(budget),
            lender=lender, loan=loan,
        )
        segments.append(seg)
        push(now + pkt.size, "free")
        return pkt, seg
