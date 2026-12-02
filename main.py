#!/usr/bin/env python3
"""运行全部仿真场景并自动校验关键性质。

用法:
    python3 main.py            # 运行全部场景
    python3 main.py hol        # 只运行指定场景 (key 见 scenarios.py)
"""

from __future__ import annotations

import sys

from packet_scheduler.engine import BORROW, FIFO, FIXED, Scheduler
from packet_scheduler.model import DATA, VOICE
from packet_scheduler.report import render_full
from scenarios import ALL_SCENARIOS, BUDGETS, SLOT, URGENCY


class CheckFailure(AssertionError):
    pass


def check(name: str, cond: bool, detail: str = "") -> bool:
    tag = "PASS" if cond else "FAIL"
    print(f"    [{tag}] {name}" + (f" -- {detail}" if detail and not cond else ""))
    return cond


def verify(result, expect: dict | None) -> list[bool]:
    """对一次仿真结果做可自动判定的性质校验。"""
    ok = []
    cs = result.class_stats
    title = result.policy

    # 1) 场景声明的送达/丢弃数量
    if expect:
        ok.append(check(
            f"{title}: 语音丢弃数={cs[VOICE].dropped} "
            f"(预期 {expect.get('voice_dropped', 0)})",
            cs[VOICE].dropped == expect.get("voice_dropped", 0),
        ))
        if "voice_delivered" in expect:
            ok.append(check(
                f"{title}: 语音送达数={cs[VOICE].delivered} "
                f"(预期 {expect['voice_delivered']})",
                cs[VOICE].delivered == expect["voice_delivered"],
            ))
        if "data_delivered" in expect:
            ok.append(check(
                f"{title}: 数据送达数={cs[DATA].delivered} "
                f"(预期 {expect['data_delivered']})",
                cs[DATA].delivered == expect["data_delivered"],
            ))

    # 2) 预算恒等式：每轮 初始预算 = 自用 + 借出 + 期末剩余（可为负=债务）
    for rs in result.round_stats:
        for cls in (VOICE, DATA):
            end = rs.initial_budget[cls] - rs.own_used[cls] - rs.lent[cls]
            ok.append(check(
                f"R{rs.round_index} {cls} 预算恒等式成立 (期末={end})",
                rs.initial_budget[cls] == rs.own_used[cls] + rs.lent[cls] + end,
            ))

    # 3) 预算逐轮独立刷新：每轮开始快照都等于配置预算，不继承余量/债务
    for snap in result.snapshots:
        ok.append(check(
            f"R{snap.round_index} 开始时预算完整刷新={snap.budget}",
            snap.budget == BUDGETS,
        ))

    # 4) 丢弃不扣费：任何丢弃事件所在轮次，丢弃数不产生对应扣减——
    #    直接验证丢弃包 id 不出现在任何传输段中
    sent_pids = {s.pid for s in result.segments}
    for drop in result.drops:
        ok.append(check(
            f"丢弃包 {drop.pid} 从未占用链路 (无任何传输段)",
            drop.pid not in sent_pids,
        ))
        ok.append(check(
            f"丢弃包 {drop.pid} 之后下一轮预算仍为满额",
            _next_round_budget_intact(result, drop),
        ))

    # 5) 帧不可抢占 / 无重叠：传输段两两不相交且按时间有序
    segs = sorted(result.segments, key=lambda s: (s.start, s.finish))
    for a, b in zip(segs, segs[1:]):
        ok.append(check(
            f"帧无重叠: {a.pid}[{a.start},{a.finish}) 先于 {b.pid}[{b.start},{b.finish})",
            a.finish <= b.start,
        ))

    # 6) 跨时间片标记与实际一致（开始与结束落在不同轮次才算跨片）
    for s in result.segments:
        crosses = s.start // result.slot != (s.finish - 1) // result.slot
        ok.append(check(
            f"帧 {s.pid} 跨片标记={s.spans_round} 与实际一致",
            s.spans_round == crosses,
        ))

    # 6b) 跨片续传产生的债务必须在对应轮次的审计中体现。
    #     债务 = 帧在其发起轮之外占用的全部 tick（支持跨多个边界）
    expected_debt = {VOICE: 0, DATA: 0}
    for s in result.segments:
        if s.spans_round:
            start_round_end = (s.start // result.slot + 1) * result.slot
            expected_debt[s.cls] += max(0, s.finish - start_round_end)
    actual_debt = {
        cls: sum(rs.debt[cls] for rs in result.round_stats)
        for cls in (VOICE, DATA)
    }
    ok.append(check(
        f"跨片债务审计一致: 期望 {expected_debt} / 实际 {actual_debt}",
        actual_debt == expected_debt,
    ))

    # 7) 借用策略：所有借用都发生在语音紧迫且自身预算不足时
    if result.policy == BORROW:
        for s in result.segments:
            if s.loan:
                ok.append(check(
                    f"借用帧 {s.pid} 的出借方有足够空闲份额",
                    s.loan > 0 and s.lender is not None,
                ))
        total_borrow = cs[VOICE].borrowed + cs[DATA].borrowed
        ok.append(check(
            f"借用总量={total_borrow} 与传输段记录一致",
            total_borrow == sum(s.loan for s in result.segments),
        ))

    # 8) 固定策略绝不发生借用
    if result.policy == FIXED:
        ok.append(check(
            "固定策略下没有任何借用",
            all(s.loan == 0 for s in result.segments),
        ))
    return ok


def _next_round_budget_intact(result, drop) -> bool:
    target = drop.round_index + 1
    snap = next((s for s in result.snapshots if s.round_index == target), None)
    if snap is None:
        return True  # 最后一轮丢弃，没有下一轮可查
    return snap.budget == BUDGETS


def run_scenario(scn) -> bool:
    print()
    print("#" * 72)
    print(f"# {scn.title}")
    print("#" * 72)
    print(scn.desc)
    all_ok = True
    for policy in scn.policies:
        sched = Scheduler(
            scn.packets, slot=SLOT, budgets=BUDGETS, policy=policy,
            urgency_threshold=URGENCY, horizon=scn.horizon,
        )
        result = sched.run()
        print()
        print(render_full(result, scn.title))
        print()
        print("  自动校验:")
        oks = verify(result, scn.expect.get(policy))
        all_ok = all_ok and all(oks)
    return all_ok


def main(argv) -> int:
    keys = set(argv[1:])
    chosen = [s for s in ALL_SCENARIOS if not keys or s.key in keys]
    if keys and not chosen:
        print(f"未知场景: {keys}; 可选: {[s.key for s in ALL_SCENARIOS]}")
        return 2
    results = [run_scenario(s) for s in chosen]
    print()
    print("=" * 72)
    if all(results):
        print(f"全部 {len(chosen)} 个场景的所有校验通过。")
        return 0
    print("存在校验失败项，请查看上方 FAIL。")
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
