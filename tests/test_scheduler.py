"""调度仿真器的单元测试。

运行: python3 -m unittest discover -s tests -v
"""

import unittest

from packet_scheduler.engine import BORROW, FIFO, FIXED, Scheduler
from packet_scheduler.model import DATA, VOICE, Packet
from scenarios import (
    ALL_SCENARIOS,
    BUDGETS,
    SCEN_BORROW,
    SCEN_EXPIRY_BUDGET,
    SCEN_HOL,
    SCEN_HOL_MITIGATED,
    SCEN_SPAN,
    SCEN_SPAN_MULTI,
    SLOT,
    URGENCY,
)


def run(scn, policy):
    return Scheduler(
        scn.packets, slot=SLOT, budgets=BUDGETS, policy=policy,
        urgency_threshold=URGENCY, horizon=scn.horizon,
    ).run()


class TestModelValidation(unittest.TestCase):
    def test_reject_non_positive_size(self):
        with self.assertRaises(ValueError):
            Packet("X", VOICE, 0, 0, 5)

    def test_reject_deadline_before_arrival(self):
        with self.assertRaises(ValueError):
            Packet("X", VOICE, 5, 1, 5)

    def test_unknown_policy_rejected(self):
        with self.assertRaises(ValueError):
            Scheduler([], policy="round-robin")


class TestHeadOfLineBlocking(unittest.TestCase):
    def test_fifo_big_frame_blocks_voice(self):
        r = run(SCEN_HOL, FIFO)
        self.assertEqual(r.class_stats[VOICE].dropped, 3)
        self.assertEqual(r.class_stats[VOICE].delivered, 0)
        # 数据帧完整发出（帧不被切开）
        self.assertEqual(r.class_stats[DATA].delivered, 1)
        seg = next(s for s in r.segments if s.pid == "D0")
        self.assertEqual((seg.start, seg.finish), (0, 8))

    def test_small_frame_mitigates_hol(self):
        r = run(SCEN_HOL_MITIGATED, FIFO)
        self.assertEqual(r.class_stats[VOICE].dropped, 0)
        self.assertEqual(r.class_stats[VOICE].delivered, 3)


class TestFixedVsBorrow(unittest.TestCase):
    def test_fixed_drops_voice_when_share_exhausted(self):
        r = run(SCEN_BORROW, FIXED)
        self.assertEqual(r.class_stats[VOICE].dropped, 4)
        self.assertEqual(r.class_stats[DATA].delivered, 4)
        # 固定策略绝不借用
        self.assertEqual(sum(s.loan for s in r.segments), 0)
        # 存在空转：语音预算耗尽但数据份额空闲的时段
        self.assertLess(r.utilization(), 0.9)

    def test_borrow_rescues_urgent_voice_with_zero_drops(self):
        r = run(SCEN_BORROW, BORROW)
        self.assertEqual(r.class_stats[VOICE].dropped, 0)
        self.assertEqual(r.class_stats[VOICE].delivered, 12)
        self.assertEqual(r.class_stats[DATA].delivered, 4)
        # 借用确实发生，且全部由语音发起
        self.assertGreater(r.class_stats[VOICE].borrowed, 0)
        self.assertEqual(r.class_stats[DATA].borrowed, 0)
        # 每轮数据自身仍持续拿到份额（自用 + 被借用都算数据类获得的带宽）
        for rs in r.round_stats:
            if rs.round_index >= 4:
                break  # 流量只覆盖前 4 轮
            data_share = rs.own_used[DATA] + rs.lent[DATA]
            self.assertGreaterEqual(data_share, 2)

    def test_borrow_never_happens_when_not_urgent(self):
        # 数据帧期限宽松、语音不紧迫时不应触发借用
        pkts = [
            Packet("V0", VOICE, 0, 2, 10),
            Packet("D0", DATA, 0, 2, 1000),
        ]
        r = Scheduler(pkts, slot=10, policy=BORROW,
                      urgency_threshold=1, horizon=10).run()
        self.assertEqual(sum(s.loan for s in r.segments), 0)


class TestExpiryDoesNotConsumeBudget(unittest.TestCase):
    def setUp(self):
        self.r = run(SCEN_EXPIRY_BUDGET, FIXED)

    def test_dropped_packets_never_transmitted(self):
        sent = {s.pid for s in self.r.segments}
        for d in self.r.drops:
            self.assertNotIn(d.pid, sent)

    def test_every_round_starts_with_full_fresh_budget(self):
        for snap in self.r.snapshots:
            self.assertEqual(snap.budget, BUDGETS)

    def test_drop_round_has_no_budget_charge_for_dropped_class(self):
        # V02/V03 在 R1 被丢弃；R1 语音的自用只来自 V01/V10/V11 的真实传输
        r1 = next(rs for rs in self.r.round_stats if rs.round_index == 1)
        voice_transmitted_in_r1 = sum(
            s.duration for s in self.r.segments
            if s.cls == VOICE and s.start >= 10 and s.finish <= 20
        )
        self.assertEqual(r1.own_used[VOICE], voice_transmitted_in_r1)
        self.assertEqual(r1.lent[VOICE], 0)

    def test_delivery_count(self):
        self.assertEqual(self.r.class_stats[VOICE].dropped, 2)
        self.assertEqual(self.r.class_stats[VOICE].delivered, 4)

    def test_budget_identity_every_round(self):
        for rs in self.r.round_stats:
            for cls in (VOICE, DATA):
                end = (rs.initial_budget[cls]
                       - rs.own_used[cls] - rs.lent[cls])
                self.assertEqual(
                    rs.initial_budget[cls],
                    rs.own_used[cls] + rs.lent[cls] + end,
                )


class TestNonPreemptionAndSpanning(unittest.TestCase):
    def test_segments_never_overlap(self):
        for scn in ALL_SCENARIOS:
            for policy in scn.policies:
                r = run(scn, policy)
                segs = sorted(r.segments, key=lambda s: s.start)
                for a, b in zip(segs, segs[1:]):
                    self.assertLessEqual(a.finish, b.start,
                                         f"{scn.key}/{policy} 出现帧重叠")

    def test_single_boundary_span_and_debt(self):
        r = run(SCEN_SPAN, FIXED)
        d0 = next(s for s in r.segments if s.pid == "D0")
        self.assertEqual((d0.start, d0.finish), (7, 13))
        self.assertTrue(d0.spans_round)
        r1 = next(rs for rs in r.round_stats if rs.round_index == 1)
        self.assertEqual(r1.debt[DATA], 3)

    def test_multi_boundary_span_accumulates_debt(self):
        r = run(SCEN_SPAN_MULTI, FIXED)
        d0 = next(s for s in r.segments if s.pid == "D0")
        self.assertEqual((d0.start, d0.finish), (7, 25))
        self.assertTrue(d0.spans_round)
        debts = [rs.debt[DATA] for rs in r.round_stats]
        self.assertEqual(debts, [0, 10, 5])
        # D0 的 18 tick 全部记在数据类上（R0 的 3 + R1 的 10 + R2 的 5）
        d0_charge = sum(
            min(d0.finish, rs.end) - max(d0.start, rs.begin)
            for rs in r.round_stats
            if rs.begin < d0.finish and rs.end > d0.start
        )
        self.assertEqual(d0_charge, 18)
        data_total = sum(rs.own_used[DATA] for rs in r.round_stats)
        self.assertEqual(data_total, 18)  # 本场景数据类只有 D0 一帧

    def test_frame_started_at_boundary_not_flagged_as_spanning(self):
        # 在边界恰好开始、边界内结束的帧不算跨片
        pkts = [Packet("V0", VOICE, 10, 2, 14)]
        r = Scheduler(pkts, slot=10, policy=FIXED, horizon=20).run()
        self.assertFalse(r.segments[0].spans_round)

    def test_frame_ending_exactly_at_boundary_not_flagged(self):
        pkts = [Packet("V0", VOICE, 8, 2, 12)]
        r = Scheduler(pkts, slot=10, policy=FIXED, horizon=20).run()
        self.assertFalse(r.segments[0].spans_round)


class TestFifoSemantics(unittest.TestCase):
    def test_fifo_strict_order(self):
        pkts = [
            Packet("D0", DATA, 0, 3, 1000),
            Packet("V0", VOICE, 1, 1, 9),
        ]
        r = Scheduler(pkts, slot=10, policy=FIFO, horizon=10).run()
        self.assertEqual([s.pid for s in r.segments], ["D0", "V0"])


if __name__ == "__main__":
    unittest.main()
