"""文本报告：指标表、每轮预算审计、ASCII 甘特图。"""

from __future__ import annotations

from .engine import SimResult
from .model import DATA, VOICE

CLASS_CN = {VOICE: "语音", DATA: "数据"}


def render_table(result: SimResult) -> str:
    header = (
        f"{'类别':<6}{'到达':>5}{'送达':>5}{'丢弃':>5}"
        f"{'发送量':>7}{'平均时延':>9}{'平均裕量':>9}{'借用tick':>10}"
    )
    lines = [header, "-" * len(header)]
    for row in result.table_rows():
        lines.append(
            f"{CLASS_CN[row['cls']]:<6}{row['arrived']:>5}{row['delivered']:>5}"
            f"{row['dropped']:>5}{row['bytes']:>7}{row['avg_delay']:>9.2f}"
            f"{row['avg_slack']:>9.2f}{row['borrowed']:>10}"
        )
    lines.append(
        f"链路利用率: {result.utilization() * 100:.1f}%  "
        f"(忙 {result.busy_ticks} / 空闲 {result.idle_ticks} / 共 {result.horizon} tick)"
    )
    return "\n".join(lines)


def render_drops(result: SimResult) -> str:
    if not result.drops:
        return "丢弃事件: 无"
    lines = ["丢弃事件:"]
    for d in result.drops:
        lines.append(
            f"  t={d.at:>3} 轮次{d.round_index}: {d.pid} 到达={d.arrival} "
            f"期限={d.deadline} 大小={d.size} -> {d.reason}"
        )
    return "\n".join(lines)


def render_round_audit(result: SimResult) -> str:
    """每轮预算审计：证明预算按轮刷新、丢弃不扣费、跨片产生债务。"""
    lines = ["每轮预算审计 (预算每轮独立刷新；债务=跨轮在途帧的超额占用):"]
    head = (
        f"  {'轮次':<4}{'区间':>9}{'类别':<6}{'初始':>5}"
        f"{'自用':>5}{'借出':>5}{'债务':>5}{'期末剩余':>9}{'丢弃包':>10}"
    )
    lines.append(head)
    lines.append("  " + "-" * (len(head) - 2))
    for rs in result.round_stats:
        for cls in (VOICE, DATA):
            end_budget = (
                rs.initial_budget[cls] - rs.own_used[cls] - rs.lent[cls]
            )
            drops_here = ",".join(
                d.pid for d in result.drops if d.round_index == rs.round_index
                and d.cls == cls
            ) or "-"
            lines.append(
                f"  R{rs.round_index:<3}[{rs.begin:>3},{rs.end:>3}) "
                f"{CLASS_CN[cls]:<5}{rs.initial_budget[cls]:>5}"
                f"{rs.own_used[cls]:>5}{rs.lent[cls]:>5}{rs.debt[cls]:>5}"
                f"{end_budget:>9}  {drops_here}"
            )
    return "\n".join(lines)


def render_gantt(result: SimResult) -> str:
    """ASCII 甘特图：每两个字符代表 1 tick，帧用 类别+序号 填充。"""
    horizon = result.horizon
    label_of = {}
    counters = {VOICE: 0, DATA: 0}
    for seg in sorted(result.segments, key=lambda s: (s.start, s.finish)):
        if seg.pid not in label_of:
            prefix = "v" if seg.cls == VOICE else "d"
            label_of[seg.pid] = f"{prefix}{counters[seg.cls]}"
            counters[seg.cls] += 1

    cells = ["·"] * horizon
    for seg in result.segments:
        label = label_of[seg.pid]
        for t in range(seg.start, min(seg.finish, horizon)):
            cells[t] = label  # 显示时每个 tick 展开为两字符

    def expand(tick_row):
        return "".join((c * 2 if c != "·" else "· ") for c in tick_row)

    ruler1, ruler2 = [], []
    for t in range(horizon):
        if t % result.slot == 0:
            ruler1.append("^")
            ruler2.append(str((t // result.slot) % 10))
        else:
            ruler1.append(" ")
            ruler2.append(" ")
    legend_v = ",".join(
        label_of[s.pid] for s in result.segments if s.cls == VOICE
    ) or "无"
    legend_d = ",".join(
        label_of[s.pid] for s in result.segments if s.cls == DATA
    ) or "无"
    span_ids = sorted({s.pid for s in result.segments if s.spans_round})
    borrow_ids = sorted({s.pid for s in result.segments if s.loan})
    lines = [
        "ASCII 甘特图 (每 tick 两格, ^ 为时间片边界):",
        "  轮次 " + expand(ruler2),
        "  边界 " + expand(ruler1),
        "  链路 " + expand(cells),
        f"  图例: 语音帧=[{legend_v}]  数据帧=[{legend_d}]  · =空闲",
        f"  跨时间片的帧: {', '.join(span_ids) if span_ids else '无'}",
        f"  借助他人份额发送的帧: {', '.join(borrow_ids) if borrow_ids else '无'}",
    ]
    return "\n".join(lines)


def render_full(result: SimResult, title: str) -> str:
    policy_cn = {"fixed": "固定份额", "borrow": "按剩余期限借用", "fifo": "共享FIFO基线"}
    blocks = [
        "=" * 72,
        f"{title}  [策略: {policy_cn.get(result.policy, result.policy)} / "
        f"slot={result.slot} / 预算={result.budgets}]",
        "=" * 72,
        render_table(result),
        "",
        render_drops(result),
        "",
        render_round_audit(result),
        "",
        render_gantt(result),
    ]
    return "\n".join(blocks)
