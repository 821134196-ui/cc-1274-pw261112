"""核心数据模型：数据包、类别常量、统计结构。"""

from __future__ import annotations

from dataclasses import dataclass, field

VOICE = "voice"   # 实时语音：超过期限即丢弃
DATA = "data"     # 非实时数据：需要持续获得一部分带宽

ClassName = str


@dataclass
class Packet:
    """一个待发送的数据包（帧）。

    时间单位为“时间片(tick)”，链路速率归一化为 1 单位/tick，
    因此 size 同时等于完整传输所需的 tick 数。

    deadline 是绝对时刻：包必须在 [arrival, deadline] 内发完，
    否则在轮到它发送时被丢弃（语音类）。
    """

    pid: str
    cls: ClassName
    arrival: int
    size: int
    deadline: int

    def __post_init__(self) -> None:
        if self.size <= 0:
            raise ValueError(f"包 {self.pid} 的 size 必须为正数")
        if self.deadline <= self.arrival:
            raise ValueError(f"包 {self.pid} 的 deadline 必须晚于 arrival")

    @property
    def max_start(self) -> int:
        """最晚可开始时刻：再晚开始就无法在期限前传完。"""
        return self.deadline - self.size


@dataclass
class Segment:
    """一次连续传输记录（帧不可抢占，可能跨越时间片边界）。"""

    pid: str
    cls: ClassName
    start: int
    finish: int
    round_index: int          # 发起本次传输所在的轮次
    start_round_budget: dict   # 发起时刻各类别剩余预算（诊断用快照）
    lender: ClassName | None = None  # 若借用了别人的份额，记录借出方
    loan: int = 0             # 实际借用的 tick 数
    spans_round: bool = False  # 是否跨越了时间片（轮次）边界

    @property
    def duration(self) -> int:
        return self.finish - self.start


@dataclass
class Drop:
    """一次语音包丢弃记录。"""

    pid: str
    cls: ClassName
    reason: str
    at: int
    arrival: int
    deadline: int
    size: int
    round_index: int


@dataclass
class RoundStat:
    """每轮预算执行情况，用于证明丢弃不占下一轮预算。"""

    round_index: int
    begin: int
    end: int
    initial_budget: dict          # 本轮开始时的预算（每轮独立刷新，不继承）
    own_used: dict                # 本类自身份额被使用的量（含在途续传计费）
    lent: dict                    # 被别的类别借走的量
    debt: dict                    # 跨轮在途帧导致的超额占用（期末为负的部分）
    dropped: list = field(default_factory=list)  # 本轮丢弃的包 id
    note: str = ""

    @property
    def total_used(self) -> dict:
        return {c: self.own_used[c] + self.lent[c] for c in self.initial_budget}


@dataclass
class Snapshot:
    """某轮开始时刻的预算快照。"""

    round_index: int
    at: int
    budget: dict
