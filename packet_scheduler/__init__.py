"""本机数据包调度仿真器。

模块组成：
- model: 包、队列、统计数据结构
- engine: 离散事件仿真引擎（固定份额 / 按剩余期限借用 / 共享 FIFO 基线）
- report: 表格与甘特图渲染
"""

from .model import Packet, ClassName, Snapshot
from .engine import Scheduler, SimResult

__all__ = [
    "Packet",
    "ClassName",
    "Snapshot",
    "Scheduler",
    "SimResult",
]
