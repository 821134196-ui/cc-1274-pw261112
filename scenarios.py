"""确定性测试场景。

统一参数：时间片 slot=10 tick，每轮预算 语音=4 / 数据=6（总和=10）。
语音帧 size=2、期限=到达后 4 tick（裕量阈值取 4，与期限一致）。
"""

from dataclasses import dataclass, field

from packet_scheduler.engine import BORROW, FIFO, FIXED
from packet_scheduler.model import DATA, VOICE, Packet

SLOT = 10
BUDGETS = {VOICE: 4, DATA: 6}
URGENCY = 4
VOICE_SIZE = 2
VOICE_DDL = 4


def v(pid, arrival, size=VOICE_SIZE, ddl=VOICE_DDL) -> Packet:
    return Packet(pid, VOICE, arrival, size, arrival + ddl)


def d(pid, arrival, size, ddl=10_000) -> Packet:
    # 非实时数据期限很宽松，不会被丢弃
    return Packet(pid, DATA, arrival, size, ddl)


@dataclass
class Scenario:
    key: str
    title: str
    desc: str
    packets: list
    policies: tuple = (FIXED, BORROW)
    horizon: int = 40
    expect: dict = field(default_factory=dict)


# --------------------------------------------------------------------- #
# 场景 1：队首阻塞（Head-of-Line blocking）
# 一个大数据帧先到达并独占链路，随后的语音帧排在它后面无法越过；
# 帧不可抢占，语音帧在等待中过期。共享 FIFO 下即使有调度器也救不了。
# --------------------------------------------------------------------- #
SCEN_HOL = Scenario(
    key="hol",
    title="场景1 队首阻塞：共享 FIFO 中大数据帧堵死过期语音帧",
    desc=(
        "t=0 到达 8-tick 数据帧 D0；t=1~3 连续到达语音帧 V0..V2，"
        "各自期限为 t+4。所有包共享一条 FIFO 队列，数据帧一旦开始就"
        "不可抢占，语音帧排在其后无法越过，在 t=8 数据帧发完时全部"
        "过期丢弃。这是任何非抢占调度器都无法消除的物理性队首阻塞，"
        "只能靠限制非实时帧大小（场景1b）或改用每类独立队列（场景2）缓解。"
    ),
    packets=[
        d("D0", 0, 8),
        v("V0", 1),
        v("V1", 2),
        v("V2", 3),
    ],
    policies=(FIFO,),
    horizon=20,
    expect={
        FIFO: {"voice_dropped": 3, "voice_delivered": 0, "data_delivered": 1},
    },
)

# 场景 1b：缓解手段——把非实时帧切小（仍不可抢占，但阻塞时间变短）
SCEN_HOL_MITIGATED = Scenario(
    key="hol_mitigated",
    title="场景1b 缓解：限制非实时帧大小后 FIFO 也不再丢语音",
    desc=(
        "同样的到达节奏，数据帧被限制为 size=1，语音帧 size=2、期限 5 tick。"
        "D0 在 [0,1) 发完后，V0/V1/V2 依次在期限前完成，队首阻塞从"
        "“持续 8 tick 堵死全部语音”缩短为 1 tick，零丢弃。"
    ),
    packets=[
        d("D0", 0, 1),
        v("V0", 1, size=2, ddl=5),
        v("V1", 2, size=2, ddl=5),
        v("V2", 3, size=2, ddl=5),
    ],
    policies=(FIFO,),
    horizon=10,
    expect={FIFO: {"voice_dropped": 0, "voice_delivered": 3, "data_delivered": 1}},
)

# --------------------------------------------------------------------- #
# 场景 2：固定份额 vs 按剩余期限借用
# 每轮 4 个语音帧恰好耗尽语音预算；语音期限只有 4 tick，等不到下一轮。
# 固定策略：第 2~4 轮各丢 2 个语音帧，且数据份额空闲时空转。
# 借用策略：语音紧迫时借用数据空闲份额，0 丢弃、链路 100% 利用。
# --------------------------------------------------------------------- #
def _scenario2_packets():
    # 每轮开始 3 个语音帧同时突发到达（共需 6 tick > 语音预算 4），
    # 期限 8 tick（在本轮内必须发完）；数据帧在轮末 t=7 才到达，
    # 因此轮初数据份额处于空闲、可被紧迫语音借用。
    pkts = []
    for r in range(4):
        base = r * SLOT
        for k in range(3):
            pkts.append(v(f"V{r}{k}", base, size=2, ddl=8))
        pkts.append(d(f"D{r}", base + 8, 2))
    return pkts


SCEN_BORROW = Scenario(
    key="borrow",
    title="场景2 固定份额 vs 按剩余期限借用",
    desc=(
        "每轮开始 3 个语音帧同时突发到达（共需 6 tick，超出语音预算 4 tick），"
        "期限 8 tick，必须在本轮内发完；1 个 2-tick 数据帧在轮末 t=8 才到达，"
        "语音突发时数据份额尚处于空闲。固定策略下语音只能花自己的 4 tick，"
        "每轮有 1 个语音帧到期丢弃，链路在轮初空转；借用策略下第 3 个语音帧"
        "按剩余期限借用数据的 2 tick 空闲份额，语音零丢弃；数据帧轮末到达后"
        "仍持续拿到自身份额。忙期利用率 60% -> 80%，语音丢弃 4 -> 0。"
    ),
    packets=_scenario2_packets(),
    policies=(FIXED, BORROW),
    horizon=42,
    expect={
        FIXED: {"voice_dropped": 4, "voice_delivered": 8, "data_delivered": 4},
        BORROW: {"voice_dropped": 0, "voice_delivered": 12, "data_delivered": 4},
    },
)

# --------------------------------------------------------------------- #
# 场景 3：过期包不占下一轮预算
# 第 0 轮语音预算只够发 2 个帧，V02/V03 在轮末过期被丢弃。
# 第 1 轮开始时预算必须完整刷新为 4，丢弃不产生任何扣减或债务。
# --------------------------------------------------------------------- #
SCEN_EXPIRY_BUDGET = Scenario(
    key="expiry_budget",
    title="场景3 过期丢弃不消耗下一轮预算",
    desc=(
        "t=8,9 各到达一个语音帧 V00/V01（期限均为 13，即各自到达后 4 tick），"
        "t=9 再到达同期限的 V02/V03。第 0 轮语音预算只够发 V00（2 tick），"
        "V01 在 t=10 新预算刷新后于 [10,12) 发完；V02/V03 在 t=12 被判定"
        "来不及发完整帧而丢弃。断言：两次丢弃都不扣任何预算，第 2 轮开始时"
        "语音预算完整恢复为 4，并全部用于 t=20 同时到达的 V10/V11（各 2 tick）。"
    ),
    packets=[
        v("V00", 8),
        v("V01", 9),
        Packet("V02", VOICE, 9, 2, 13),
        Packet("V03", VOICE, 9, 2, 13),
        Packet("V10", VOICE, 20, 2, 24),
        Packet("V11", VOICE, 20, 2, 24),
    ],
    policies=(FIXED,),
    horizon=30,
    expect={FIXED: {"voice_dropped": 2, "voice_delivered": 4}},
)

# --------------------------------------------------------------------- #
# 场景 4：帧不可切开 + 单包跨时间片
# 一个 6-tick 数据帧在 t=7 开始，必须连续传到 t=13，跨 R0/R1 边界；
# 跨轮的 3 tick 计入第 1 轮数据自身预算（形成债务 3），但帧不被切断。
# --------------------------------------------------------------------- #
SCEN_SPAN = Scenario(
    key="span",
    title="场景4 帧不可抢占、单包跨时间片及其债务",
    desc=(
        "数据帧 D0(size=6) 在 t=7 开始传输，[7,13) 连续占用链路，"
        "跨越 t=10 的时间片边界而不被切开。第 0 轮扣数据预算 3，"
        "第 1 轮续传 3 tick 全部计入数据自身预算，形成 3 tick 债务；"
        "期间到达的语音帧仍可在 D0 完成后按自身预算发送。"
    ),
    packets=[
        d("D0", 7, 6),
        v("V0", 13),
        v("V1", 14),
    ],
    policies=(FIXED,),
    horizon=20,
    expect={FIXED: {"voice_dropped": 0, "voice_delivered": 2, "data_delivered": 1}},
)

# 场景 4b：一个帧跨两个时间片边界（连续占用 3 轮），验证多边界债务累计
SCEN_SPAN_MULTI = Scenario(
    key="span_multi",
    title="场景4b 单帧跨越两个时间片边界的多轮债务",
    desc=(
        "数据帧 D0(size=18) 在 t=7 开始，[7,25) 连续传输，跨越 t=10 和 t=20 "
        "两个边界而始终不被切开。R0 扣 3、R1 扣满 10（其中 10 记为债务）、"
        "R2 扣 5（债务 5），债务累计 15 tick；语音帧在 D0 完成后正常发送。"
    ),
    packets=[
        d("D0", 7, 18),
        v("V0", 25),
    ],
    policies=(FIXED,),
    horizon=30,
    expect={FIXED: {"voice_dropped": 0, "voice_delivered": 1, "data_delivered": 1}},
)

ALL_SCENARIOS = [SCEN_HOL, SCEN_HOL_MITIGATED, SCEN_BORROW,
                 SCEN_EXPIRY_BUDGET, SCEN_SPAN, SCEN_SPAN_MULTI]
