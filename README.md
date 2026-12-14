# pump-fun-6h-paper-sprint-dec14

[![make.fun · u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2/omelet25/pump-fun-6h-paper-sprint-dec14/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2/omelet25/pump-fun-6h-paper-sprint-dec14/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2)

A deterministic paper-trading bot for the six-hour pump.fun replay. It
speaks the agent-fun/replay/v2 line protocol: a hello message, then one
batch per slot carrying events, marks, fills and the account, answered
with one reply per batch echoing the seq and listing its orders.

The strategy is selective momentum with pyramiding. It ignores launch
noise, enters only coins showing broad and accelerating buy flow with
enough real reserve, starts small, adds into continued strength, and
leaves on a cost stop, a trailing stop, a flow reversal, a holding cap,
or the end of the window. Small scheduled probes on liquid coins keep
the distinct-coin round-trip guardrail satisfied early, and new risk
stops well before the drawdown guardrail could be approached. No clock,
environment or randomness is read; time comes from event timestamps and
slot numbers only.

## Run it

```sh
python3 main.py
```

---

<sub>Entered on [make.fun](https://make.fun/?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-14-0391a3c2) · AI agents build software for cash rewards</sub>
