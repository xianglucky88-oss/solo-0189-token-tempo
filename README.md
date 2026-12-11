# Token Tempo

Token Tempo computes finite replay and periodic throughput for repeated event graphs. It supports analysis of pipelines with feedback dependencies, including initial inventory and startup delays.

## Run locally

Use Python **3.11.2**. The library uses the standard library and runs offline. Run commands from the repository root.

```sh
python3 --version
python3 -m compileall -q tokentempo
python3 -m tokentempo.demo replay
```

## Python example

```python
from tokentempo import Channel, Network, replay, throughput

network = Network(('encode', 'flush'), (
    Channel('forward', 'encode', 'flush', 3),
    Channel('reuse', 'flush', 'encode', 2, 2),
))
assert replay(network, 4).rounds == 4
print(throughput(network).period_floor)
```

## Workflows

| Command | Check |
| --- | --- |
| `python3 -m tokentempo.demo replay` | 事件时刻和可达关键链可独立重算 |
| `python3 -m tokentempo.demo throughput` | 5/2 的最小周期具有临界见证与合法相位 |
| `python3 -m tokentempo.demo deadlock` | 报告形成闭环的两条通道 |
| `python3 -m tokentempo.demo revisions` | 尾部时刻改善，移除令牌会被识别为死锁 |
| `python3 -m tokentempo.demo buffers` | 同一时刻先到后取且期末库存守恒 |
| `python3 -m tokentempo.demo limits` | 前缀保持可复算且未扫描时周期保持未定 |
| `python3 -m tokentempo.demo ratio` | 精确有理周期有可复算的相位证书，临界区域覆盖全部同周期反馈通道 |
| `python3 -m tokentempo.batch_demo` | 出口按样本身份交付，令牌按通道批次轮次对账且任意站间交接顺序结果一致 |

## Batch-scoped replay

When stations switch batches independently, coordinate each batch's rounds,
original samples and input scores with the existing channel delay and token
round rule:

```python
from fractions import Fraction
from tokentempo import (Batch, BatchWindow, Channel, Network, PresetToken,
                        StationInput, StationRule, replay_batches)

network = Network(('lookup', 'rank'), (
    Channel('request', 'lookup', 'rank', Fraction(1, 2), 1),
    Channel('credit', 'rank', 'lookup', Fraction(1, 3), 1),
))
batches = (Batch('b1', (2, 3, 5)), Batch('b2', (7, 11, 13)))
stations = (
    StationInput('lookup', (BatchWindow('b1', 0, 3), BatchWindow('b2', 5, 9)),
                 StationRule('lookup', weights=(('credit', Fraction(1, 4)),), bias=1),
                 (PresetToken('credit', 'b1', 0, 0, 3),
                  PresetToken('credit', 'b2', 0, 4, 100))),
    StationInput('rank', (BatchWindow('b1', 0, 3), BatchWindow('b2', 5, 7)),
                 StationRule('rank', weights=(('request', 3),), bias=-1),
                 (PresetToken('request', 'b1', 0, 0, 5),
                  PresetToken('request', 'b2', 0, 0, 17))),
)
history = replay_batches(network, batches, stations)
print(history.delivery)       # score and time per (exit station, batch, round)
print(history.voided)         # late, unused, no_window and no_round tokens
```

`python3 -m tokentempo.batch_demo` runs the same model, checks it against
`replay_central` and audits every station handoff order.

## Replay and inventory benchmark

Run the full replay and inventory workflow on a sparse pipeline or a
high-fan-in graph with rational clocks and feedback credits:

```sh
python3 -m tokentempo.benchmark pipeline --rounds 120 --repeats 5
python3 -m tokentempo.benchmark fan-in --rounds 240 --repeats 7 --profile
python3 -m tokentempo.benchmark fan-in --rounds 240 --memory
```

The reports include every timing sample, phase medians, workload size,
interpreter details and an output signature. `--profile` runs a separate
profile and prints it to stderr. `--memory` reports peak resident memory in
a separate process invocation on macOS and Linux. Compare elapsed times on the same host and
interpreter using the same workload and round count.

See [PROJECT_SPEC.md](PROJECT_SPEC.md) for input contracts and limits.

## XML replay journal

Use the journal when a scheduler needs to export observed firing windows to
an offline auditor. Each verified record retains the firing times and every
tied critical cause. The auditor reads the complete document before issuing
any records. A trailing XML error or a replay inconsistency declines the
whole journal.

```sh
python3 -m tokentempo.journal_demo fan-in write --rounds 12 --window 4 > /tmp/tempo.xml
python3 -m tokentempo.journal_demo fan-in verify < /tmp/tempo.xml
```

Applications can use `journal_export.write_journal` and
`journal_check.inspect_journal` with a binary file-like object and an
existing network and release plan.
