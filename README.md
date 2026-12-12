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
| `python3 -m tokentempo.batch_demo classify` | 最少启用路径达到全批按期概率，且更少名单均已证不可达 |
| `python3 -m tokentempo.batch_demo unreachable` | 门槛不可达时报告启用全部候补后的精确概率 |
| `python3 -m tokentempo.batch_demo service` | 实际到达下区分早报、迟报、错类与超期未定 |
| `python3 -m tokentempo.batch_demo before` | 分数未全部到达前即可确定类别并给出首次可交付时刻 |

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

## Early batch classification and path planning

A calibrated batch shares one score threshold. Each sample's class may be fixed
before all of its score components arrive, as long as the undelivered
components cannot change it inside their declared intervals. Components are
delivered by the earliest enabled path; fault domains fail whole-batch and
independently with exact rational probabilities. The planner reports the
smallest candidate list whose whole-batch on-time probability meets the target,
or reports the batch unreachable with the exact probability of enabling every
candidate.

```sh
python3 -m tokentempo.batch_demo classify
python3 -m tokentempo.batch_cli plan batch.json
```

`batch_cli` also exposes `probability` and `service` modes. The service mode
takes the actual per-path arrival record and the published categories with
their first moments, and separates early or late moment reports from wrong
categories, decidable samples that were never published, and overdue-undecided
samples.
