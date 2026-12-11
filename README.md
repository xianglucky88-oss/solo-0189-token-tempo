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

## Shared staging capacity for score batches

The score-batch workflow solves a second inventory question that per-channel
token replay cannot answer: several outputs share one staging byte pool.
Every partial score carries a stable id, designated output, exact arrival
time, signed integer value and byte footprint; each output declares its
accumulation order, finite executable slots, round deadline and inclusive
saturation bounds.

```sh
python3 -m tokentempo.score_cli demo --out artifacts/score_batch
python3 -m tokentempo.score_cli run manifest.json --out score_output --shards 3
python3 -m tokentempo.score_cli solve manifest.json --out solution.json
python3 -m tokentempo.score_cli execute manifest.json --plan solution.json --out record.json
python3 -m tokentempo.score_cli audit manifest.json record.json --plan solution.json
python3 -m tokentempo.score_cli shard-check manifest.json --shards 3
python3 -m tokentempo.score_cli legacy-check
```

The solver assigns each output's ordered items to componentwise-earliest
legal slots. That schedule pointwise minimizes every item's staged interval,
so its arrival-first occupancy peak is the exact minimum shared capacity;
the peak witness certifies that no smaller capacity admits any legal
arrangement. Infeasible lists exit with code 2 and Chinese reasons. The
executor accumulates per output in the prescribed order with immediate
device saturation and delivers one score per original sample id. The
independent auditor (`tokentempo.score_audit`) recomputes every same-instant
peak (including cross-period retention) and every saturated intermediate
score from the actual record, and explicitly fails on missing items,
duplicate consumption, underreported peaks or false saturation values
(exit code 3). Sharded output partitions merge to exactly the centralized
capacity and per-sample scores. The original scoreless replay audit
(`tokentempo.replay_audit.check`) is unchanged and still runs via
`legacy-check`.

See [examples/score_batch/README.md](examples/score_batch/README.md) for the
manifest schema, the hand-verified demo answer (C\* = 55 bytes at t = 5)
and the full failure-code table. Tests:

```sh
python3 -m unittest discover -s tests -v
```
