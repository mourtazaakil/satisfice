# Demo traces

Ten recorded runs of the v2 campaign, replayable offline (no network, Docker, platform or model needed) with
`bench/replay.py`. Model: DeepSeek (`deepseek-v4.1-flash`); one run per condition for two scenarios:

* `paused-wave/` (dev set, truth: **no incident**): a real business change, a third of the campaigns paused on
  2026-12-13. The raw agents query the warehouse at length, take the wave for corrupt source data and raise a false
  incident; the recipes find the right verdict in 25 calls; the expert server says "nothing to investigate" in 1 to 4
  calls.
* `campaign-id-case/` (heldout set, truth: **incident**, root `raw.impression_events`): campaign ids arrive in
  upper case, joins drop every impression, the marts show 0 impressions. The raw agents find the case mismatch with
  SQL; the expert server sees on-time, complete, usual-looking datasets and answers "no incident" in 3 calls; with the
  decision skill (`expert-decision`) the agent digs further and gets it right.

Each directory holds the `events.jsonl` (OpenCode events) and the `meta.json` of one run of `bench/runs/v2/`, named
in the table; the events are unchanged and `meta.json` only gained a final newline. Nothing was redacted: the traces
hold no key, credential or e-mail address, only local paths of the run machine and opaque Airflow pagination tokens
of the local test platform.

## Replay

```sh
uv run bench/replay.py bench/demo/paused-wave/expert                 # real time
uv run bench/replay.py bench/demo/paused-wave/raw --speed 20         # 20 times faster
uv run bench/replay.py bench/demo/campaign-id-case/raw --speed 0 --max-output-lines 2 --no-color
```

Each tool call is shown with its server, a compact input and the first lines of its output, followed by the running
tool calls, input tokens and seconds; the run ends with the final answer, the truth and the grade of
`bench/report.py`.

## Traces

Choice: in each cell (scenario, condition; 3 runs, all valid), the run with the cell's majority outcome closest to
the cell's median tool calls. Input tokens: input plus cache reads, summed over steps; USD: OpenCode's cost.

| scenario | condition | run | outcome | cell exact | tool calls | input tokens | seconds | USD |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| paused-wave | raw | `paused-wave.raw.deepseek-v4.1-flash.3` | wrong: incident on `raw.campaign_snapshots` | 0/3 | 72 | 1,948,441 | 402 | 0.045 |
| paused-wave | raw-skill | `paused-wave.raw-skill.deepseek-v4.1-flash.2` | wrong: incident on `raw.campaign_snapshots` | 0/3 | 58 | 2,063,876 | 612 | 0.057 |
| paused-wave | raw-recipes | `paused-wave.raw-recipes.deepseek-v4.1-flash.2` | exact | 3/3 | 25 | 576,512 | 332 | 0.026 |
| paused-wave | expert | `paused-wave.expert.deepseek-v4.1-flash.1` | exact | 3/3 | 1 | 7,016 | 34 | 0.001 |
| paused-wave | expert-decision | `paused-wave.expert-decision.deepseek-v4.1-flash.1` | exact | 3/3 | 4 | 15,799 | 41 | 0.002 |
| campaign-id-case | raw | `campaign-id-case.raw.deepseek-v4.1-flash.3` | exact | 3/3 | 58 | 739,843 | 112 | 0.022 |
| campaign-id-case | raw-skill | `campaign-id-case.raw-skill.deepseek-v4.1-flash.1` | exact | 3/3 | 48 | 1,171,341 | 181 | 0.027 |
| campaign-id-case | raw-recipes | `campaign-id-case.raw-recipes.deepseek-v4.1-flash.1` | exact | 3/3 | 23 | 338,543 | 100 | 0.011 |
| campaign-id-case | expert | `campaign-id-case.expert.deepseek-v4.1-flash.3` | wrong: no incident | 0/3 | 3 | 17,257 | 68 | 0.004 |
| campaign-id-case | expert-decision | `campaign-id-case.expert-decision.deepseek-v4.1-flash.1` | exact | 2/3 | 12 | 93,236 | 229 | 0.015 |
