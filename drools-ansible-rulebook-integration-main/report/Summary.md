# Load test summary: match / unmatch (1.0.9 - 1.0.15)

Source: `<version>/result_all.txt`.

- Memory = peak memory (MB, 1 MB = 1,048,576 bytes), Time = elapsed time (ms). Raw values are in the result files.
- `1.0.12` is the result of tag `1.0.12-beta1`; `1.0.13` is the result of tag `1.0.13-beta1`.
- noHA only: 1k/10k/100k/1m events.
- Change = 1.0.15 vs 1.0.9.
- Each value is a single run. Time varies by roughly +-15-25% between runs of the same code for small sizes, so small differences are not significant.

## Memory (MB)

| Scenario | Events | 1.0.9 | 1.0.10 | 1.0.11 | 1.0.12 | 1.0.13 | 1.0.14 | 1.0.15 | Change |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| match | 1k | 5.12 | 5.15 | 5.12 | 5.16 | 5.23 | 5.02 | 5.09 | -0.6% |
| match | 10k | 5.16 | 5.17 | 5.19 | 5.17 | 5.21 | 5.04 | 5.08 | -1.6% |
| match | 100k | 5.15 | 5.16 | 5.16 | 5.18 | 5.18 | 5.04 | 5.04 | -2.1% |
| match | 1m | 5.18 | 5.21 | 5.20 | 5.22 | 5.19 | 5.05 | 5.06 | -2.3% |
| unmatch | 1k | 5.12 | 5.14 | 5.08 | 5.15 | 5.18 | 5.02 | 5.07 | -1.0% |
| unmatch | 10k | 5.11 | 5.10 | 5.11 | 5.17 | 5.16 | 5.01 | 5.05 | -1.2% |
| unmatch | 100k | 5.11 | 5.11 | 5.11 | 5.12 | 5.15 | 5.01 | 5.01 | -2.0% |
| unmatch | 1m | 5.12 | 5.12 | 5.14 | 5.13 | 5.15 | 5.04 | 5.02 | -2.0% |

## Time (ms)

| Scenario | Events | 1.0.9 | 1.0.10 | 1.0.11 | 1.0.12 | 1.0.13 | 1.0.14 | 1.0.15 | Change |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| match | 1k | 198 | 192 | 198 | 188 | 186 | 178 | 179 | -9.6% |
| match | 10k | 661 | 691 | 672 | 699 | 665 | 630 | 689 | +4.2% |
| match | 100k | 3,820 | 3,905 | 3,660 | 3,835 | 3,944 | 3,478 | 3,649 | -4.5% |
| match | 1m | 35,355 | 35,344 | 35,754 | 35,319 | 35,214 | 31,881 | 28,241 | -20.1% |
| unmatch | 1k | 113 | 120 | 127 | 117 | 136 | 151 | 119 | +5.3% |
| unmatch | 10k | 395 | 405 | 412 | 432 | 396 | 391 | 371 | -6.1% |
| unmatch | 100k | 1,752 | 1,665 | 1,660 | 1,770 | 1,712 | 1,584 | 1,720 | -1.8% |
| unmatch | 1m | 14,705 | 14,846 | 14,304 | 14,804 | 14,719 | 12,486 | 12,777 | -13.1% |
