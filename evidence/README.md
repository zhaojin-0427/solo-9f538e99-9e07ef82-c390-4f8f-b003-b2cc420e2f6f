# Verification evidence

All evidence here was produced by `tests/acceptance.mjs` against a fresh
temporary data volume; nothing was hand-written.

* `acceptance-run/acceptance.json` — machine-readable metrics and the 62
  pass/fail checks from the final run.
* `acceptance-run/acceptance.log` — the same run, human-readable, including
  server-side recovery and slow-request lines.

## Headline numbers from that run

| Requirement | Result |
| --- | --- |
| 20,000 athletes x 5 points, 300,000 readings written | all acknowledged, 8,721 reports/s, p50 4.6 ms, p99 21 ms |
| Restart with 300k un-compacted readings, serving under 3 s | 794 ms from SIGKILL to first `/health` 200 |
| Sealed + compacted volume under 4 MiB | 208,858 bytes (0.199 MiB) for all five points |
| Single report within 200 ms while another point is compacting | max 84.0 ms across 1,108 live writes + queries, zero errors |
| Compaction interrupted by SIGKILL | results identical before/after, point still sealed |
| Torn tail record injected after acknowledged writes | every acknowledged reading survives, only the partial tail dropped |

## Reproduce

```sh
node tests/acceptance.mjs --out /tmp/acceptance --athletes 20000
# size with vendor-style receipt ids:
node tests/acceptance.mjs --out /tmp/acceptance-uuid --athletes 20000 --id-format uuid
node tests/acceptance.mjs --out /tmp/acceptance-hex --athletes 20000 --id-format hex64
```

The size bound holds for all three receipt formats. Measured final volumes for
300,000 readings, 20,000 athletes, 5 points:

| Receipt id format | Sealed + compacted volume |
| --- | --- |
| sequential (`read-CP1-000123-0`) | 0.199 MiB |
| UUID canonical | 1.775 MiB |
| 64-char bare hex (SHA-256 style) | 3.331 MiB |

The archived run uses the sequential format because it is the default. The
UUID and hex64 figures come from full runs of the same suite with
`--id-format uuid` and `--id-format hex64`.
