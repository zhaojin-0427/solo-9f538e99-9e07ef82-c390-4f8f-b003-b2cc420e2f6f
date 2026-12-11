# Race timing store

A small, dependency-free (Node.js standard library only) HTTP service that
stores timing-point readings from mountain-trail-race card readers.

Readers are unreliable: they lose connectivity, retransmit, and sometimes
produce a bad read that a referee must void. The service therefore has to be
idempotent on receipt numbers, crash-safe on acknowledgement, able to recompute
an athlete's score when a reading is voided or a late earlier reading arrives,
and able to seal + compact a point's data while the rest of the race keeps
running.

## Run it

Docker Compose:

```sh
docker compose up --build
# service on http://localhost:8080, data in the `timing-data` volume
```

Or directly with Node 18+:

```sh
DATA_DIR=./data PORT=8080 node src/main.js
```

The store is recovered before the listener opens, so `/health` returning 200
means the service is already accepting requests.

## API

All bodies are JSON. Timing points are opaque strings (`CP1`, `start`,
`finish`, ...). Athletes are integer bib numbers. Timestamps are integer
milliseconds.

| Method | Path | Meaning |
| --- | --- | --- |
| POST | `/points/:cp/readings` | Report a reading `{readId, bib, ts}` |
| POST | `/points/:cp/readings/:readId/void` | Void a misread by receipt id |
| POST | `/points/:cp/void` | Void an athlete's current score `{bib}` |
| POST | `/points/:cp/seal` | Seal the point (idempotent) |
| POST | `/points/:cp/compact` | Compact a sealed point's data |
| GET | `/points/:cp/results` | Winning reading of every athlete at the point |
| GET | `/points/:cp/results/:bib` | Winning reading of one athlete |
| GET | `/athletes/:bib/segment?from=CP1&to=CP2` | Split time between two points |
| GET | `/athletes/:bib/segment` | Every adjacent split, in race order |
| GET | `/health` | Readiness (`ok` only after recovery) |

Status codes for a report:

* `201` — new reading recorded (durably, before the response)
* `200` — identical retransmission of an already recorded receipt (not stored twice)
* `409` — same receipt number with different content, or the point is sealed

Void returns `200` (idempotent), `404` for an unknown receipt, `409` when the
point is sealed. Seal and compact return `200`; compact returns `409` if the
point is not sealed yet.

A point may also be addressed through the body (`POST /readings {point,...}`),
and common field aliases (`athlete`, `checkpoint`, `time`, `id`) are accepted
on input, so readers with fixed payload formats do not need a translation
layer.

## Semantics

* **Dedupe**: a receipt number is recorded once, globally. An identical body is
  acknowledged without a second record; any differing body is a conflict.
* **Best reading**: an athlete's result at a point is the earliest-timestamped
  non-voided reading. Voiding removes it and the next-earliest becomes the
  result. A late-arriving earlier reading immediately replaces the result.
* **Segments**: `segment` subtracts the winning time at `from` from the winning
  time at `to`; if either is missing the response says `complete: false`.
  Without `from`/`to` it returns all adjacent legs ordered by the winning
  timestamps, each with the receipt ids used.
* **Sealing**: after `seal`, both reports and voids for that point return
  `409`. Sealing is persisted before it is acknowledged.
* **Compaction**: only sealed points can be compacted. Since a sealed point can
  never change again, compaction keeps only each athlete's winning reading and
  drops everything else, then removes the point's journal.

## Durability

Every acknowledged report or void has been written and `fsync`ed as part of a
group commit; the HTTP response is only sent after that fsync completes. On
SIGTERM the listener closes and pending writes are flushed; SIGKILL is equally
safe because nothing is acknowledged before its fsync.

A record is framed as `[u32 length][u32 crc32][body]`, and each point has its
own journal file. On startup, recovery replays journals until the first
incomplete or checksum-failing frame, truncates the file there (a torn tail can
only ever be the un-acknowledged write in progress), and reopens for writing.
Recovery is streaming and single-pass, so 300k readings restore in well under a
second.

Compaction writes a `.tmp` file, fsyncs it, then renames it into place. A crash
before the rename leaves the journal untouched; a crash after it leaves the
base file, which recovery adopts even if `state.json` was not updated. The
result is identical either way, and the temp file is removed on boot.

Sealing is persisted to `state.json` with an atomic rename before the seal is
acknowledged. Compaction of one point touches only that point's file, so other
points keep accepting reports and answering queries.

## Size

Compaction stores, per point, one record per athlete. The encoder picks the
smaller of two layouts (ordered by bib or by receipt-id, with front coding and
delta encoding) and brotli-compresses it. Receipt ids that are canonical UUIDs
or bare lowercase hex are stored as bytes rather than text. For 20,000 athletes
x 5 points the sealed volume is a few hundred KiB — comfortably under 4 MiB
even with long opaque receipt ids.

## Verification

`node tests/acceptance.mjs` runs the full evidence suite against a fresh temp
volume: 300,000 reports (20,000 athletes x 5 points x 3 reads), per-request
latency, SIGKILL with all 300k un-compacted, restart-to-serving time,
seal/409, compaction, final volume size, live writes and queries on other
points during compaction, SIGKILL mid-compaction, and an injected torn tail. It
writes `acceptance.json` (metrics + checks) and `acceptance.log` into an output
directory (`--out DIR`, default `$SOLO_CHECK_OUTPUT_DIR`).

`--id-format uuid` and `--id-format hex64` rerun the size measurement with
vendor-style receipt ids; `--athletes`/`--reads-per-athlete` shrink the run for
quick checks. `node tests/smoke.mjs` is the fast functional check. Both are
plain Node scripts with no dependencies.
