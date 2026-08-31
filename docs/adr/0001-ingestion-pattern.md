# 1. Ingestion Pattern

## Decision

Ingest trade files into `RAW.TRADES_RAW` via **micro-batch PUT + COPY INTO**
(`load_to_snowflake.py`), landing the full JSON payload as `VARIANT` with no
transformation, and rely on Snowflake's **default file-name+hash load
history** for same-file dedup — `load_to_snowflake.py` never passes
`FORCE=TRUE`. A second, explicit check (`CONTROL.DUPLICATE_FILE_LOG`)
catches the case that default skip can't: the same content re-arriving under
a **different** file name.

## Context

Trade files arrive as discrete, generator-produced (or, in production, a
real uploader's) `.jsonl` files — not a continuous event stream. The
ingestion layer needs to be lossless (nothing silently dropped except by an
explicit, audited decision), safe to re-run (an operator or a retry
shouldn't double-load data), and needs to give the monitoring layer an
observable signal when something arrives more than once.

## Options Considered

1. **CDC from a source database (rejected).** There is no upstream OLTP
   database in this case study's scope — trades arrive as files from a
   generator/uploader, not database changes to capture. Would require
   inventing a source database that doesn't otherwise exist.
2. **Continuous streaming ingestion (e.g. Snowpipe Streaming / Kafka)
   (rejected for this scope).** Real-time ingestion adds operational
   complexity (a running streaming client, ordering/backpressure handling)
   that this case study's freshness SLA (15 minutes, file arrival to CORE)
   doesn't require — a 15-minute SLA is comfortably met by micro-batch
   PUT/COPY INTO on a schedule, and the case study's own data model is
   file-oriented (discrete `.jsonl` batches), not an event stream.
3. **Micro-batch PUT + COPY INTO (chosen).** Matches how the data actually
   arrives (discrete files), meets the freshness SLA with headroom, and
   gives row-level fault tolerance (`ON_ERROR='CONTINUE'`) and file-level
   load history for free, from Snowflake's own COPY INTO semantics — no
   custom exactly-once/dedup infrastructure to build for the common case.

## Evaluation Criteria

- Losslessness: nothing dropped without an explicit, auditable reason.
- Idempotency: re-running the loader against the same file must be a safe
  no-op, not a manual "did this already load?" check.
- Observability: a resend under a different filename must be detectable,
  not silently double-counted downstream.
- No infrastructure beyond what this case study's freshness SLA actually
  requires.

## Trade-offs

- File-name-based load history (Snowflake's default) only protects against
  the *exact same file* being reloaded — it does not, by itself, catch
  identical *content* re-submitted under a new name (an operator retry that
  renames on resend, or `generate_trades.py --replay-file`). Accepted,
  because that gap is closed by the second, explicit `record_hash`-based
  check into `CONTROL.DUPLICATE_FILE_LOG` — rather than trying to make
  Snowflake's built-in mechanism do something it isn't designed for.
- Both dedup paths are non-fatal to the load itself: RAW is intentionally
  append-only/immutable, so a duplicate lands in RAW either way. The actual
  protection against a duplicate corrupting business state lives downstream,
  in `merge_versioned_entity` (a duplicate of an already-accepted
  version is just a no-op REPLACE under the version-gated upsert). The
  RAW-layer checks exist for auditability of *how often* duplicates arrive,
  not to prevent them from landing — a deliberate separation of concerns
  between "record it happened" (the RAW load path) and "make it harmless"
  (the merge macro).
- Micro-batch (not streaming) means data freshness is bounded by the
  orchestration schedule, not near-real-time. Accepted: the 15-minute
  freshness SLA doesn't require streaming, and this can be revisited if a
  future SLA does.

## Consequences

- `RAW.TRADES_RAW` never receives a destructive write (no `FORCE=TRUE`, no
  `DELETE`/`UPDATE`) — its append-only property is a load-path guarantee,
  not just a schema convention, which is what lets the retention design
  treat it as safely reconstructable.
- `CONTROL.DUPLICATE_FILE_LOG` becomes a required input to the monitoring
  layer: a spike in duplicate detections is a signal worth alerting on (a
  flaky uploader, a retry storm), even though it isn't a correctness
  failure.
- The backfill/reprocessing design can reuse this same loader path
  unchanged, since idempotency was built in here rather than bolted on later.

## Rollback Strategy

If micro-batch PUT/COPY INTO ever needs to be replaced by a streaming
ingestion path (e.g. a future sub-minute freshness SLA), `RAW.TRADES_RAW`'s
shape is ingestion-mechanism-agnostic (raw `VARIANT` + load metadata) — a
streaming loader could write into the same table with the same columns, and
the switch would be isolated to the load path (`load_to_snowflake.py` and
its orchestration), with no schema or downstream change required.
