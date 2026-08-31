# 7. Clustering Key Trigger

## Decision

Neither `RAW.TRADES_RAW` nor `CORE.TRADES_CURRENT` gets an explicit
clustering key at initial build. The trigger condition and the exact
commands to run if that changes are decided now, not deferred to a future
ad hoc investigation:

**Trigger:** `WAREHOUSE_METERING_HISTORY` or query profiles show degrading
partition pruning (rising bytes scanned per query, rising `WH_TRANSFORM`
credit consumption trend unexplained by data volume growth alone) as RAW/CORE
history grows.

**Action, when triggered:**

```sql
ALTER TABLE RAW.TRADES_RAW CLUSTER BY (DATE(load_ts));
ALTER TABLE CORE.TRADES_CURRENT CLUSTER BY (trade_date);
```

## Context

Snowflake micro-partitions are automatically clustered by insertion order by
default, which is sufficient for most access patterns at low-to-moderate
data volume. An explicit clustering key adds ongoing reclustering credit
cost in exchange for maintained partition pruning as a table grows and its
natural insertion-order clustering degrades (e.g., from out-of-order
backfills). At this case study's volume, that cost isn't justified yet
— but the 10,000x scalability question in the case study rubric needs an
answer that's a concrete, ready-to-run command, not a hypothetical "we'd add
clustering keys if needed."

## Options Considered

1. **Cluster by trade_date/load_ts from day one.** Guarantees pruning
   stays good as data grows, but pays reclustering credits immediately for a
   benefit that doesn't matter at current volume — pure cost with no offsetting
   benefit at this scale.
2. **Never cluster, re-decide from scratch if it ever becomes a problem
   (rejected).** Defers the cost, but leaves the 10,000x answer as an
   unspecified "we'd investigate it" — exactly the kind of narrated-but-not-
   buildable lever the case study's rubric asks to avoid.
3. **No clustering key now, but pin the exact trigger and exact command
   (chosen).** Zero added cost today; the 10,000x answer is a two-line
   `ALTER TABLE` a reader can run immediately, not a future design exercise.

## Evaluation Criteria

- No unnecessary reclustering cost at current (trial/case-study) volume.
- The 10,000x scale answer must be concrete and immediately executable, not
  hypothetical.
- The trigger condition must be observable with tooling this project already
  has (`WAREHOUSE_METERING_HISTORY`, query profiles) — no new monitoring
  infrastructure required to detect when to act.

## Trade-offs

- If growth is fast and unmonitored, pruning could degrade for a window
  before someone notices the `WAREHOUSE_METERING_HISTORY` trend and applies
  the `ALTER TABLE` — accepted, because the observability layer already
  surfaces warehouse credit trends, so this isn't a blind spot, just a
  manual step gated on an existing signal.
- The clustering columns chosen (`DATE(load_ts)` for RAW, `trade_date` for
  CORE) are a best-effort choice based on expected query patterns (date-range
  scans) rather than a profiled decision, since there's no production query
  history yet to profile against.

## Consequences

- No Terraform or dbt change is required today — this ADR is the artifact
  that makes the decision reviewable and the future action non-hypothetical.
- Whoever later applies the `ALTER TABLE` should reference this ADR's trigger
  condition in the change, not re-derive a new one.

## Rollback Strategy

`ALTER TABLE <table> DROP CLUSTERING KEY;` removes a clustering key with no
data loss (data is untouched; only Snowflake's automatic reclustering
behavior changes) — safe to try and revert if the applied key doesn't
improve pruning as expected.
