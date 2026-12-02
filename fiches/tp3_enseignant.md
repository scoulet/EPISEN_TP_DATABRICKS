# Instructor Guide — TP3

## Learning objectives

- Assign a clear responsibility to Bronze, Silver, and Gold.
- Build an end-to-end pipeline with explicit rejects.
- Write in Delta when a volume is available.
- Observe an update and its history.
- Express measurable quality and reduce personal data in a view.

## Schedule — 180 minutes

| Exercise | Duration | Purpose |
|---|---:|---|
| Architecture and configuration | 15 min | Responsibilities and workspace capability |
| Bronze | 25 min | Faithful preservation and ingestion traceability |
| Silver | 35 min | Contract, deduplication, join, and rejects |
| Gold | 25 min | Indicator granularity |
| Delta update | 25 min | Transaction and history |
| Quality and privacy | 35 min | Checks and minimization |
| Recap | 20 min | Architecture, ACID, governance |
| **Total** | **180 min** | |

## Key teaching points

- Bronze/Silver/Gold are primarily levels of quality and responsibility.
  Separate paths or tables are one possible materialization.
- A reject is data to diagnose. Storing its failure reason would be a useful
  production enhancement.
- The Delta log adds history and transactions to data files.
- The example observes a transaction and its history; alone, it does not prove
  isolation, atomicity, and recovery in every scenario.
- Pseudonymization reduces direct identifier exposure, but predictable hashing
  remains vulnerable to dictionary attacks.
- A useful Gold view should contain only columns required for its purpose.

## Fallback without permissions

Keep `WRITE_ENABLED = False` and run every rule in memory. Do not present this
mode as a persistence, concurrency, or ACID test. The fallback preserves the
transformation and quality objectives.

## Common errors

| Symptom | Cause | Response |
|---|---|---|
| `review_status` missing at `UPDATE` | Column added after the write | Add the status to `silver_df` before the first `save` |
| DeltaTable/Delta error | Compute or workspace lacks the integration | Use the fallback and note the limitation |
| Write refused | Incorrect catalog/volume or permissions | Never test in an arbitrary shared path |
| `gold_safe` retains a direct identifier | Selection too broad | Explicitly select the final columns |
| Students mention anonymization | Privacy confused with hashing | Discuss re-identification, access, secrets, and context |

## Expected checks

- `valid + rejected == deduplicated`.
- No duplicate `admission_id` in Silver.
- No null date or service in Silver.
- No `patient_token` in the pseudonymized view.
- In Delta mode: at least two versions after the write and update.

## Instructor verification

Run `31_tp3_corrige.py` on the target compute. Separately test the Unity Catalog
paths with a student account and an instructor account. The update and history
demonstration depends on the workspace's actual Delta support.
