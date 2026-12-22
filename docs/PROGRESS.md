# Linewerk — Progress

> The mentor's memory. Updated at the end of every session with the block the mentor provides.
> Header sections are edited in place; the session log is append-only, **newest entry first**.

## Current position

- **Next session:** W3S1 — Dimensional model
- **Week:** 3 of 6 — Gold, SPC, SCD2 and first findings
- **Plan status:** behind the original plan, rescheduled (roadmap v1.2)
- **Started:** 2026-11-20 · **Target finish:** ~2027-02-12 (break 28 Dec – 8 Jan)

## Milestones

- [x] **M1** — Environment works, data profiled, real numbers known (Week 1)
- [x] **M2** — Long-format silver tables, partitioned and benchmarked (Week 2)
- [ ] **M3** — Star schema + SCD2 control limits + first findings (Week 3)
- [ ] **M4** — Live replay monitored against current limits (Week 4)
- [ ] **M5** — Same gold code scheduled on Databricks, CI green (Week 5)
- [ ] **M6** — Project published: dashboard, findings, README, final post (Week 6)

## Measured numbers

> Filled in as they are measured. These end up in the README and in interview answers. Never estimate here.

| Metric | Value | Measured in |
|---|---|---|
| Raw data size on disk (in-scope files) | 9.36 GiB unzipped (658 MiB zipped): numeric 1.99 GiB ×2, date 2.69 GiB ×2 | W1S2 |
| Parts (train / test) | train 1,183,747 / test 1,183,748 | W1S2 / W1S3 |
| Columns (numeric / date) | train_numeric 970 (Id + 968 features + Response), test_numeric 969 / date 1,157 (Id + 1,156) | W1S2 / W1S3 |
| Lines / station IDs | 4 lines, 52 station IDs (S0–S51), 50 with numeric features | W1S3 |
| Explicit schema vs inferSchema (train_numeric, read + count) | 1.77 s vs 5.64 s (~3.2×) | W1S2 |
| Non-null measurements (= silver rows) | train 216,741,930 / test 216,694,404 / total 433,436,334 (18.9% of wide cells) | W1S3 |
| Null count, 968 columns: single pass vs per-column loop | 15.0 s / 2 jobs vs ~24 min / ~1,936 jobs (loop measured on 20 columns, extrapolated) | W1S3 |
| Time span (all D columns) | train 0.00 – 1718.48 / test 0.00 – 1718.49 (shared axis) | W1S4 |
| Stations where all D values of a part are equal | 50 / 52 (exceptions L1 S24, S25) | W1S4 |
| L1 in-station spread (rows where hi != lo) | S24 p50 0.03 / p99 0.14; S25 p50 0.12 / p95 13.4 / p99 19.1 (time units) | W1S4 |
| Overall failure rate | 0.581% (6,879 / 1,183,747) | W1F |
| Failure rate per line | L0 0.538% / L1 0.726% / L2 0.721% / L3 0.581% (L3 visited by 99.95%) | W1F |
| numeric ↔ date Id completeness | 1:1 in train and test (no nulls, duplicates or one-sided Ids) | W1F |
| Time unit (assumption) | weekly ACF peak 16.80 units, daily ~2.40 → 1 unit ≈ 10 h, 0.01 ≈ 6 min, ≈ 102 weeks | W1F |
| Parts without measurements / timestamps | train 582 / 582, test — / 583 | W1F |
| Bronze size (train_numeric) | 258 MiB Delta (270,131,473 B, 16 files) vs 2.0 GB CSV (~7.9×) | W2S1 |
| Bronze write time (local) | train_numeric 43.8 s / test_numeric 34.8 s / train_date 55.4 s / test_date 60.1 s; read-back check 0.4–0.7 s | W2S1 |
| Silver build time | train L0: 39,903,521 rows, key check 6.5 s, join + write 22.2 s, read back 0.6 s (full build: W2S3) | W2S2 |
| Timestamp join (L0, sort-merge) | shuffle write 478.0 MiB (measurements) + 80.7 MiB (station ticks), read 558.7 MiB, no spill, AQE → 10 post-shuffle tasks | W2S2 |
| Silver train_measurements (full) | 216,741,930 rows, 660.1 MiB, 50 files (13.1–13.3 MiB); key check 19.7 s, join + write 99.6 s | W2S3 |
| Silver test_measurements (full) | 216,694,404 rows; key check 16.8 s, join + write 95.4 s | W2S3 |
| Train part × station timestamp rows | 14,382,158 | W2S3 |
| Train silver build (Spark UI) | shuffle write 2.3 GiB, reduce stage 50 tasks, shuffle read median 49.8 / max 50.1 MiB, no spill | W2S3 |
| Layout benchmark (train, S6 = 0.47% of rows) | A 50/50 files read; B partitionBy station 9/450 files (1.47 s → 0.44 s), 450 files with median 0.4 MiB; liquid clustering 1 file (default target) or 9 files at ~64 MiB, all covering stations [0, 51]. S30 query (30.6% of rows) 14–17 s and failure-rate scan 3.6–4.0 s in every layout | W2S3 |
| Query speed-up after layout optimisation | S6 query: 1.47 s → 0.44 s (~3.3×) with partitionBy station, at the cost of 450 files (median 0.4 MiB); not adopted, silver stays plain (DEC-023). Revisit for fact_measurement (W3S1) | W2S3 |
| Alarms: naive join vs point-in-time (SCD2) | — | — |
| Streaming throughput (events/s) and latency | — | — |

## Weak spots

> Concepts to revisit in recall checks until they are solid.

- Why Spark runs natively on macOS: Docker runs inside a Linux VM that reserves RAM; native leaves 8–10 GB for the driver
- Spark memory in local mode: spark.driver.memory is the whole budget; ~300 MB reserved, ~60% of the rest is the unified execution/storage pool; must be set before the JVM starts
- Driver and executor share one JVM in local[*]; tasks run in parallel as threads (one per core), not one after another
- Kafka bootstrap vs advertised.listeners: first connection works, then the client uses the advertised address from the metadata (Docker hostname trap)
- Job vs stage vs task: job = one action, stage = split at each shuffle, task = one per partition
- Reading physical plans in plain words: partial/final aggregate around one Exchange; broadcast join vs sort-merge join; hash partitioning (same key → same partition)
- `df.count()` (action, returns a number) vs `df.groupBy().count()` (transformation, returns a DataFrame)
- CSV column pruning: `count()` can skip parsing values; an aggregation over all columns cannot
- Shuffle = new stage, not new job; post-shuffle aggregation runs in shuffle-partition many tasks, not one
- Action vs transformation vs column expression: `F.count()` is a recipe line, `df.count()` starts a job; Python loops that build expressions are not actions — improving (W2S1: F.count vs first() correct)
- One action ≥ one job: AQE runs each shuffle stage as its own job
- Global agg → `Exchange SinglePartition`, 1 final task; `groupBy` → shuffle-partition many tasks
- Delta history records commits (writes) only, not reads
- Parquet count(*) uses footer metadata; CSV must scan all bytes — solid (W2S2)
- Broadcast threshold is absolute (10 MB), not relative — estimate the small side in MB before predicting the join
- Join on a duplicate key returns every matching pair (fan-out); MERGE errors instead
- Logical vs physical plan: Exchange nodes only appear in the physical plan; separate actions are separate jobs
- Shuffle (always disk) vs spill (only when memory runs out)
- Spill goes to local disk (spark.local.dir), not the CPU; OOM is when even spilling is not enough
- Skew = too many rows for one key; hash partitioning ignores gaps and order
- Spark UI: identify the stage by description and data size; a 1-task stage cannot show skew
- Failed write (no commit, old table stays) vs failed check after the commit (wrong table is live)
- Shuffle = same key to the same partition (hash, not random); only the arrival order is not guaranteed
- A join reuses an existing partitioning: `groupBy(part_id)` + join on `part_id` = 2 Exchanges, not 3
- Null in a CHECK: the comparison returns null (not false); Postgres lets it pass, Delta rejects anything that is not exactly true
- One Exchange scatters and gathers; a sort-merge join has two because it has two sides
- Time travel (table versions) vs SCD2 (business validity)
- Precision (of the flagged parts, how many really fail) vs recall (of the failing parts, how many we caught)

## Parking lot

> Good ideas and tangents that are not for the current session. Reviewed on Flex Days.

- W5: spark.py master and config.py root detection both assume a local repo; add an env var override (e.g. LINEWERK_DATA_DIR) for Databricks
- Verify that the two 476-byte part-00000 files in the smoke table are empty schema-only files (optional)
- Convention: Kafka topic names use dots only, never underscores (metric name collision warning)
- W5: branch protection on main — CI must pass before merge
- W2 silver build: compute row-level expressions once and combine aggregates into one agg; check in explain() whether subexpression elimination applies
- global_time_range: use least/greatest over all D columns (2 expressions instead of 2,312; was the slowest pass, 32.7 s)
- W3S1: align weekly bucket boundaries to the weekend gaps (fold start-time histogram mod 16.8, take the quietest phase)
- Schema change on rerun: what does mode("overwrite") do when the schema changes? (overwriteSchema)
- test_write_bronze_is_idempotent: history-count assert also passes with append — assert mode == Overwrite or comment it
- W2S4 quality: tightening a CONSTRAINT the old table does not meet blocks the fix — ADD CONSTRAINT validates existing rows and fails, so the rebuild cannot start (a changed rule is already dropped by then). Today: delete the table and rebuild; decide a real procedure later
- W3 (optional): attach line/station/feature as literals inside the unpivot instead of a broadcast join on a string column
- W5: `--hold-ui` uses input(); keep it off in CI / Databricks
- W3S1: layout for fact_measurement. Test CLUSTER BY (station) alone and smaller target sizes.
- A vs C on Q2 (0.92 s vs 0.13 s, stable): explain with scan metrics in the UI (files read, scan time).
- Hypothesis (unverified): liquid clustering assigns rows to files by range but doesn't sort rows within a file (C's single file = A's 50 runs back to back).
- W3: L1 parts outside the 8 most common L1 routes may fail at ~1.6% (rough: line counts come from measurements, paths from timestamps). Verify.
- W3: S24 routes 0.648% vs S25 routes 0.347% (top 8 L1 routes). Variant or time period? Association, not cause.
- W3S1: 7,926 distinct flow paths, 3,249 with one part: `dim_flow_path` needs a grouping strategy
- `measurements` recomputes station times from bronze instead of reading `station_visits`
- Before W3S2: check for product mix before computing SPC limits — look for two-peaked feature distributions; test whether the set of measured features (or the unopened categorical file) can act as a variant fingerprint
- W3S4: S24 vs S25 failure rate (0.648% vs 0.347% on the 8 most common L1 paths) — compare matched path pairs that differ only in S24/S25 to hold the route constant; still association, not cause (time period could confound)

## Open questions

- —

---

## Session log

### 2026-12-22 — W2F — Retro, new schedule and silver catch-up
- **Status:** partially done (post #3 is written in a separate chat)
- **Done:** Retro and new schedule (roadmap v1.2). Station → exactly one line check on the combined numeric and date headers (`stations_on_several_lines`, DEC-014), also run before `station_visits` is written. Warning `d_values_differ` on `station_visits`, S24/S25 excluded (DEC-015). VACUUM decision. `make silver` rebuilt both splits: +0 vs profiling, 0 violations, 0 warnings; all tests pass.
- **Not done / moved:** Post #3 → LinkedIn chat.
- **Learned:** One Exchange both scatters and gathers; a join reuses a matching partitioning. Wrong data → constraint, unusable row → quarantine, valid but unexpected → warning. Time travel shows old table versions, SCD2 shows what was valid when a part was measured.
- **Struggled with:** Counting Exchanges (3 instead of 2, then got the follow-up right). Chose quarantine for valid but unexpected rows. Wanted longer VACUUM retention to keep old control limits.
- **Decisions:** DEC-026
- **Interview Q:** How does a 0.6% positive rate change how you evaluate results? → ok
- **LinkedIn note:** Time travel tells you what the table looked like; SCD2 tells you which limit was valid when the part was measured.
- **Next:** W3S1 — Dimensional model

### 2026-12-16 — W2S4 — Remaining silver tables and data quality
- **Status:** done
- **Done:** `station_visits` (train 14,382,158 / test 14,387,551 rows) and `parts` (1,183,747 / 1,183,748, equal to bronze) with `flow_path`; `transforms/flow_path.py` written by hand. `quality/checks.py`: CHECK constraints, warning rules, `count_matches`, `ensure_constraints`. `batch_silver`: bronze input checks before the write, constraints at commit time, warnings after it. `make silver` and `make lake`. `make silver` rebuilt both splits: measurements +0 vs profiling, 0 violations, 0 warnings. 92 tests pass. H6 confirmed: the 582 train parts without measurements are the 582 without timestamps (2 failures among them).
- **Not done / moved:** D values equal within a station (DEC-015), station → exactly one line (DEC-014), VACUUM decision → W2F. H1, H2, H3, H5 → W3.
- **Learned:** An atomic write protects against half-written data, not against wrong data: a check after the commit is too late. Order is not guaranteed after a shuffle, so sort inside the aggregated array. NaN is greater than every number in Spark; Delta treats a null CHECK result as a violation, and constraints survive an overwrite. Uniqueness of a 217M-row table can follow from checking its small inputs.
- **Struggled with:** Mixed up a failed write with a failed check after a successful commit. Chose "warn" for duplicate part Ids. Named only the cost of `orderBy` + `collect_list`, not the wrong order. Skipped three predictions.
- **Decisions:** DEC-024, DEC-025
- **Interview Q:** Fail the pipeline or quarantine the bad rows — how do you decide? → ok
- **LinkedIn note:** `CHECK (value >= 0)` lets NaN through, because in Spark NaN is greater than every number.
- **Next:** W2F — Retro, LinkedIn post, catch-up

### 2026-12-08 — W2S3 — Full silver build and layout benchmark
- **Status:** done
- **Done:** Full silver build for both splits (option A: one overwrite per split): `train_measurements` 216,741,930 rows, `test_measurements` 216,694,404 rows, both +0 vs profiling, 0 null `ts`. Read the Spark UI for the train build: map stage 58 s / 8 tasks / 2.3 GiB shuffle write; reduce stage 38 s / 50 tasks (AQE coalesced from 200), shuffle read median 49.8 MiB vs max 50.1 MiB (no skew), no spill. Mapped the logical plan of the save command node by node to the transform functions. Defined 4 benchmark queries (Q1 large station, Q1b median station, Q2 one part, Q3 failure rate per station). `jobs/benchmark_layouts.py` (🟡, spec by mentor, code by Claude Code, reviewed and run by Hasan) with per-file station coverage read from the Delta log; layouts A / B (partitionBy station) / C (liquid clustering station, part_id) / D (C with ~64 MiB target files). `docs/benchmark.md` with conclusion; DEC-023.
- **Not done / moved:** Hand-filled "files read" UI table skipped (Delta-log coverage counts give the same evidence). W2S4 → next session.
- **Learned:** Data skipping uses per-file min/max stats in the Delta log; hash-distributed files all cover the full range, so nothing can be skipped. The number of files a write produces = tasks of the last stage × partition values each task holds (B: 9 read tasks × 50 stations = 450). Partitioning locks the table to one axis and causes small files; liquid clustering with too few output files changes nothing, and even at 9 files it sliced by `part_id` only. A layout only helps selective queries: a query returning 30% of the table is dominated by its sort, and a full scan by the scan.
- **Struggled with:** Said spill goes to the CPU (it goes to local disk). Thought gaps or order in `part_id` cause hash skew (skew = many rows for one key). Read the wrong stage first (`first()` read-back check, 1 task, so no distribution to compare). Expected joins in the `save` command's plan (it shows the logical subtree; the real execution is a nested execution). Q3 SQL: grouped bronze by `station` (bronze is wide) and counted measurements instead of parts.
- **Decisions:** DEC-023
- **Interview Q:** When does partitioning hurt instead of help? → ok (small-file cost right; missing: only helps queries filtering on the partition column, one-axis lock-in, skew, measured numbers)
- **LinkedIn note:** I made my silver table "smarter" with liquid clustering and smaller files: 9 files, and every one of them still covered all 52 stations. The only layout that skipped files was partitioning, at the price of 450 files of 0.4 MiB, so I kept silver plain.
- **Next:** W2S4 — remaining silver tables (`silver_parts`, `silver_station_visits`, flow path) and data quality

### 2026-12-03 — W2S2 — Wide → long: silver measurements for Line 0
- **Status:** done
- **Done:** `transforms/unpivot.py` (`unpivot_features`, `add_feature_info` with broadcast left join, `to_measurements`) and `transforms/timestamps.py` (`to_ticks`, `station_entry_ticks` via per-station `least` + 52-column unpivot, `add_timestamps` left join on `(part_id, station)`); `_row_min_max` / D-column helpers moved to `transforms/date_columns.py`; `BRONZE_METADATA_COLUMNS` moved to `ingest/bronze.py`. Tests with hand-written expected rows (all-null part, `0.0` vs null, missing lookup entry, no Response, float ticks 1.15 / 1.1). `jobs/batch_silver.py` (🟡, spec by mentor, code by Claude Code): `--split`, `--line` (column selection before the unpivot), unique-key guard on the timestamp side before writing, expected rows from the non-null profile cache, `--hold-ui`. `train_measurements_l0`: 39,903,521 rows = profiling expectation (+0), 0 null ts.
- **Not done / moved:** Full train + test build → W2S3 task 1. Reading the physical (not logical) write plan in the SQL tab → W2S3.
- **Learned:** `unpivot` keeps null cells; filtering right after costs nothing extra because `Expand` and `Filter` run fused in one stage (`*(1)`), so the 1.15B-row intermediate never exists. Broadcast is decided by absolute size (`autoBroadcastJoinThreshold` = 10 MB), not relative size: part × station is ~14M rows ≈ 230 MB → sort-merge join with two shuffles (L0: 478 MiB + 81 MiB written, 559 MiB read). Shuffle always writes to disk; spill only happens when memory runs out (none on L0). A join returns every matching pair, so a duplicate key silently multiplies rows — guard the small side's key before writing. Parquet lets `select` read only the chosen columns, which is why narrowing to a line must happen before the unpivot.
- **Struggled with:** Broadcast reasoning ("much smaller" ≠ "under 10 MB"); skipped the realistic size estimate. Join semantics on duplicate keys (guessed error or last-wins). Counted Exchanges by method instead of by plan (included the separate `groupBy` job, counted SMJ as one Exchange); pasted the logical plan instead of the physical one. Thought `PERMISSIVE` corrupt rows would just be dropped — they can shift values into the wrong features. Initially said `select` must read all data (CSV thinking) — corrected himself after the Parquet hint.
- **Decisions:** DEC-021, DEC-022
- **Interview Q:** How do you unpivot 1,000 columns in Spark, and what happens to the row count? → ok (schema and row/cell trade-off right; missing the API, the numbers, the fused Expand+Filter point and the join cost)
- **LinkedIn note:** Unpivoting 968 sparse columns creates 1.15 billion candidate rows for one split, but Spark never holds them: Expand and Filter run fused in one stage. Line 0 came out as 39,903,521 measurements in 22 s, exactly the number my profiling predicted.
- **Next:** W2S3 — Physical layout and performance (full silver build + layout benchmark)

### 2026-12-02 — W2S1 — Bronze ingestion
- **Status:** done
- **Done:** W1F part 2 closed: LinkedIn post #1 published. `ingest/bronze.py` (`bronze_schema`, `read_raw_csv` with PERMISSIVE + `_corrupt_record`, `add_lineage` with `_metadata.file_name` and `current_timestamp`, `write_bronze` overwrite) and `jobs/batch_bronze.py` (4 tables, `--only`, read-back check, non-zero exit on row-count mismatch) + tests (corrupt double, missing token, lineage columns, idempotency); spec by mentor, code by Claude Code, reviewed and run by Hasan (DEC-016). All 4 bronze tables built: row counts match profiling, 0 corrupt rows. Ran train_numeric 3× → 3 commits, each 16 files / 270,131,473 bytes; time travel to version 0 returns 1,183,747 rows.
- **Not done / moved:** Spark UI memory monitoring skipped (no memory pressure on writes) → watch during the W2S2 unpivot.
- **Learned:** Bronze / silver / gold are layers (like dbt staging / intermediate / marts), each a set of Delta tables; each layer reads only from the previous one. A Delta table = Parquet files + `_delta_log`; tasks write files first, the log entry is written last, so a crash leaves the table unchanged. Overwrite does not delete old files, it removes them from the list — that is what makes time travel possible and why disk usage ≠ table size. Delta history records commits (writes) only, never reads. PERMISSIVE without a corrupt-record column silently nulls bad rows; with it, the raw line is kept.
- **Struggled with:** The mental model of Spark vs Delta vs CSV and what bronze/silver/gold physically are — needed a step back before any design decision (A/B table question asked too early). Predicted that reads (agg, first, count) appear in Delta history. Explained the cheap count via CSV line scanning instead of the Parquet footer.
- **Decisions:** DEC-019, DEC-020
- **Interview Q:** Why keep a bronze layer at all? → ok (single responsibility and columnar reads right; missing replayability, lineage/audit, bad-data visibility and a measured number)
- **LinkedIn note:** Wrote the same bronze table three times: every commit had exactly 16 files and 270,131,473 bytes, while the folder held 48 files — idempotency and time travel in one `ls`.
- **Next:** W2S2 — Wide → long: the core silver transformation

### 2026-12-01 — W1F (part 1) — Retro, working model, W1S4 catch-up (started 2026-11-30)
- **Status:** partially done (post #1 moved to W1F part 2)
- **Done:** Retro; new working model agreed (DEC-016). `quality/labels.py` `failure_rates` (one aggregation pass, coalesce per line) and `quality/id_mapping.py` `id_completeness` (cached Id-only frames, anti-joins both ways) + tests; `jobs/profile_labels.py`. Overall failure rate 0.581% (6,879 / 1,183,747); per line L0 0.538%, L1 0.726%, L2 0.721%, L3 0.581% (L3 visited by 99.95% of parts); 582 parts without any measurement. numeric ↔ date Ids match 1:1 in train and test. `quality/time_unit.py` `part_start_histogram` + `jobs/profile_time_unit.py`: autocorrelation of part start times peaks at 16.80 units (harmonic 33.60), daily spike ~2.40 → 1 unit ≈ 10 h (DEC-017); weekly SPC bucket (DEC-018). `docs/profiling.md` time + label section, hypotheses H5–H6.
- **Not done / moved:** LinkedIn post #1 → W1F part 2 (new chat).
- **Learned:** Column expressions (`F.*`) are recipe lines, transformations build the plan, only actions start jobs; a Python loop that builds expressions is not a Spark action. One action can open several jobs: with AQE each shuffle stage runs as its own job. A global aggregation ends in `Exchange SinglePartition` and one final task; `groupBy` ends in shuffle-partition many tasks. Every action re-reads the source unless it is cached. An unknown time unit can be estimated by mapping a periodic production rhythm (two periods with ratio 7) to the calendar — and the raw plot beats a smoothed peak-picker.
- **Struggled with:** Job vs action vs column expression ("everything stays in the air"); writing the first specs (denominator, fixture with expected output); the per-line rate prediction.
- **Decisions:** DEC-016, DEC-017, DEC-018
- **Interview Q:** How do you handle anonymised or unknown time units? → ok (method clear; said "sample" instead of full data, claimed nothing depends on the assumption, missed the 7:1 daily/weekly argument)
- **LinkedIn note:** The timestamps were anonymised, but the line kept its rhythm: a weekly peak at 16.80 units and a daily spike at 2.40 — exactly one seventh. One unit ≈ 10 hours.
- **Next:** W1F (part 2) — LinkedIn post #1, then W2S1 — Bronze ingestion

### 2026-11-26 — W1S4 (part 1) — D ↔ F mapping and in-station timestamps
- **Status:** partially done
- **Done:** Feature branch `w1s4-time-labels`. `quality/date_mapping.py`: `numbers_by_station` (header-level F/D numbers per station, fail-fast on unknown and duplicate columns), `station_time_spread` (per-station in-row min/max of D columns, all 52 stations in one aggregation via struct array + explode), `spread_quantiles` (`percentile_approx` over rows where hi != lo), `global_time_range`; tests for all of them, incl. a quantile fixture that catches a missing hi != lo filter. `jobs/profile_time.py` with `--sample`, run on train and test date files. Results: `D = F + 1` fails for 790 / 1,156 D columns (holds in 12 / 52 stations); in 50 / 52 stations all D values of a part are identical; only L1 S24/S25 differ (S24 p99 0.14, S25 p95 13.4 / p99 19.1, max 285 / 312); train and test share one time axis (0.00 – 1718.48 / 1718.49); S42 visited by 15 (train) / 20 (test) parts, S46 by 1 / 0.
- **Not done / moved:** Time-unit estimate, label distribution (overall and per line), SPC time-bucket decision, `profiling.md` time + label section, numeric ↔ date Id completeness check → W1F (catch-up).
- **Learned:** A header naming rule is a hypothesis — test it against the data. If all timestamps of a part at a station are equal, the per-feature mapping stops mattering: one `part × station → ts` is enough. `max` is dominated by single outliers; quantiles over the non-zero rows show whether a difference matters. `F.least` / `F.greatest` work across columns within a row and skip nulls (and need at least 2 arguments); `F.min` / `F.max` aggregate across rows. One `least` over all columns replaces thousands of per-column `min` expressions.
- **Struggled with:** Recall: said a shuffle creates a new job (it creates a new stage) and that the final aggregation runs in one task (it runs in shuffle-partition many tasks). Session ran past the planned 4 h.
- **Decisions:** DEC-015
- **Interview Q:** — (moved to W1F recall: unknown time units + limits from full train vs test replay)
- **LinkedIn note:** The documented D = F + 1 rule failed for 790 of 1,156 timestamp columns — then one aggregation showed that in 50 of 52 stations every timestamp of a part is identical, so the mapping I was chasing didn't matter.
- **Next:** W1F — Retro, LinkedIn post #1, catch-up on W1S4 (time unit, labels, SPC bucket, profiling.md)

### 2026-11-24 — W1S3 — Shape and sparsity
- **Status:** done
- **Done:** `naming.py` (single regex with capture groups, shared by schema and parsing); `transforms/parsing.py` (`ColumnInfo` frozen dataclass, fail-fast `parse_column`) + `build_column_lookup` with tests. `jobs/profile_shape.py`: size / rows / columns for all 4 files; test headers = train headers minus `Response`. `quality/profiling.py`: `non_null_counts` — all 968 features in one aggregation; `tests/conftest.py` with a session-scoped SparkSession. `jobs/null_count_benchmark.py`: loop vs single pass with job groups. `quality/fill_ratio.py` + `jobs/non_null_profile.py`: fill ratio per station and line in plain Python from a JSON cache (invalidated by size + mtime). `docs/profiling.md` with files, column structure, sparsity, expected silver size, hypotheses H1–H4.
- **Not done / moved:** —
- **Learned:** `df.count()` is an action, `df.groupBy().count()` is a transformation that returns a DataFrame. `F.count(col)` counts only non-null values. One aggregation over 968 columns reads the file once (15 s), a loop of counts reads it once per column (~24 min); `count()` alone is faster still because CSV column pruning lets Spark skip parsing the values. Nulls here are structural ("part did not visit this station"), and column count is a poor proxy for volume (L1: 53% of features, ~6% of filled cells). `spark.ui.retainedJobs` (default 1000) caps what the status tracker remembers.
- **Struggled with:** The `groupBy().count()` vs `df.count()` trap in the recall check; forgot what CSV column pruning means; misread one toy `count(col)` result. First `parse_column` had an inverted condition and string-typed fields (type hints are not enforced at runtime); pydantic was used without being declared in `pyproject.toml`.
- **Decisions:** DEC-013, DEC-014
- **Interview Q:** What does 81% sparsity in a ~1,000-column table tell you about storage and modelling? → ok (long format and "null = not measured" right; add the measured numbers, schema-change / per-feature-logic argument, and a concrete layout example)
- **LinkedIn note:** Counting nulls in 968 columns: a per-column loop would need ~1,936 Spark jobs and ~24 min; one aggregation took 15 s and 2 jobs. And column count lied about volume: L1 has 53% of the features but ~6% of the filled cells.
- **Next:** W1S4 — Data profiling (part 2): time and labels

### 2026-11-23 — W1S2 (finish) — Schema strategy and reading Spark plans
- **Status:** done
- **Done:** Feature-branch workflow started (`w1s2-schema-explain`, PR). `ingest/schema.py`: explicit schema generated from the CSV header (Id/Response int, all features double, fail-fast on unknown columns). `jobs/schema_benchmark.py`: explicit vs inferSchema with warm-up. Read physical plans for filter, groupBy-count and a join (broadcast vs sort-merge) and matched them to jobs/stages/tasks in the Spark UI.
- **Not done / moved:** — (join on the full tables comes in W2S2 as planned)
- **Learned:** Explicit schema needs no extra pass; inferSchema reads the whole file once more and its types depend on the rows it sees (19 int columns on a sample, 16 on the full file). A job is one action, stages are split at shuffles, tasks are one per partition; the number of read partitions is min(128 MB, file size / cores). `groupBy().count()` counts inside each partition first, then shuffles only the small partial results. A join either copies the small side to every task (broadcast) or shuffles and sorts both sides by the key (sort-merge join).
- **Struggled with:** Too many new terms at once in the explain block (HashAggregate, Exchange, AQE, codegen) — asked to slow down; plain-language explanations with the "8 shift supervisors" analogy worked. Mentor rule from now on: max 1–2 new terms per step, plain words first. Mixed up jobs and tasks in the first prediction.
- **Decisions:** DEC-011, DEC-012
- **Interview Q:** What causes a shuffle in Spark, and why is it expensive? → ok (wide ops and cost items right; state "same key must meet in one partition", disk not memory, stage boundary)
- **LinkedIn note:** inferSchema typed 19 columns as int on a 100k sample but only 16 on the full file — the same column changes type depending on the rows Spark sees.
- **Next:** W1S3 — Data profiling (part 1): shape and sparsity

### 2026-11-22 — W1S1 (finish) + W1S2 (part 1) — Kafka up, data downloaded
- **Status:** partially done (W1S1 done; W1S2 partially done)
- **Done:** Single-node Kafka 4.3.2 (KRaft, combined broker+controller) in Docker; topic `linewerk.smoke` (3 partitions) created, listed and described → W1S1 closed. Kaggle API token set up in `~/.kaggle` (outside the repo, `chmod 600`); `kaggle` + `six` added as dev dependencies (kaggle imports six without declaring it). `config.py` with repo-root-based `RAW_DIR`. `ingest/download.py`: idempotent download + unzip of the 4 in-scope files via the Kaggle Python API, temp dir + atomic rename, `.done` markers, failures propagate. Tested from a clean state and re-run (all skipped).
- **Not done / moved:** inferSchema vs explicit schema timing, select/filter/groupBy/join practice, `explain()` and Spark UI shuffle → W1S2 (continued).
- **Learned:** Kafka keeps messages after they are read (retention); consumers track their own offsets, which is what makes replay possible. Bootstrap is only the entry point: the broker returns metadata with `advertised.listeners`, and the client then connects to those addresses directly. Spark reads `.gz` (a codec) but not `.zip` (an archive), and gzip is not splittable, so raw files are stored as plain CSV. A rename on the same filesystem is atomic, so temp dir + move never leaves a half-written file.
- **Struggled with:** Many new Kafka terms at once (broker, controller, ISR, bootstrap) — a "now vs W4" split helped. Mixed up the Databricks outbound restriction with the `advertised.listeners` problem.
- **Decisions:** DEC-009, DEC-010
- **Interview Q:** How do you make a batch ingestion job idempotent? → good (clear step-by-step; add the one-line definition, "atomic rename", failure propagation, and the table-level answer)
- **LinkedIn note:** The date files are 59 MiB zipped but 2.69 GiB unzipped (47×), while the numeric files only grow 7.5× — the timestamps are so repetitive that the compression ratio already hints at how the line records time.
- **Next:** W1S2 (continued) — schema strategy, `explain()` and the Spark UI

### 2026-11-21 — W1S1 (part 2) — Java, pinned Spark + Delta, SparkSession factory, Delta smoke test
- **Status:** partially done
- **Done:** Temurin JDK 17 with `JAVA_HOME`; Python 3.12 pinned; `pyproject.toml` with `pyspark==4.1.1` and `delta-spark==4.3.1`, `uv.lock` committed; `spark.py` (`get_spark()` with Delta extensions and configurable driver memory); `jobs/smoke.py` (overwrite + append, read back, history) and `make smoke` working.
- **Not done / moved:** Kafka (KRaft) in Docker + topic listing → first ~45 min of the next session.
- **Learned:** Spark is a JVM engine controlled from Python via Py4J; Delta is a plugin (jar) inside it, so versions must match — the real limit is in the package metadata (`pyspark<=4.1.1`), not only in the compatibility table, and the resolver caught it at install time. The Delta reader trusts the log, not the folder: 7 Parquet files on disk, 5 referenced by `add` actions, `count()` = 5. One non-empty partition = one task = one file. `overwrite` + `append` is idempotent in content but history keeps growing.
- **Struggled with:** Too many new terms at once (JVM, Catalyst, Scala binary version) — asked to separate "needed now" from "later", which worked. Imported `src.linewerk` instead of `linewerk`, which hid a typo in the wheel package path (`stc/linewerk`); found it once the import was fixed.
- **Decisions:** DEC-008
- **Interview Q:** Driver vs executor — what runs where in `local[*]`, and what does it mean for memory? → ok (roles correct; missed that both live in one JVM and run in parallel, and the driver-memory-is-the-whole-budget point)
- **LinkedIn note:** My first Delta table had 7 Parquet files on disk but only 5 belonged to the table — the transaction log, not the folder, decides what the table is.
- **Next:** W1S1 (finish: Kafka) → W1S2 — Spark DataFrame fundamentals and lazy evaluation

### 2026-11-20 — W1S1 (part 1) — Repository skeleton
- **Status:** partially done
- **Done:** GitHub repo `linewerk` created; folder layout (`src/linewerk/` with `__init__.py` packages, `tests/`, `databricks/`, `docs/`); `.gitignore`; README stub; ROADMAP / PROGRESS / DECISIONS moved into `docs/`; repo connected to the Claude project and synced.
- **Not done / moved:** Java 17, `uv` project with pinned pyspark + delta-spark, `spark.py`, Delta smoke test, Kafka in Docker → W1S1 (continued), next session.
- **Learned:** Git tracks files, not folders, so empty folders need a placeholder; in Python packages that is `__init__.py`. The `src/` layout forces tests to import the installed package. In `.gitignore`, a leading `/` anchors a pattern to the repo root and a trailing `/` matches directories only.
- **Struggled with:** Mixed up Free Edition limits with paid-trial credit limits (recall check).
- **Decisions:** —
- **Interview Q:** How do you make sure raw data never ends up in a public repo, including by accident? → ok (anchoring correct; missing defence in depth: tracked files, history rewrite, pre-commit/CI checks)
- **LinkedIn note:** Day 1 of Linewerk: the first line of `.gitignore` is a licence decision — the Bosch data must never be redistributed, so the repo ships a download script instead of data.
- **Next:** W1S1 (continued) — PySpark + Delta smoke test and Kafka (KRaft) running locally

### 2026-11-19 — W0 — Project planning
- **Status:** done
- **Done:** Chose the dataset (Bosch Production Line Performance), defined the quality-team story and the four business questions, designed the architecture, wrote `ROADMAP.md` v1.0, mentor instructions, and the `PROGRESS.md` / `DECISIONS.md` templates.
- **Not done / moved:** —
- **Learned:** Databricks Free Edition is serverless-only and supports streaming only with `AvailableNow`, so Kafka and continuous streaming stay local. Control limits derived from data need versioning, which is a natural SCD2 use case.
- **Struggled with:** —
- **Decisions:** DEC-001 … DEC-007
- **Interview Q:** —
- **LinkedIn note:** The project started from a real gap in my CV: Spark, streaming and lakehouse experience.
- **Next:** W1S1 — Project skeleton and environment
