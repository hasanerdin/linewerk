# Linewerk — Decision Log

> Lightweight architecture decision records. One entry per meaningful decision: what, why, and what it costs.
> New entries go at the bottom. A superseded decision is not deleted; it gets the status `superseded by DEC-xxx`.

## Index

| ID | Title | Status |
|---|---|---|
| DEC-001 | Dataset: Bosch Production Line Performance | accepted |
| DEC-002 | Train = historical production, test = live production | accepted |
| DEC-003 | Kafka runs locally in Docker, not in a managed service | accepted |
| DEC-004 | Streaming runs locally; Databricks receives data via Volume upload | accepted |
| DEC-005 | Control limits as an SCD Type 2 dimension | accepted |
| DEC-006 | Databricks Asset Bundles instead of Terraform | accepted |
| DEC-007 | PySpark runs natively on macOS, not in Docker | accepted |
| DEC-008 | Pinned runtime: Spark 4.1.1, Delta 4.3.1, Python 3.12, Java 17 | accepted |
| DEC-009 | Kafka container without a persistent volume | accepted |
| DEC-010 | Raw files are stored unzipped as plain CSV | accepted |
| DEC-011 | Explicit schema generated from the CSV header | accepted |
| DEC-012 | Feature branches with squash-merged PRs | accepted |
| DEC-013| Parse feature names once from the header into a lookup table | accepted |
| DEC-014 | `station` is the natural key of `dim_station`; `line` is an attribute | accepted |
| DEC-015 | One timestamp per part × station, not per feature | accepted |
| DEC-016 | Working model: own, direct, accept | accepted |
| DEC-017 | Time unit assumption: 1 unit ≈ 10 hours | accepted |
| DEC-018 | SPC baseline bucket: one production week | provisional |
| DEC-019 | Bronze: one Delta table per source file, no `split` column | accepted |
| DEC-020 | Bronze CSV read mode: PERMISSIVE + `_corrupt_record` | accepted |
| DEC-021 | Silver measurements: int keys, integer time ticks, one table per split | accepted |
| DEC-022 | Timestamp join: left sort-merge join, unique-key guard before writing | accepted |
| DEC-023 | Silver layout: no partitioning, no clustering | accepted |
| DEC-024 | Flow path order: first_ts, ties broken by station number | accepted |
| DEC-025 | Batch silver fails fast; quarantine is planned for streaming | accepted |
| DEC-026 | VACUUM: manual, default 7-day retention | accepted |
| DEC-027 | Gold model: star schema, grain per table | accepted |
| DEC-028 | Week boundary at tick 1060 of the folded week | accepted |
---

### DEC-001 — Dataset: Bosch Production Line Performance (2026-11-19, W0)
- **Context:** The project needs a real dataset that is large enough to require Spark and that fits a credible story.
- **Options:** Bosch production line data (Kaggle) / German fuel prices (Tankerkönig) / Wikimedia live stream / NYC Taxi
- **Decision:** Bosch Production Line Performance, `numeric` and `date` files for train and test. `categorical` is a stretch goal.
- **Why:** Real manufacturing data from 4 lines and 51 stations, which matches my industrial inspection background. It is wide and sparse, so it creates real data engineering problems (unpivot, layout, skew). NYC Taxi is overused; Wikimedia is not industrial; Tankerkönig has stricter licence terms.
- **Consequences:** Kaggle competition rules apply: raw data is never committed and the repo ships a download script only. Features are anonymised, so there are no engineering tolerances (see DEC-005).

### DEC-002 — Train = historical production, test = live production (2026-11-19, W0)
- **Context:** Streaming must serve the story, not be added for its own sake.
- **Options:** Simulate synthetic sensor data / replay the train set / replay the test set
- **Decision:** The labelled train set is treated as historical production (baselines, control limits, findings). The unlabelled test set is replayed through Kafka in timestamp order as live production.
- **Why:** This mirrors a real setup: limits are learned from history and applied to new production. It also uses real data for the stream instead of synthetic data.
- **Consequences:** Live alerts cannot be validated against labels. Their usefulness is argued through the lift measured on the train set.

### DEC-003 — Kafka runs locally in Docker, not in a managed service (2026-11-19, W0)
- **Context:** The project budget is €0. Managed Kafka trials are credit-based, time-limited and require a payment method.
- **Options:** Confluent Cloud trial / local Kafka in Docker (KRaft)
- **Decision:** Single-node Kafka in Docker using KRaft mode.
- **Why:** No cost and no billing risk after a trial ends. Running and configuring Kafka myself is also more instructive.
- **Consequences:** No managed features (Schema Registry UI, connectors). Single node, so replication and broker failure are discussed rather than demonstrated.

### DEC-004 — Streaming runs locally; Databricks receives data via Volume upload (2026-11-19, W0)
- **Context:** Databricks Free Edition is serverless-only, supports Structured Streaming only with `Trigger.AvailableNow()`, and restricts outbound internet access, so it cannot read from local Kafka.
- **Options:** Paid Databricks trial / run everything locally / hybrid: local streaming + Databricks for the lakehouse and serving
- **Decision:** Hybrid. Continuous streaming (Kafka → Structured Streaming) runs locally. Data is uploaded to a Unity Catalog Volume with the Databricks SDK and ingested with Auto Loader (`AvailableNow`). Gold, jobs and the dashboard run on Databricks.
- **Why:** Shows real continuous streaming and real Databricks features at €0. Upload + Auto Loader is a common production pattern.
- **Consequences:** Two runtimes. This is mitigated by one shared transformation library (pure DataFrame functions) used everywhere, which is a deliberate design point.

### DEC-005 — Control limits as an SCD Type 2 dimension (2026-11-19, W0)
- **Context:** Measurements are anonymised, so control limits must be derived statistically (mean ± 3σ). In real SPC, limits are re-baselined when the process shifts.
- **Options:** Static limits computed once / recompute limits every period and overwrite / versioned limits (SCD2)
- **Decision:** `dim_control_limit` as SCD Type 2 (`valid_from`, `valid_to`, `is_current`), maintained with Delta `MERGE`. A new version starts only when the re-baselining rule fires (rule defined in W3S2). Facts join to the version valid at the measurement timestamp.
- **Why:** Judging a historical measurement against today's limit produces false alarms. Point-in-time correctness requires history.
- **Consequences:** More complex joins (as-of join). The naive vs point-in-time alarm difference will be measured in W3S3.

### DEC-006 — Databricks Asset Bundles instead of Terraform (2026-11-19, W0)
- **Context:** Databricks jobs should be defined as code. Free Edition has no account console or account-level APIs.
- **Options:** Terraform Databricks provider / Asset Bundles / manual UI setup
- **Decision:** Databricks Asset Bundles.
- **Why:** Bundles are Databricks' native deployment tool for jobs and code, work at workspace level and fit Free Edition. Terraform is already demonstrated in the Zephyrwerk project.
- **Consequences:** No IaC for account-level resources, which are not available in Free Edition anyway.

### DEC-007 — PySpark runs natively on macOS, not in Docker (2026-11-19, W0)
- **Context:** Development machine is a MacBook M3 with 16 GB RAM. Docker on macOS runs in a VM that reserves memory.
- **Options:** Spark in Docker / native PySpark with Java 17
- **Decision:** Native PySpark with Java 17, managed with `uv`. Only Kafka runs in Docker (~1–2 GB).
- **Why:** Leaves 8–10 GB for the Spark driver, which the wide-to-long transformation needs.
- **Consequences:** The local setup is less portable. This is mitigated by pinned versions and clear setup steps in the README; CI runs on Linux with Java installed in the runner.

### DEC-008 — Pinned runtime: Spark 4.1.1, Delta 4.3.1, Python 3.12, Java 17 (2026-11-21, W1S1)
- **Context:** delta-spark hooks into Spark internals, so Spark and Delta versions must match exactly; the same gold code must later run on Databricks.
- **Options:** Latest PySpark (4.1.4) / Spark 4.0.x with Delta 4.0 / Spark 4.1.1 with Delta 4.3.1
- **Decision:** `pyspark==4.1.1`, `delta-spark==4.3.1`, Python 3.12, Temurin JDK 17; exact pins plus a committed `uv.lock`.
- **Why:** delta-spark 4.3.1 declares `pyspark>=4.0.1,<=4.1.1`, so 4.1.4 was rejected by the resolver. Spark 4.1, Python 3.12 and JDK 17 match Databricks Runtime 18 / serverless environment 5, which keeps local and Databricks behaviour close.
- **Consequences:** Not on the newest PySpark patch. Revisit when a Delta release supports a newer Spark, or when the Databricks serverless runtime moves on (W5).

### DEC-009 — Kafka container without a persistent volume (2026-11-22, W1S1)
- **Context:** The local Kafka broker stores topic data inside the container. A volume would keep it across `docker compose down`.
- **Options:** Named volume for the Kafka log dirs / no volume, data lives in the container
- **Decision:** No volume. Topics and data survive `stop`/`start` but are lost on `down`.
- **Why:** The stream is a replay of the test set (DEC-002); topics are recreated by script and the data can always be produced again, so persistence adds nothing. It also avoids volume permission issues with the `apache/kafka` image (non-root user).
- **Consequences:** `docker compose down` resets Kafka; streaming checkpoints must be reset at the same time or the consumer will point at offsets that no longer exist. Revisit if a long-running demo needs history.

### DEC-010 — Raw files are stored unzipped as plain CSV (2026-11-22, W1S2)
- **Context:** Kaggle delivers `.csv.zip` files. Spark has no codec for zip archives and would read them as garbage without an error.
- **Options:** Keep zip and unzip on the fly / re-compress as `.csv.gz` / unzip to plain CSV
- **Decision:** `ingest/download.py` unzips to plain CSV in `data/raw/` and deletes the zip.
- **Why:** Plain CSV is splittable, so Spark reads one file with many parallel tasks; gzip is not splittable (one task per file). Disk cost is acceptable: 9.36 GiB unzipped vs 658 MiB zipped, ~80 GB free.
- **Consequences:** ~8.7 GiB more disk use. Raw CSV is only read once into bronze (Delta/Parquet, compressed), after which the CSVs could be deleted if disk gets tight.

### DEC-011 — Explicit schema generated from the CSV header (2026-11-23, W1S2)
- **Context:** The raw files have 970 (numeric) and 1,157 (date) columns. Spark can infer types or receive an explicit schema.
- **Options:** `inferSchema=True` / `inferSchema` with `samplingRatio` / explicit `StructType` written by hand / explicit `StructType` generated from the header
- **Decision:** `ingest/schema.py` reads only the header line in plain Python and builds the schema: `Id` int (non-nullable), `Response` int, every `L<n>_S<n>_F<n>` / `L<n>_S<n>_D<n>` column double. Any other column name raises a `ValueError`.
- **Why:** inferSchema costs a full extra pass (train_numeric read + count: 5.64 s vs 1.77 s explicit) and its types are unstable: 19 columns came out as int on a 100k-row sample, 16 on the full file. Generating from the header keeps the schema in sync with column order without writing 2,000+ fields by hand.
- **Consequences:** All features are double even when values look like integers. A renamed or new column stops the pipeline until a human decides (fail-fast on schema drift). For streaming (W4) the schema is fixed, so header-vs-schema order must be checked (`enforceSchema=False`).

### DEC-012 — Feature branches with squash-merged PRs (2026-11-23, W1S2)
- **Context:** Until W1S1 all commits went straight to `main`. The repo is also a portfolio, and CI arrives in W5.
- **Options:** Commit to `main` / Gitflow with `develop` / one feature branch per session or feature, squash-merged via PR
- **Decision:** One branch per session or feature, a PR with a short summary and the measured numbers, squash merge, delete the branch. Then press *Sync now* (the Claude project syncs `main` only).
- **Why:** Small, reviewable units and a readable history that shows how I work. Gitflow is overhead for a single developer.
- **Consequences:** Code on a branch is not visible to the mentor via sync until merged — paste it for review. Branch protection with required CI checks follows in W5.

### DEC-013 — Parse feature names once from the header into a lookup table (2026-11-24, W1S3)
- **Context:** Line, station and feature are encoded in the column names (`L3_S50_F4243`). They are needed for every silver row and for the station/line dimensions.
- **Options:** A: parse the name per row in Spark after the unpivot / B: parse the ~2,100 header names once in plain Python and join the small lookup table.
- **Decision:** B. One regex with capture groups in `naming.py` is the single source of the naming rule; `parse_column` fails fast on unknown names.
- **Why:** ~2,100 names vs ~433M silver rows; string parsing per row would repeat the same work millions of times. One regex keeps schema validation and parsing consistent.
- **Consequences:** The lookup must be built from the same header as the data; a new column naming scheme fails loudly at parse time instead of producing null line/station values.

### DEC-014 — `station` is the natural key of `dim_station`; `line` is an attribute (2026-11-24, W1S3)
- **Context:** Station numbers could have been local to each line (S0 on every line) or global.
- **Options:** A: composite key (line, station) / B: station alone, with line as an attribute.
- **Decision:** B.
- **Why:** Profiling of all four headers shows station numbers S0–S51 are unique across lines (L0 = S0–S23, L1 = S24–S25, L2 = S26–S28, L3 = S29–S51); no number appears on two lines.
- **Consequences:** Simpler joins and keys. If a future data source reuses station numbers across lines, the key must become composite. Add a uniqueness check (station → exactly one line) in W2S4.

### DEC-015 — One timestamp per part × station, not per feature (2026-11-26, W1S4)
- **Context:** Silver needs a timestamp for every measurement (replay order, SPC time buckets, flow path). The header rule `D = F + 1` does not hold: 790 of 1,156 D columns have no F at D-1, and many stations have more D than F columns.
- **Options:** A: map each F to its D column per feature (null-pattern check, per-station offsets) / B: one timestamp per part × station = min of the station's D columns / C: B for most stations, A only for Line 1 (S24, S25).
- **Decision:** B — `ts = least(D columns of the station)` per part × station, for all stations.
- **Why:** In 50 of 52 stations all D values of a part are identical (train and test). In L1 S24 the spread is negligible (p99 0.14 units ≈ 0.01% of the 1718-unit span); S25 has a tail (p95 13.4, p99 19.1 ≈ 1.1% of span). For limit-version lookup and ordering, station entry time is precise enough, and B keeps one source of truth for time (`silver_station_visits`).
- **Consequences:** Per-feature timing inside L1 S25 is lost (documented as a caveat). Revisit if an L1 S25 finding depends on order within the station. Add a quality check that D values stay equal within a station.

### DEC-016 — Working model: own, direct, accept (2026-11-30, W1F)
- **Context:** Writing every function by hand made sessions overrun (W1S1 in 3 parts, W1S4 past 4 h) without adding interview value for helper code.
- **Options:** A: Hasan writes all code / B: AI writes everything, Hasan only decides / C: tiered ownership
- **Decision:** C. 🔴 Own (Spark execution model, silver core transform, SPC rule, SCD2 MERGE, Kafka keys/partitions, checkpoints/watermarks): understood deeply, predicted and explained. 🟡 Direct & review (profiling helpers, jobs, tests, plots): the mentor writes the spec, Claude Code writes the code, Hasan reviews, predicts, runs and explains. ⚪ Accept (boilerplate). The mentor gives specs, reviews and concepts, no code. 20-minute rule: stuck for 20 min → climb the hint ladder. Every new concept gets a depth tag.
- **Why:** Matches how data engineers work with AI tools; keeps learning time on what interviews test.
- **Consequences:** Risk of reviewing code he could not write; mitigated by predict-before-run and explain-back on every 🟡 task.

### DEC-017 — Time unit assumption: 1 unit ≈ 10 hours (2026-12-01, W1F)
- **Context:** Timestamps are anonymised (0.00 – 1716.54, resolution 0.01); replay speed and SPC buckets need a real-world length.
- **Options:** A: treat units as abstract / B: map a periodic production rhythm to the calendar
- **Decision:** B. The parts-per-start-time autocorrelation peaks at 16.80 units (harmonic at 33.60) and shows a narrow daily spike at ~2.40 (harmonic ~4.80); 16.80 / 2.40 = 7. Assume 16.80 units = 1 week → 1 unit ≈ 10 h, 0.01 ≈ 6 min; the data spans ≈ 102 weeks.
- **Why:** Two independent periods with a ratio of exactly 7 are consistent with a weekly and a daily cycle.
- **Consequences:** An assumption, not a fact — stated as "consistent with" everywhere. The public data is a sample, so gaps may be sampling rather than downtime. Revisit if later analysis contradicts it.

### DEC-018 — SPC baseline bucket: one production week (2026-12-01, W1F)
- **Context:** SPC limits are computed per feature and time bucket (W3S2); the bucket length must be chosen.
- **Options:** A: shift (0.8 units) / B: day (~2.4 units) / C: week (16.8 units)
- **Decision:** C (provisional).
- **Why:** Weekly is the strongest rhythm in the data; it matches shop-floor practice (machines restarted and verified with reference parts at the start of the week); it gives the most measurements per feature per bucket for a stable σ.
- **Consequences:** The bucket sets how often limits can be re-estimated, not alarm latency (every measurement is checked immediately). Verify the minimum n per feature per week in W3S2. Bucket boundaries must fall into the weekend gaps (phase from a histogram folded mod 16.8) — W3S1.

### DEC-019 — Bronze: one Delta table per source file, no `split` column (2026-12-02, W2S1)
- **Context:** Four raw CSVs (train/test × numeric/date). The roadmap suggested two tables with a `split` column; train_numeric has 970 columns, test_numeric 969 (no `Response`).
- **Options:** A: one table per file type with `split` column (+ partition by split, `replaceWhere`) / B: one table per file, overwrite per table
- **Decision:** B — `bronze/{train,test}_{numeric,date}`, each overwritten as a whole, not partitioned. No `split` column; `_source_file` carries the origin per row.
- **Why:** Train and test have different roles (DEC-002: history vs live replay), so they are rarely processed together; separate tables make leakage of test data into baselines structurally impossible and avoid the `Response` schema mismatch. `union` is a narrow transformation (no shuffle), so combining later costs code, not performance.
- **Consequences:** Four writes instead of two; any later combined processing needs `unionByName(allowMissingColumns=True)`. Silver layout for train vs test is decided separately (W2S2/S3).

### DEC-020 — Bronze CSV read mode: PERMISSIVE + `_corrupt_record` (2026-12-02, W2S1)
- **Context:** Bronze must keep the source content unchanged. With the default PERMISSIVE mode a malformed row is silently turned into nulls, which are indistinguishable from the dataset's normal "station not visited" nulls.
- **Options:** A: PERMISSIVE (default) / B: DROPMALFORMED / C: FAILFAST / D: PERMISSIVE + `columnNameOfCorruptRecord`
- **Decision:** D — explicit schema plus a trailing `_corrupt_record` string column; corrupt rows are counted after the Delta write and reported (warning if > 0).
- **Why:** Keeps the raw text of bad rows, so the reason for a null stays visible, without stopping the whole load. Counting after the write avoids CSV column pruning hiding corrupt rows. Result: 0 corrupt rows in all 4 files.
- **Consequences:** A corrupt column nobody looks at is as silent as A, so the job must keep reporting it. Revisit with a threshold (fail above N% corrupt) if the source ever becomes a recurring feed.

### DEC-021 — Silver measurements: int keys, integer time ticks, one table per split (2026-12-03, W2S2)
- **Context:** The long measurement table holds ~217M rows per split; the feature name, the time type and the train/test layout are fixed here and inherited by gold, SPC and streaming.
- **Options:** Feature as full name string / parsed ints / both · time as double / long ticks · one table with `split` / one table per split
- **Decision:** `(part_id int, line int, station int, feature int, value double, ts long)`; `ts = round(t × 100)` in ticks of 0.01; `train_measurements` and `test_measurements` as separate Delta tables.
- **Why:** The name is fully derivable from line/station/number (kept once in `dim_feature`), and ints are cheaper than strings in memory and shuffles. The raw resolution is 0.01, so ticks lose nothing and make comparisons and weekly buckets exact (`1.15 × 100` = 114.999… in floating point; `round` fixes it, `int` would not). Separate tables mirror bronze (DEC-019) and make it physically impossible for test data to leak into the SPC baseline.
- **Consequences:** Every consumer must divide by 100 for raw units. A query across splits needs a union. Bronze lineage columns are not carried into silver.

### DEC-022 — Timestamp join: left sort-merge join, unique-key guard before writing (2026-12-03, W2S2)
- **Context:** Each measurement needs its station entry time (DEC-015) from a part × station table built from the date file.
- **Options:** A: unpivot all 1,156 D columns, then groupBy min (extra shuffle) / B: per-station `least` while wide, unpivot 52 columns (no shuffle) · join: broadcast / sort-merge · guard: compare row counts after writing / check key uniqueness before writing
- **Decision:** B; left join on `(part_id, station)`, left to Spark → sort-merge; the job fails before writing if any `(part_id, station)` key appears twice on the timestamp side.
- **Why:** The timestamp side is ~14M rows ≈ 230 MB (L0 alone ~6.4M), far above the 10 MB broadcast threshold; forcing a broadcast would build a large hash table in driver memory. A left join on a unique right key can neither add nor drop rows, so one check on the small side replaces counting 217M rows twice and keeps bad output out of the table. L0 run: 6.5 s key check, 22.2 s join + write, shuffle 559 MiB, no spill.
- **Consequences:** Two shuffles per build; L3 (~73% of cells) may skew or spill in the full build — measure in W2S3. Measurements without a timestamp stay with `ts = null` and must be caught by the W2S4 key checks.

### DEC-023 — Silver layout: no partitioning, no clustering (2026-12-08, W2S3)
- **Context:** `train_measurements` (216.7M rows, 660 MiB, 50 files of ~13 MiB) needs a physical layout. Benchmarked on train with four query shapes: one large station (S30, 30.6% of rows), one median station (S6, 0.47%), one part's history, and failure rate per station (full scan).
- **Options:** A: as written by `batch_silver` (no layout) / B: `partitionBy("station")` / C: liquid clustering `(station, part_id)` + `OPTIMIZE` (default 1 GiB target) / D: as C with `spark.databricks.delta.optimize.maxFileSize` ≈ 64 MiB
- **Decision:** A. No partitioning and no clustering on silver.
- **Why:** Only B enabled station skipping: S6 reads 9 of 450 files instead of 50 of 50 (1.47 s → 0.44 s). The cost is 450 files with a median of 0.4 MiB (9 read tasks × 50 stations) and a layout locked to one column. C wrote a single 629 MiB file, so there was nothing to skip. D wrote 9 files, but every file covers stations [0, 51]: clustering sliced the table by `part_id` only. The large-station query took 14–17 s in every layout (dominated by sorting 66M rows), and the full-scan query 3.6–4.0 s in every layout. Silver is read by full-scan gold builds, where no layout helped; interactive queries will go to gold.
- **Consequences:** Station and part lookups on silver read all 50 files. Revisit layout on gold `fact_measurement` in W3 (test `CLUSTER BY (station)` alone). Liquid clustering upgrades the table protocol irreversibly, so it was tested on copies only. Timings are warm-cache and vary up to ~2× between runs (A/Q1b: 1.47 s vs 2.96 s); file-coverage counts from the Delta log are the reliable evidence.

### DEC-024 — Flow path order: first_ts, ties broken by station number (2026-12-16, W2S4)
- **Context:** A flow path is the ordered list of stations a part visits. One tick is ~6 minutes (DEC-017), so parts often enter several stations in the same tick.
- **Options:** A: no tie-breaker / B: tie-breaker by station number / C: store the path as an unordered set
- **Decision:** B, sorted inside the aggregated array.
- **Why:** 99.96% of train parts have at least one tie, so without a tie-breaker the result is not deterministic. In both splits 100% of the paths ascend by station number, so the choice never contradicts an observed order.
- **Consequences:** The real order inside a tie is unknown. In this data the path equals the sorted set of visited stations. A warning counts paths that do not ascend (possible rework).

### DEC-025 — Batch silver fails fast; quarantine is planned for streaming (2026-12-16, W2S4)
- **Context:** Bad rows must be visible and must never reach readers unnoticed.
- **Options:** A: fail fast / B: quarantine table / C: report only
- **Decision:** A for batch: key and input checks before the write, row rules as Delta CHECK constraints at commit time. Suspicious but possibly valid rows are only reported. B is planned for streaming (W4).
- **Why:** The source is fixed and has 0 known violations, so a batch quarantine table would stay empty. A CHECK aborts the commit, so the previous version stays live. A check after the write would be too late.
- **Consequences:** One bad row stops the batch build. Tightening a rule the old table violates blocks the rebuild: delete the table and rebuild. CHECK cannot enforce uniqueness, so keys need their own checks.

### DEC-026 — VACUUM: manual, default 7-day retention (2026-12-22, W2F)
- **Context:** Every overwrite leaves the old files on disk (train_numeric: 825 MB on disk vs 258 MiB in the table).
- **Options:** A: never / B: manual, default retention / C: after every build with a shorter retention
- **Decision:** B.
- **Why:** Old versions are only needed to roll back a bad build, and `make lake` rebuilds everything from the raw CSVs. A shorter retention can break running readers and saves little on a laptop.
- **Consequences:** Disk use grows until VACUUM is run. Versions whose files were removed cannot be time-travelled to. Business history (control limits) lives in SCD2 rows, not in table versions.

### DEC-027 — Gold model: star schema, grain per table (2026-12-23, W3S1)
- **Context:** Gold needs a fixed grain per table before anything is built; the grain decides which columns may live in which table.
- **Options:** A: star (`station` on the fact) / B: snowflake (`station` only through `dim_feature`) · keys: natural / surrogate everywhere
- **Decision:** A, with natural keys unless a table needs a surrogate.
  - `fact_measurement`: one row per part and feature that was measured; key `(part_id, feature)`; carries `station`, `ts` and `value`
  - `dim_station`: one row per station; key `station`; holds `line`
  - `dim_feature`: one row per feature; key `feature`
  - `dim_part`: one row per part; key `part_id`; holds `response`
  - `dim_time_bucket`: one row per production week (DEC-018); key `week_id`
  - `dim_flow_path`: one row per distinct flow path; key decided separately
  - `dim_control_limit` (W3S3): one row per feature × limit version; surrogate `limit_version_key`
- **Why:** Most quality questions filter or group by station, so the fact should reach it without a join. `line` is only needed through `dim_station` (52 rows, broadcast). `response` belongs to the part: on the fact, every part would count once per measurement and distort the failure rate.
- **Consequences:** `station` repeats on ~217M rows per split. If the product-mix check (before W3S2) finds variants, the grain of `dim_control_limit` must include the variant. `dim_station` and `dim_feature` are shared by train, test and the stream (conformed); `dim_part` is one table per split. The two shared dimensions read column names from bronze, because silver does not keep the headers.

### DEC-028 — Week boundary at tick 1060 of the folded week (2026-12-23, W3S1)
- **Context:** SPC buckets are production weeks of 1,680 ticks (DEC-018); the position of the boundary was open.
- **Options:** A: middle of the quietest 240-tick window (~955) / B: just before production restarts (~1060)
- **Decision:** B. `week_id = floor((ts + 620) / 1680)`, so week 0 is the partial week before the first boundary. The phase is estimated on train only.
- **Why:** Station visits almost stop between ~770 and ~1090. The few weekend visits belong to the week that ends, because machines are typically re-verified at the start of a week (own shop-floor experience, not confirmed for Bosch).
- **Consequences:** The first and last week are partial; the minimum n rule in W3S2 must handle them. The quiet zone lines up in both halves of the time range, which supports the 1,680-tick week (DEC-017).
