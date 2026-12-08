PY := uv run python -m linewerk.jobs

.PHONY: smoke
smoke: ## Write and read a tiny Delta table to verify Spark + Delta
	rm -rf data/lake/_smoke
	$(PY).smoke

.PHONY: bronze
bronze: ## Land the four raw CSVs as bronze Delta tables (ARGS="--only train_numeric")
	$(PY).batch_bronze $(ARGS)

# Profiling jobs (numbers for docs/profiling.md). Pass flags with ARGS="...".

.PHONY: profile-shape
profile-shape: ## Size / rows / columns of the four raw files
	$(PY).profile_shape $(ARGS)

.PHONY: profile-nulls
profile-nulls: ## Fill ratios per station / line from cached non-null counts (ARGS="--refresh")
	$(PY).non_null_profile $(ARGS)

.PHONY: profile-time
profile-time: ## F <-> D mapping and timestamp spread per station (ARGS="--sample")
	$(PY).profile_time $(ARGS)

.PHONY: profile-time-unit
profile-time-unit: ## Parts-per-bin histogram + autocorrelation, plots to docs/img/ (ARGS="--sample")
	$(PY).profile_time_unit $(ARGS)

.PHONY: profile-labels
profile-labels: ## W1S4 failure rates + numeric<->date Id completeness (ARGS="--sample 10000 --hold")
	$(PY).profile_labels $(ARGS)

# Benchmarks (numbers cited in docs/; both wait for Enter to keep the Spark UI open).

.PHONY: bench-schema
bench-schema: ## Explicit schema vs inferSchema read of train_numeric
	$(PY).schema_benchmark $(ARGS)

.PHONY: bench-nulls
bench-nulls: ## Null counting: one job per column vs single pass (ARGS="--no-wait")
	$(PY).null_count_benchmark $(ARGS)

.PHONY: bench-layouts
bench-layouts: ## Silver layout A/B/C/D: Q1-Q3 timings -> docs/benchmark.md (ARGS="--hold-ui")
	$(PY).benchmark_layouts $(ARGS)
