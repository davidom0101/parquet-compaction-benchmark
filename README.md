# Parquet compaction benchmark

This project is inspired by work I did replacing a Pandas-based Parquet compaction step with DuckDB. I built a separate workload using entirely synthetic website events to explore how peak memory and runtime change as a daily batch grows.

A fictional website writes many small Parquet files throughout the day. The benchmark compacts those files into one larger file using two Python implementations and checks that every input row survives.

## Recorded results

These are medians from three trials per engine and batch, recorded on 6 December 2026. All 12 outputs passed validation.

| Batch | Engine | Median runtime | Median peak process RAM |
|---|---|---:|---:|
| 250,000 rows | Pandas | 0.284 s | 159.8 MiB |
| 250,000 rows | DuckDB | 0.071 s | 82.9 MiB |
| 10 million rows | Pandas | 7.934 s | 946.7 MiB |
| 10 million rows | DuckDB | 2.002 s | 301.1 MiB |

DuckDB was approximately 4 times faster at both batch sizes. Its median peak process memory was 48% lower for the small batch and 68% lower for the large batch. Both engines used more memory as the batch grew.

The large Pandas trials ranged from 7.2 to 14.1 seconds. The DuckDB trials ranged from 1.93 to 2.04 seconds. These results describe this workload on one laptop, with three trials per combination.

The full precision measurements are in [the trial CSV](results/results.csv), with [the median summary](results/summary.csv) and [the recorded environment](results/environment.json). The environment file identifies the benchmark commit and the measurement method.

## Dataset

Each input file contains 10,000 rows. File count changes between batches while the schema and rows per file stay fixed.

| Batch | Input files | Rows | Compressed input size |
|---|---:|---:|---:|
| Small | 25 | 250,000 | 3.59 MiB |
| Large | 1,000 | 10,000,000 | 143.73 MiB |

The schema has five columns, `event_id`, `event_time`, `page_path`, `event_type`, and `session_id`. Event IDs are unique within each batch. Timestamps stay within one UTC day. A fixed seed and start time make the rows reproducible.

The generator uses a small set of page paths and event types. This keeps the example understandable and makes the data highly compressible. The batch sizes keep the full comparison runnable on the benchmark laptop.

## Implementations

- **Pandas** reads each file into a DataFrame, keeps those DataFrames in a list, concatenates them, and writes the combined result. The source DataFrames and the combined result coexist in memory.
- **DuckDB** executes `COPY (SELECT * FROM read_parquet(...)) TO ...`. This scan and write can process rows in batches directly through the database engine.

Both implementations read the same explicit file list and write one Snappy-compressed Parquet file per trial. Each engine uses its default thread settings and Parquet writer layout. The output byte counts are included in the trial CSV.

## Measurement method

1. Generate each batch once and reuse its inputs for all six trials.
2. Run three Pandas trials followed by three DuckDB trials for that batch.
3. Start a fresh Python process for each trial. Engine imports are local to the compaction functions so each worker loads the libraries it needs.
4. Time the input reads, concatenation or query execution, and output write. Pandas and its Parquet module are imported before timing. The DuckDB connection is opened before timing.
5. Collect the worker's lifetime peak resident memory, including Python, imports, and native allocations. The recorded Windows run uses the operating system's peak working set counter.
6. After the worker exits, compare its output with the source by `event_id`. Check row counts, IDs, columns, and values while allowing row order to differ.
7. Record each validated trial and calculate the median runtime and median peak memory independently for each engine and batch.

Generation, validation, and summary calculation run in the parent process outside the measured workers. The code is in [benchmark.py](benchmark.py), with focused checks in [tests/test_benchmark.py](tests/test_benchmark.py).

## Run the benchmark

You need Git and uv installed. The project selects Python 3.13 through `.python-version`, and uv can download it when needed. Allow disk space for 1,025 input files and 12 compacted outputs. Generation and full-data validation can make the complete run take several minutes.

```sh
git clone https://github.com/davidom0101/parquet-compaction-benchmark.git
cd parquet-compaction-benchmark
uv sync --locked
uv run python benchmark.py
```

The command generates both batches, runs 12 trials, validates each output, and writes these files.

| Location | Contents |
|---|---|
| `benchmark_data/results.csv` | One record per validated trial, with seconds, peak memory in bytes, counts, and input and output bytes |
| `benchmark_data/summary.csv` | Median seconds and median peak memory in bytes for each batch and engine |
| `benchmark_data/small/inputs/` | The 25 small-batch input files |
| `benchmark_data/large/inputs/` | The 1,000 large-batch input files |
| `benchmark_data/<batch>/<engine>-trial-<number>.parquet` | Each trial's compacted output |

Each rerun regenerates the same input rows and replaces its trial outputs and CSV files. A failed trial stops the command. The results CSV then contains the trials that passed validation, and a summary is written once all trials succeed.

The `results/` directory holds the recorded run used in this case study. New runs write to `benchmark_data/`, which Git ignores. The generator and trial settings are constants at the top of `benchmark.py`.

To recalculate the medians from the saved trial CSV, run this command from the repository root.

```sh
uv run python -c "from pathlib import Path; from benchmark import summarize_results; summarize_results(Path('results/results.csv'))"
```

To run the tests, use the test dependency group. The tests use temporary directories and small batches.

```sh
uv sync --locked --group test
uv run --group test python -m pytest
```

The benchmark and test commands were verified on 6 December 2026 from a fresh local clone on Windows 11 with Python 3.13.5. The benchmark produced 12 validated trial records and four median summaries, and all 12 tests passed.

## Benchmark environment

| Item | Recorded value |
|---|---|
| CPU | Intel Core i5-8250U at 1.60 GHz, 4 physical cores and 8 logical CPUs |
| Physical RAM | 23.9 GiB |
| OS | Windows 11, build 26200, AMD64 |
| Python | 3.13.2 |
| Pandas | 3.1.1 |
| DuckDB | 2.0.0 |
| PyArrow | 26.0.1 |
| NumPy | 2.4.6 |
| psutil | 7.2.2 |
| uv | 0.11.15 |

## Limitations

- Filesystem caches stay enabled, and trial order is fixed. Cached files and background activity can influence runtime.
- Thread counts and Parquet writer layouts use engine defaults. The results compare these two implementations with their recorded settings.
- Both datasets fit in the benchmark machine's RAM. The experiment measures local compaction with a consistent schema and compressible synthetic values.
- Validation loads and sorts the complete source and output in the parent process. The whole command can therefore use more RAM than the reported worker peak.
- The recorded run was verified on Windows. The code also includes peak memory collection for Linux and macOS.

## Future development

Possible follow-ups are a fixed memory budget experiment, a batch-based PyArrow implementation, and query benchmarks over the original and compacted files.
