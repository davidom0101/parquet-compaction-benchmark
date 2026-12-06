# Parquet compaction benchmark

This project is inspired by a Parquet compaction job I inherited.

Data pipelines can produce thousands of small Parquet files. Opening each file and reading its metadata adds overhead that can slow processing as the file count grows. This is the **small file problem**. Compaction combines those files into fewer, larger files while preserving their rows, reducing the number of files that downstream jobs need to open.

Using synthetic website events, this benchmark compares the runtime and peak RAM needed to compact the same files with Pandas and DuckDB, using their default settings.

On my laptop, DuckDB compacted 1,000 Parquet files containing 10 million rows about four times as fast as the Pandas read-and-concatenate implementation, while using 68% less peak RAM. DuckDB's output was 39% larger with the default writer settings.

## Why I built this

- The job ran on a shared server, so compaction needed to leave RAM available for other workloads.
- The Pandas implementation kept all input DataFrames in RAM while creating the combined result. Memory usage grew with the batch size.
- I switched to DuckDB so the job could read and write rows in batches, reusing memory and reducing peak RAM usage.
- I set DuckDB's memory budget to a proportion of the server's RAM to leave capacity for other workloads.

DuckDB lets this compaction job read and write through one SQL statement without building a combined DataFrame in Python. This made it a useful alternative for the original shared server job, where leaving RAM available for other workloads mattered.

This benchmark uses DuckDB's default settings; it does not apply the original job's memory budget.

## Recorded results

Each result is the median, or middle value, of three runs per tool and batch, recorded on 6 December 2026. All 12 output files matched the original rows.

![Bar charts comparing median runtime, peak RAM, and output file size for Pandas and DuckDB on the 10-million-row batch.](results/comparison.png)

The chart shows the 10-million-row batch, using medians from the [recorded trials](results/results.csv). Each panel has its own scale; lower values are better. The table includes both batch sizes.

| Batch | Tool | Median runtime | Median peak RAM |
|---|---|---:|---:|
| 250,000 rows | Pandas | 0.284 s | 159.8 MiB |
| 250,000 rows | DuckDB | 0.071 s | 82.9 MiB |
| 10 million rows | Pandas | 7.934 s | 946.7 MiB |
| 10 million rows | DuckDB | 2.002 s | 301.1 MiB |

## Interpreting the results

- At 10 million rows, DuckDB used about **68% less peak RAM than Pandas**. That gives a compaction job more headroom on a server shared with other workloads.
- It also completed the large batch in about **75% less time**. For this workload, reducing memory use came with a shorter runtime.
- On the small batch, DuckDB also used about **75% less time**. Both tools finished in under a second, so the practical speed benefit is modest for an occasional small job.
- There was a storage tradeoff. DuckDB's large output was about **39% larger than Pandas'**, using the default writer settings. Both use Snappy compression, but differences in [row-group sizes](https://duckdb.org/docs/2.0/data/parquet/tips#selecting-a-row_group_size) and [column encodings](https://arrow.apache.org/docs/python/generated/pyarrow.parquet.write_table.html) could contribute to the size difference. The cause has not been verified. Tuning these settings may reduce the size difference, but this has not been tested.
- These results support replacing the original Pandas read and concatenate approach with DuckDB for this compaction job. A Pandas implementation that processes smaller batches would need its own comparison.

## Dataset

Each input file has 10,000 rows and the same five columns.

| Batch | Input files | Rows | Compressed input size |
|---|---:|---:|---:|
| Small | 25 | 250,000 | 3.59 MiB |
| Large | 1,000 | 10,000,000 | 143.73 MiB |

The columns are `event_id`, `event_time`, `page_path`, `event_type`, and `session_id`. The generator creates the same input rows every time, with unique event IDs and timestamps within one UTC day.

## How it works

- **Pandas** loads the files into DataFrames, combines them, and writes the result. The inputs and combined result are held in RAM.
- **DuckDB** reads and writes through SQL using `COPY (SELECT * FROM read_parquet(...)) TO ...`. It can pass batches from the Parquet reader to the writer without constructing one combined DataFrame.
- Each batch runs three times with Pandas, then three times with DuckDB. Each run uses a separate Python process and the same inputs.
- Both write Snappy compressed Parquet files using their default settings.
- Each run measures compaction time and peak RAM, then checks that the output matches the original rows.

## Run the benchmark

```sh
git clone https://github.com/davidom0101/parquet-compaction-benchmark.git
cd parquet-compaction-benchmark
uv sync --locked
uv run python benchmark.py

# Run tests
uv sync --locked --group test
uv run --group test python -m pytest
```

## Benchmark environment

- Windows 11, Intel Core i5-8250U, 4 cores, 8 logical CPUs, and 23.9 GiB RAM.
- Recorded results used Python 3.13.2, Pandas 3.1.1, DuckDB 2.0.0, and PyArrow 26.0.1.
- A fresh copy of the repository was also checked with Python 3.13.5. All 12 outputs matched and all 12 tests passed.

## Limitations

- Results come from one laptop. The operating system can keep files in memory between runs, and Pandas always runs first. This can affect timing.
- Repeated values make the generated data easy to compress. Both batches fit in the laptop's RAM.
- Memory measurements cover compaction. Checking the output afterward uses additional RAM.
