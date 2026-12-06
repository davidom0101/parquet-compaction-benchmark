import csv
import random
import sys
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from multiprocessing import get_context
from multiprocessing.connection import Connection
from pathlib import Path
from time import perf_counter

ROWS_PER_FILE = 10_000
BATCH_FILE_COUNTS = {"small": 25, "large": 1_000}
TRIAL_COUNT = 3

# A fixed seed and start time make the input rows reproducible.
RANDOM_SEED = 42
FIRST_EVENT_TIME = datetime(2025, 1, 1, tzinfo=UTC)


def generate_input_files(
    input_directory: Path, file_count: int = 3, rows_per_file: int = 100
) -> list[Path]:
    import pandas as pd

    input_directory.mkdir(parents=True, exist_ok=True)
    random_generator = random.Random(RANDOM_SEED)
    input_files = []

    for file_index in range(file_count):
        # Give each file its own range of event IDs.
        first_event_id = file_index * rows_per_file + 1
        rows = []
        for event_id in range(first_event_id, first_event_id + rows_per_file):
            rows.append(
                {
                    "event_id": event_id,
                    # Keep every event within the same day as the batch grows.
                    "event_time": FIRST_EVENT_TIME
                    + timedelta(seconds=(event_id - 1) % 86_400),
                    "page_path": random_generator.choice(("/", "/catalog", "/help")),
                    "event_type": random_generator.choice(("page_view", "click")),
                    "session_id": random_generator.randint(1, 50),
                }
            )

        input_file = input_directory / f"events-{file_index + 1:03d}.parquet"
        pd.DataFrame(rows).to_parquet(
            input_file, engine="pyarrow", compression="snappy", index=False
        )
        input_files.append(input_file)

    return input_files


def compact_with_pandas(input_files: list[Path], output_file: Path) -> float:
    # Local imports keep the two workers' engine dependencies separate.
    import pandas as pd

    # Initialize Parquet support before timing, as DuckDB initializes its connection.
    import pyarrow.parquet  # type: ignore[import-untyped]  # noqa: F401

    # This baseline holds the source DataFrames and the combined result in memory.
    started_at = perf_counter()
    dataframes = [pd.read_parquet(path, engine="pyarrow") for path in input_files]
    compacted = pd.concat(dataframes, ignore_index=True)
    compacted.to_parquet(
        output_file, engine="pyarrow", compression="snappy", index=False
    )
    return perf_counter() - started_at


def compact_with_duckdb(input_files: list[Path], output_file: Path) -> float:
    import duckdb

    # DuckDB can stream rows from the Parquet scan directly to the output writer.
    with duckdb.connect() as connection:
        started_at = perf_counter()
        connection.execute(
            """
            COPY (SELECT * FROM read_parquet($input_files))
            TO $output_file (FORMAT PARQUET, COMPRESSION SNAPPY)
            """,
            {
                "input_files": [str(path) for path in input_files],
                "output_file": str(output_file),
            },
        )
        return perf_counter() - started_at


def measure_compaction(
    compact: Callable[[list[Path], Path], float],
    input_files: list[Path],
    output_file: Path,
    result_sender: Connection,
) -> None:
    # Prepare the counter before compaction so its imports are part of the baseline.
    if sys.platform == "win32":
        import psutil
    else:
        import resource

    with result_sender:
        elapsed_seconds = compact(input_files, output_file)

        # OS high-water marks include native allocations, even after they are freed.
        if sys.platform == "win32":
            peak_memory_bytes = psutil.Process().memory_info().peak_wset
        else:
            peak_memory = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            peak_memory_bytes = int(peak_memory)
            # macOS reports bytes, while Linux reports KiB.
            if sys.platform != "darwin":
                peak_memory_bytes *= 1024

        result_sender.send((elapsed_seconds, peak_memory_bytes))


def run_compaction_worker(
    compact: Callable[[list[Path], Path], float],
    input_files: list[Path],
    output_file: Path,
) -> tuple[float, int]:
    """Return compaction seconds and the fresh worker's lifetime peak RSS in bytes."""
    # Spawn starts a fresh Python interpreter on every platform.
    context = get_context("spawn")
    result_receiver, result_sender = context.Pipe(duplex=False)
    with result_receiver, result_sender:
        worker = context.Process(
            target=measure_compaction,
            args=(compact, input_files, output_file, result_sender),
        )
        worker.start()
        result_sender.close()
        worker.join()
        exit_code = worker.exitcode
        worker.close()

        if exit_code != 0:
            raise RuntimeError(
                f"Compaction worker for {output_file.name} failed with exit code {exit_code}"
            )

        elapsed_seconds, peak_memory_bytes = result_receiver.recv()
        return elapsed_seconds, peak_memory_bytes


def validate_outputs(input_files: list[Path], output_files: list[Path]) -> int:
    import pandas as pd

    source_rows = pd.concat(
        [pd.read_parquet(path, engine="pyarrow") for path in input_files],
        ignore_index=True,
    ).sort_values("event_id", ignore_index=True)

    for output_file in output_files:
        try:
            output_rows = pd.read_parquet(output_file, engine="pyarrow").sort_values(
                "event_id", ignore_index=True
            )
            # The writers can represent the same values with different dtypes.
            pd.testing.assert_frame_equal(
                source_rows, output_rows, check_dtype=False, check_exact=True
            )
        except (AssertionError, KeyError) as error:
            raise ValueError(
                f"{output_file.name} does not match the source rows"
            ) from error

    return len(source_rows)


def summarize_results(results_file: Path) -> Path:
    """Write the median runtime and peak memory for each batch and engine."""
    import pandas as pd

    trials = pd.read_csv(results_file)
    summary = trials.groupby(["batch_size", "engine"], sort=False, as_index=False).agg(
        median_elapsed_seconds=("elapsed_seconds", "median"),
        median_peak_memory_bytes=("peak_memory_bytes", "median"),
    )
    summary_file = results_file.with_name("summary.csv")
    summary.to_csv(summary_file, index=False)
    return summary_file


def main() -> None:
    data_directory = Path(__file__).resolve().parent / "benchmark_data"
    data_directory.mkdir(parents=True, exist_ok=True)

    engines = (
        ("pandas", compact_with_pandas),
        ("duckdb", compact_with_duckdb),
    )
    results_file = data_directory / "results.csv"
    # Each run replaces the previous results and records only validated trials.
    results_file.with_name("summary.csv").unlink(missing_ok=True)
    with results_file.open("w", newline="", encoding="utf-8") as results:
        writer = csv.DictWriter(
            results,
            fieldnames=[
                "engine",
                "batch_size",
                "trial",
                "elapsed_seconds",
                "peak_memory_bytes",
                "input_file_count",
                "input_row_count",
                "input_bytes",
                "output_bytes",
            ],
        )
        writer.writeheader()
        for batch_size, file_count in BATCH_FILE_COUNTS.items():
            batch_directory = data_directory / batch_size
            input_files = generate_input_files(
                batch_directory / "inputs", file_count, ROWS_PER_FILE
            )
            input_bytes = sum(path.stat().st_size for path in input_files)
            for engine, compact in engines:
                for trial in range(1, TRIAL_COUNT + 1):
                    # Keep each trial's output available for checking against its CSV row.
                    output_file = batch_directory / f"{engine}-trial-{trial}.parquet"
                    elapsed_seconds, peak_memory_bytes = run_compaction_worker(
                        compact, input_files, output_file
                    )
                    row_count = validate_outputs(input_files, [output_file])
                    writer.writerow(
                        {
                            "engine": engine,
                            "batch_size": batch_size,
                            "trial": trial,
                            "elapsed_seconds": elapsed_seconds,
                            "peak_memory_bytes": peak_memory_bytes,
                            "input_file_count": len(input_files),
                            "input_row_count": row_count,
                            "input_bytes": input_bytes,
                            "output_bytes": output_file.stat().st_size,
                        }
                    )
                    print(
                        f"Compacted {len(input_files)} files into {output_file} ({row_count} rows)."
                    )
                    print(
                        f"Elapsed time {elapsed_seconds:.3f} seconds, "
                        f"peak process memory {peak_memory_bytes / (1024 * 1024):.1f} MiB."
                    )

    print("All outputs match the source rows.")
    print(f"Results written to {results_file}.")
    summary_file = summarize_results(results_file)
    print(f"Medians written to {summary_file}.")


if __name__ == "__main__":
    main()
