import csv
import subprocess
import sys
from collections.abc import Callable
from os import getpid
from pathlib import Path
from statistics import median
from time import perf_counter

import pandas as pd
import pytest

import benchmark
from benchmark import (
    compact_with_duckdb,
    compact_with_pandas,
    generate_input_files,
    run_compaction_worker,
    validate_outputs,
)


def test_generated_batch_is_reproducible_and_stays_within_one_day(
    tmp_path: Path,
) -> None:
    input_directory = tmp_path / "inputs"
    input_files = generate_input_files(
        input_directory, file_count=2, rows_per_file=50_000
    )
    batches = [pd.read_parquet(path) for path in input_files]
    assert [len(batch) for batch in batches] == [50_000, 50_000]
    rows = pd.concat(batches, ignore_index=True)
    assert rows["event_id"].tolist() == list(range(1, 100_001))
    assert (rows["event_time"].dt.date == benchmark.FIRST_EVENT_TIME.date()).all()

    regenerated_files = generate_input_files(
        input_directory, file_count=2, rows_per_file=50_000
    )
    for batch, path in zip(batches, regenerated_files, strict=True):
        pd.testing.assert_frame_equal(batch, pd.read_parquet(path))


def test_benchmark_writes_csv_for_each_validated_trial(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(benchmark, "__file__", str(tmp_path / "benchmark.py"))
    monkeypatch.setattr(benchmark, "BATCH_FILE_COUNTS", {"small": 2, "large": 4})
    monkeypatch.setattr(benchmark, "ROWS_PER_FILE", 100)

    # A second run must replace the first run's records.
    for _ in range(2):
        benchmark.main()
        data_directory = tmp_path / "benchmark_data"
        with (data_directory / "results.csv").open(
            newline="", encoding="utf-8"
        ) as file:
            rows = list(csv.DictReader(file))

        assert [(row["batch_size"], row["engine"]) for row in rows] == [
            ("small", "pandas"),
            ("small", "pandas"),
            ("small", "pandas"),
            ("small", "duckdb"),
            ("small", "duckdb"),
            ("small", "duckdb"),
            ("large", "pandas"),
            ("large", "pandas"),
            ("large", "pandas"),
            ("large", "duckdb"),
            ("large", "duckdb"),
            ("large", "duckdb"),
        ]
        assert [int(row["trial"]) for row in rows] == [1, 2, 3] * 4
        for row in rows:
            batch_directory = data_directory / row["batch_size"]
            input_files = sorted((batch_directory / "inputs").glob("*.parquet"))
            output_file = (
                batch_directory / f"{row['engine']}-trial-{row['trial']}.parquet"
            )
            file_count = benchmark.BATCH_FILE_COUNTS[row["batch_size"]]
            assert float(row["elapsed_seconds"]) > 0
            assert int(row["peak_memory_bytes"]) > 0
            assert int(row["input_file_count"]) == len(input_files) == file_count
            assert (
                int(row["input_row_count"])
                == validate_outputs(input_files, [output_file])
                == file_count * 100
            )
            assert int(row["input_bytes"]) == sum(
                path.stat().st_size for path in input_files
            )
            assert int(row["output_bytes"]) == output_file.stat().st_size

        with (data_directory / "summary.csv").open(
            newline="", encoding="utf-8"
        ) as file:
            summaries = list(csv.DictReader(file))
        assert len(summaries) == 4
        for summary in summaries:
            trials = [
                row
                for row in rows
                if row["batch_size"] == summary["batch_size"]
                and row["engine"] == summary["engine"]
            ]
            assert float(summary["median_elapsed_seconds"]) == pytest.approx(
                median(float(row["elapsed_seconds"]) for row in trials)
            )
            assert float(summary["median_peak_memory_bytes"]) == median(
                int(row["peak_memory_bytes"]) for row in trials
            )


def test_benchmark_does_not_record_an_invalid_output(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def reject_output(input_files: list[Path], output_files: list[Path]) -> int:
        raise ValueError("Output does not match the source rows")

    monkeypatch.setattr(benchmark, "__file__", str(tmp_path / "benchmark.py"))
    monkeypatch.setattr(benchmark, "BATCH_FILE_COUNTS", {"small": 3})
    monkeypatch.setattr(benchmark, "ROWS_PER_FILE", 100)
    monkeypatch.setattr(benchmark, "validate_outputs", reject_output)
    data_directory = tmp_path / "benchmark_data"
    data_directory.mkdir()
    summary_file = data_directory / "summary.csv"
    summary_file.write_text("previous results", encoding="utf-8")

    with pytest.raises(ValueError, match="Output does not match"):
        benchmark.main()

    assert not summary_file.exists()
    with (tmp_path / "benchmark_data" / "results.csv").open(
        newline="", encoding="utf-8"
    ) as file:
        assert list(csv.DictReader(file)) == []


def write_worker_pid(_input_files: list[Path], output_file: Path) -> float:
    started_at = perf_counter()
    output_file.write_text(str(getpid()), encoding="utf-8")
    return perf_counter() - started_at


def test_compaction_worker_runs_in_a_separate_process(tmp_path: Path) -> None:
    output_file = tmp_path / "pid.txt"

    run_compaction_worker(write_worker_pid, [], output_file)

    assert int(output_file.read_text(encoding="utf-8")) != getpid()


def test_compaction_worker_reports_failure(tmp_path: Path) -> None:
    output_file = tmp_path / "pandas.parquet"

    with pytest.raises(RuntimeError, match=r"pandas\.parquet failed with exit code 1"):
        run_compaction_worker(
            compact_with_pandas, [tmp_path / "missing.parquet"], output_file
        )

    assert not output_file.exists()


def test_pandas_initializes_parquet_before_timing(tmp_path: Path) -> None:
    input_files = generate_input_files(tmp_path / "inputs")
    script = """
import sys
from pathlib import Path
import benchmark

original_clock = benchmark.perf_counter

def check_initialization():
    assert "pyarrow.parquet" in sys.modules, "Parquet backend loaded inside timer"
    return original_clock()

benchmark.perf_counter = check_initialization
benchmark.compact_with_pandas([Path(sys.argv[1])], Path(sys.argv[2]))
"""
    # A fresh interpreter exposes imports hidden by earlier tests.
    subprocess.run(
        [
            sys.executable,
            "-c",
            script,
            str(input_files[0]),
            str(tmp_path / "pandas.parquet"),
        ],
        cwd=Path(benchmark.__file__).parent,
        check=True,
    )


@pytest.mark.parametrize("compact", [compact_with_pandas, compact_with_duckdb])
def test_compaction_worker_returns_measurements(
    tmp_path: Path, compact: Callable[[list[Path], Path], float]
) -> None:
    input_files = generate_input_files(tmp_path / "inputs")
    output_file = tmp_path / "output.parquet"

    elapsed_seconds, peak_memory_bytes = run_compaction_worker(
        compact, input_files, output_file
    )

    assert elapsed_seconds > 0
    assert peak_memory_bytes > 0
    assert validate_outputs(input_files, [output_file]) == 300


def test_validation_accepts_reordered_rows(tmp_path: Path) -> None:
    source_file = tmp_path / "source.parquet"
    output_file = tmp_path / "output.parquet"
    rows = pd.DataFrame({"event_id": [1, 2], "page_path": ["/", "/help"]})
    rows.to_parquet(source_file, index=False)
    rows.iloc[::-1].to_parquet(output_file, index=False)

    validate_outputs([source_file], [output_file])


@pytest.mark.parametrize(
    ("event_ids", "page_paths"),
    [
        ([1], ["/"]),
        ([1, 2], ["/", "/changed"]),
        ([1, 1], ["/", "/help"]),
    ],
    ids=["missing-row", "changed-value", "duplicate-id"],
)
def test_validation_rejects_different_rows(
    tmp_path: Path, event_ids: list[int], page_paths: list[str]
) -> None:
    source_file = tmp_path / "source.parquet"
    output_file = tmp_path / "output.parquet"
    pd.DataFrame({"event_id": [1, 2], "page_path": ["/", "/help"]}).to_parquet(
        source_file, index=False
    )
    pd.DataFrame({"event_id": event_ids, "page_path": page_paths}).to_parquet(
        output_file, index=False
    )

    with pytest.raises(ValueError, match=r"output\.parquet does not match"):
        validate_outputs([source_file], [output_file])
