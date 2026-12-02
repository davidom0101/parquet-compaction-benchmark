from collections.abc import Callable
from os import getpid
from pathlib import Path
from time import perf_counter

import pandas as pd
import pytest

from benchmark import (
    compact_with_duckdb,
    compact_with_pandas,
    generate_input_files,
    run_compaction_worker,
    validate_outputs,
)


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
