"""Output layout, formats and schema stability.

These tests are about the contract with the future AWS pipeline: the directory
tree a Glue crawler will walk, the types Athena will see, and the fact that CSV
and Parquet describe the same data.
"""

from __future__ import annotations

import re
from dataclasses import replace

import pandas as pd
import pyarrow.parquet as pq
import pytest

from generator.main import DATASETS, run
from generator.output import writers
from tests.conftest import make_config, read_dataset

PARTITION_PATTERN = re.compile(r"^(year|month)=(\d{4}|\d{2}|__HIVE_DEFAULT_PARTITION__)$")


def test_every_dataset_directory_exists(generated):
    _, config = generated
    for name in DATASETS:
        assert (config.output.directory / name).is_dir(), f"{name} missing"


def test_dimensions_are_single_flat_files(generated):
    _, config = generated
    for name in ("customers", "merchants", "devices"):
        files = sorted((config.output.directory / name).glob("*.parquet"))
        assert len(files) == 1
        assert files[0].name == f"{name}.parquet"


def test_facts_use_hive_partitioning(generated):
    """The layout must be what a Glue crawler expects: year=/month=/part-*."""
    _, config = generated
    for name in ("transactions", "login_events"):
        root = config.output.directory / name
        years = sorted(root.iterdir())
        assert years, f"{name} has no partitions"
        for year in years:
            assert PARTITION_PATTERN.match(year.name), year.name
            for month in sorted(year.iterdir()):
                assert PARTITION_PATTERN.match(month.name), month.name
                parts = list(month.glob("part-*.parquet"))
                assert parts, f"{month} has no data file"


def test_partition_path_matches_row_timestamps(generated):
    """A row must live in the partition its own timestamp implies."""
    _, config = generated
    root = config.output.directory / "transactions"
    for path in root.rglob("part-*.parquet"):
        year = path.parent.parent.name.split("=")[1]
        month = path.parent.name.split("=")[1]
        frame = pd.read_parquet(path)
        stamps = pd.to_datetime(
            frame["transaction_timestamp"], errors="coerce", format="mixed"
        )
        if year == "__HIVE_DEFAULT_PARTITION__":
            # The default partition is exactly where unparseable rows belong.
            assert stamps.isna().all()
            continue
        assert (stamps.dt.strftime("%Y") == year).all()
        assert (stamps.dt.strftime("%m") == month).all()


def test_partition_columns_are_not_duplicated_into_the_data(generated):
    """year and month live in the path only; Glue re-attaches them."""
    _, config = generated
    frame = read_dataset(config.output.directory, "transactions")
    assert "year" not in frame.columns
    assert "month" not in frame.columns


def test_parquet_schema_is_stable_and_explicit(generated):
    """Every part file must share one schema, or the table will not merge."""
    _, config = generated
    for name in ("transactions", "login_events"):
        expected = writers.SCHEMAS[name]
        for path in (config.output.directory / name).rglob("*.parquet"):
            actual = pq.read_schema(path)
            assert actual.names == expected.names, path
            for field in expected:
                assert actual.field(field.name).type == field.type, (
                    f"{path}: {field.name} is {actual.field(field.name).type}, "
                    f"expected {field.type}"
                )


def test_dates_are_date32_and_timestamps_are_typed(generated):
    """Athena benefits from real DATE and TIMESTAMP columns, not strings."""
    _, config = generated
    customers = pq.read_schema(config.output.directory / "customers" / "customers.parquet")
    assert str(customers.field("signup_date").type) == "date32[day]"

    devices = pq.read_schema(config.output.directory / "devices" / "devices.parquet")
    # The Arrow schema declares timestamp[s], but the Parquet TIMESTAMP logical
    # type only offers MILLIS/MICROS/NANOS, so second precision is necessarily
    # stored as milliseconds. Still a real TIMESTAMP for Athena, which is what
    # matters here.
    assert str(devices.field("first_seen").type).startswith("timestamp[")
    assert str(devices.field("trusted").type) == "bool"


def test_fact_timestamps_are_strings_by_design(generated):
    """Malformed values cannot live in a typed timestamp column.

    The injector deliberately emits values like "2026-13-45". A typed column
    physically cannot hold them, so the raw layer keeps the column as text and
    parsing plus quarantining becomes the pipeline's job -- which is the point.
    """
    _, config = generated
    schema = writers.SCHEMAS["transactions"]
    assert str(schema.field("transaction_timestamp").type) == "string"


def test_csv_and_parquet_agree(generated):
    """Both formats must describe the same rows."""
    _, config = generated
    for name in DATASETS:
        parquet = read_dataset(config.output.directory, name, "parquet")
        csv = read_dataset(config.output.directory, name, "csv")
        if not len(parquet):
            continue
        assert len(parquet) == len(csv), f"{name}: {len(parquet)} vs {len(csv)}"
        assert list(parquet.columns) == list(csv.columns), name


def test_csv_is_utf8_and_preserves_non_ascii_names(generated):
    """Names come from Japanese, Korean and Arabic locales.

    The Windows default codepage cannot encode them, so the writer must force
    UTF-8 or those rows would be corrupted or the write would fail outright.
    """
    _, config = generated
    path = config.output.directory / "customers" / "customers.csv"
    text = path.read_text(encoding="utf-8")
    assert text.count("\n") > 1
    # Round-trips without a decode error, and matches the Parquet values.
    csv = pd.read_csv(path, dtype=str, encoding="utf-8")
    parquet = read_dataset(config.output.directory, "customers")
    assert list(csv["first_name"]) == list(parquet["first_name"].astype(str))


def test_parquet_only_run_writes_no_csv(tmp_path):
    config = make_config(tmp_path)
    config = replace(
        config,
        output=replace(config.output, format="parquet"),
        runtime=replace(config.runtime, validate=False, progress=False),
    )
    run(config)
    assert not list((config.output.directory / "transactions").rglob("*.csv"))
    assert list((config.output.directory / "transactions").rglob("*.parquet"))


def test_csv_only_run_writes_no_parquet(tmp_path):
    config = make_config(tmp_path)
    config = replace(
        config,
        output=replace(config.output, format="csv"),
        runtime=replace(config.runtime, validate=True, progress=False),
    )
    summary = run(config)
    assert not list((config.output.directory / "transactions").rglob("*.parquet"))
    assert list((config.output.directory / "transactions").rglob("*.csv"))
    # Validation must fall back to reading CSV.
    assert summary.report is not None and summary.report.passed


def test_unpartitioned_run_writes_flat_files(tmp_path):
    config = make_config(tmp_path)
    config = replace(
        config,
        output=replace(config.output, partitioned=False, format="parquet"),
        runtime=replace(config.runtime, validate=False, progress=False),
    )
    run(config)
    root = config.output.directory / "transactions"
    assert (root / "transactions.parquet").is_file()
    assert not any(child.is_dir() for child in root.iterdir())


def test_chunking_preserves_row_identity(tmp_path):
    """What chunk_size does and does not affect.

    Row *identity* is chunk-invariant: the (customer, timestamp) assignments are
    drawn once for the whole run before any chunking, transaction ids come from
    a global ordinal, and defect injection is keyed to that ordinal. So the row
    count, the id set, and each row's customer and timestamp are identical at
    any chunk size.

    Derived columns -- amount, merchant, device, country, status -- are not.
    They come from sequential RNG draws inside each batch, so the order in which
    the generator consumes its stream depends on the batch sizes. Making those
    invariant too would mean ordinal-keying every draw in the factory, which is
    not worth the complexity: chunk_size is part of the configuration, and the
    reproducibility contract is "same config, same seed, same data".

    Login volume also shifts by a row or two, because the login budget is
    apportioned per chunk with integer division and session logins are capped
    at each chunk's transaction count.
    """
    one_pass = make_config(tmp_path / "one")
    one_pass = replace(
        one_pass,
        output=replace(one_pass.output, format="parquet"),
        runtime=replace(one_pass.runtime, chunk_size=1_000_000, validate=False, progress=False),
    )
    many = make_config(tmp_path / "many")
    many = replace(
        many,
        output=replace(many.output, format="parquet"),
        runtime=replace(many.runtime, chunk_size=250, validate=False, progress=False),
    )

    first, second = run(one_pass), run(many)
    assert first.rows["transactions"] == second.rows["transactions"]

    # Transaction defects are ordinal-keyed, so they match exactly.
    def transaction_defects(summary):
        return {
            key: value for key, value in summary.defects.items()
            if key.startswith("transactions.")
        }

    assert transaction_defects(first) == transaction_defects(second)

    left = read_dataset(one_pass.output.directory, "transactions")
    right = read_dataset(many.output.directory, "transactions")
    key = ["transaction_id", "customer_id", "transaction_timestamp"]
    pd.testing.assert_frame_equal(
        left[key].sort_values(key).reset_index(drop=True),
        right[key].sort_values(key).reset_index(drop=True),
    )


def test_rerun_replaces_rather_than_accumulates(tmp_path):
    """A second run must not double the row count."""
    config = make_config(tmp_path)
    config = replace(
        config,
        output=replace(config.output, format="parquet"),
        runtime=replace(config.runtime, validate=False, progress=False),
    )
    first = run(config)
    second = run(config)
    assert first.rows == second.rows
    assert len(read_dataset(config.output.directory, "transactions")) == second.rows[
        "transactions"
    ]


def test_prepare_directory_leaves_unrelated_files_alone(tmp_path):
    """Cleanup is scoped to dataset subdirectories, not the whole target."""
    keep = tmp_path / "important.txt"
    keep.write_text("do not delete", encoding="utf-8")
    (tmp_path / "transactions").mkdir()
    (tmp_path / "transactions" / "stale.parquet").write_text("x", encoding="utf-8")

    writers.prepare_output_directory(tmp_path, list(DATASETS))
    assert keep.read_text(encoding="utf-8") == "do not delete"
    assert not (tmp_path / "transactions").exists()
