"""Output writers: Parquet and CSV, with Hive-style partitioning for facts.

Layout
------
Dimensions are single files; facts are partitioned by event year and month::

    data/customers/customers.parquet
    data/transactions/year=2026/month=01/part-00000.parquet
    data/transactions/year=2026/month=02/part-00000.parquet

This is the layout a Glue crawler expects, and it lets Athena prune whole
months from a scan by predicate rather than reading the table. The partition
columns are deliberately *not* written into the files -- ``year`` and ``month``
live in the path, and Glue re-attaches them as virtual columns. Duplicating
them inside the data would waste space and create a second copy that can
disagree with the path after a late-arriving event is re-dated.

Parquet is written through PyArrow with an explicit schema, so column types stay
stable across chunks. Without one, a chunk in which every ``amount`` happened to
be whole could infer an integer column and fail to merge with the rest.

Writing happens per chunk, so a ten-million-row run never holds more than
``chunk_size`` rows of string data at once.
"""

from __future__ import annotations

import shutil
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from generator.config import OutputConfig

#: Explicit Arrow schemas. Keeps types identical across every chunk and gives
#: Athena the types it needs rather than whatever the first chunk implied.
SCHEMAS: dict[str, pa.Schema] = {
    "customers": pa.schema(
        [
            ("customer_id", pa.string()),
            ("first_name", pa.string()),
            ("last_name", pa.string()),
            ("country", pa.string()),
            ("signup_date", pa.date32()),
            ("account_type", pa.string()),
            ("risk_tier", pa.string()),
            ("age_group", pa.string()),
        ]
    ),
    "merchants": pa.schema(
        [
            ("merchant_id", pa.string()),
            ("merchant_name", pa.string()),
            ("country", pa.string()),
            ("category", pa.string()),
            ("merchant_risk", pa.string()),
            ("created_date", pa.date32()),
        ]
    ),
    "devices": pa.schema(
        [
            ("device_id", pa.string()),
            ("customer_id", pa.string()),
            ("device_type", pa.string()),
            ("operating_system", pa.string()),
            ("browser", pa.string()),
            ("first_seen", pa.timestamp("s")),
            ("trusted", pa.bool_()),
        ]
    ),
    "transactions": pa.schema(
        [
            ("transaction_id", pa.string()),
            ("customer_id", pa.string()),
            ("merchant_id", pa.string()),
            ("device_id", pa.string()),
            # Kept as a string, not a timestamp: the data-quality injector
            # deliberately emits malformed values such as "2026-13-45" and
            # "not-a-date", which a typed column physically cannot hold. Parsing
            # and quarantining these is exactly the job of the downstream
            # pipeline, so the raw layer must be able to carry them.
            ("transaction_timestamp", pa.string()),
            ("amount", pa.float64()),
            ("currency", pa.string()),
            ("payment_method", pa.string()),
            ("country", pa.string()),
            ("status", pa.string()),
            ("channel", pa.string()),
            ("ip_address", pa.string()),
        ]
    ),
    "login_events": pa.schema(
        [
            ("event_id", pa.string()),
            ("customer_id", pa.string()),
            ("device_id", pa.string()),
            ("event_timestamp", pa.string()),
            ("country", pa.string()),
            ("ip_address", pa.string()),
            ("login_status", pa.string()),
            ("authentication_method", pa.string()),
        ]
    ),
    "fraud_signals": pa.schema(
        [
            ("signal_id", pa.string()),
            ("transaction_id", pa.string()),
            ("signal_type", pa.string()),
            ("signal_value", pa.float64()),
            ("severity", pa.string()),
            ("detected_at", pa.timestamp("s")),
        ]
    ),
}

#: Timestamp column that drives partitioning, per dataset.
PARTITION_COLUMN: dict[str, str] = {
    "transactions": "transaction_timestamp",
    "login_events": "event_timestamp",
}

PARQUET_COMPRESSION = "snappy"


def prepare_output_directory(directory: Path, datasets: list[str]) -> None:
    """Remove previous output for these datasets so runs do not accumulate.

    Scoped to the dataset subdirectories rather than the whole target, so
    pointing ``output.directory`` at a folder holding other files cannot delete
    them.
    """
    directory.mkdir(parents=True, exist_ok=True)
    for dataset in datasets:
        target = directory / dataset
        if target.exists():
            shutil.rmtree(target)


class DatasetWriter:
    """Writes one dataset, optionally partitioned, in Parquet and/or CSV."""

    def __init__(self, name: str, output: OutputConfig, partitioned: bool) -> None:
        self.name = name
        self.output = output
        self.schema = SCHEMAS[name]
        self.partitioned = partitioned and name in PARTITION_COLUMN
        self.root = output.directory / name
        self.root.mkdir(parents=True, exist_ok=True)
        self.rows_written = 0
        self.files_written: set[str] = set()
        self._part_counter: dict[str, int] = {}
        self._parquet_writers: dict[str, pq.ParquetWriter] = {}
        self._csv_started: set[str] = set()

    # ------------------------------------------------------------------

    def write(self, frame: pd.DataFrame) -> None:
        """Append a chunk, routing rows to partitions where applicable."""
        if frame is None or len(frame) == 0:
            return
        frame = frame.loc[:, list(self.schema.names)]

        if not self.partitioned:
            self._write_group(frame, partition_path=None)
            return

        for key, group in self._split_by_partition(frame):
            self._write_group(group, partition_path=key)

    def _split_by_partition(self, frame: pd.DataFrame):
        """Group rows by the year/month of their event timestamp.

        The timestamp column is a string by this point, and the data-quality
        injector may have made some values unparseable. Those rows are routed to
        a ``year=__HIVE_DEFAULT_PARTITION__`` bucket rather than dropped --
        silently discarding malformed records would defeat the purpose of
        injecting them.
        """
        column = PARTITION_COLUMN[self.name]
        parsed = pd.to_datetime(frame[column], errors="coerce", format="mixed")

        keys = np.where(
            parsed.isna(),
            "year=__HIVE_DEFAULT_PARTITION__/month=__HIVE_DEFAULT_PARTITION__",
            "year=" + parsed.dt.strftime("%Y") + "/month=" + parsed.dt.strftime("%m"),
        )
        for key in pd.unique(keys):
            yield key, frame.loc[keys == key]

    def _write_group(self, frame: pd.DataFrame, partition_path: str | None) -> None:
        directory = self.root if partition_path is None else self.root / partition_path
        directory.mkdir(parents=True, exist_ok=True)
        bucket = partition_path or ""
        self.rows_written += len(frame)

        table = pa.Table.from_pandas(
            frame, schema=self.schema, preserve_index=False
        )

        if self.output.writes_parquet:
            writer = self._parquet_writers.get(bucket)
            if writer is None:
                path = directory / self._basename(bucket, "parquet")
                writer = pq.ParquetWriter(path, self.schema, compression=PARQUET_COMPRESSION)
                self._parquet_writers[bucket] = writer
                self.files_written.add(str(path))
            writer.write_table(table)

        if self.output.writes_csv:
            path = directory / self._basename(bucket, "csv")
            first = bucket not in self._csv_started
            self._csv_started.add(bucket)
            self.files_written.add(str(path))
            # UTF-8 explicitly: names come from Japanese, Korean and Arabic
            # locales, and the platform default on Windows is cp1252, which
            # cannot encode them.
            frame.to_csv(
                path, mode="w" if first else "a", header=first, index=False,
                encoding="utf-8", lineterminator="\n",
            )

    def _basename(self, bucket: str, extension: str) -> str:
        if not self.partitioned:
            return f"{self.name}.{extension}"
        index = self._part_counter.setdefault(bucket, 0)
        return f"part-{index:05d}.{extension}"

    def close(self) -> None:
        for writer in self._parquet_writers.values():
            writer.close()
        self._parquet_writers.clear()


def write_dataset(
    name: str, frame: pd.DataFrame, output: OutputConfig, partitioned: bool = False
) -> DatasetWriter:
    """Write a complete in-memory dataset in one call."""
    writer = DatasetWriter(name, output, partitioned)
    writer.write(frame)
    writer.close()
    return writer


def stringify_timestamps(frame: pd.DataFrame, column: str) -> pd.DataFrame:
    """Render a timestamp column as ISO-8601 text.

    Fact timestamps are carried as strings in the output so that the quality
    injector can place malformed values in the column. Conversion happens once,
    here, immediately before writing.
    """
    if column not in frame.columns:
        return frame
    values = frame[column]
    if pd.api.types.is_datetime64_any_dtype(values):
        frame = frame.copy()
        frame[column] = values.dt.strftime("%Y-%m-%d %H:%M:%S")
    return frame
