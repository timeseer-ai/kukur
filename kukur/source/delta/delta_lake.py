"""Delta Lake source for Kukur.

Two formats are supported:
- row based, with many series in one file containing one row per data point
- pivot, with many series as columns in one file
"""

# SPDX-FileCopyrightText: 2022 Timeseer.AI
# SPDX-License-Identifier: Apache-2.0

try:
    from deltalake import DeltaTable

    HAS_DELTA_LAKE = True
except ImportError:
    HAS_DELTA_LAKE = False

from collections.abc import Generator
from dataclasses import dataclass
from dataclasses import field as data_field
from datetime import UTC, datetime, timedelta
from enum import Enum
from typing import Any

import pyarrow as pa
from dateutil.relativedelta import relativedelta

from kukur.arrow import conform_to_schema
from kukur.base import SeriesSearch, SeriesSelector
from kukur.exceptions import (
    InvalidSourceException,
    MissingModuleException,
)
from kukur.metadata import Metadata
from kukur.quality import QualityMapper
from kukur.source.arrow import (
    cast_ts_column,
    filter_by_timerange,
    filter_pivot_data,
    map_pivot_columns,
    map_row_columns,
)


class PartitionOrigin(Enum):
    """Allowed origins for delta lake partitions."""

    TAG = "tag"
    TIMESTAMP = "timestamp"


class Resolution(Enum):
    """Resultion for timestamp partioning."""

    HOUR = "HOUR"
    DAY = "DAY"
    MONTH = "MONTH"
    YEAR = "YEAR"


@dataclass
class DeltaLakePartition:
    """A partition in delta lake."""

    origin: PartitionOrigin
    key: str
    format: str | None = None
    column: str | None = None

    @classmethod
    def from_data(cls, data: dict[str, Any]) -> "DeltaLakePartition":
        """Create a partition from a data dictionary."""
        if "origin" not in data:
            raise InvalidSourceException("No partition origin")
        if "key" not in data:
            raise InvalidSourceException("No partition key")
        return DeltaLakePartition(
            PartitionOrigin(data["origin"]),
            data["key"],
            data.get("format"),
            data.get("column"),
        )


@dataclass
class DeltaSourceOptions:
    """Options for a DeltaSource."""

    uri: str
    data_format: str
    column_mapping: dict[str, str]
    tag_columns: list[str]
    field_columns: list[str]
    partitions: list[DeltaLakePartition] = data_field(default_factory=list)
    data_datetime_format: str | None = None
    data_timezone: str | None = None
    path_encoding: str | None = None
    sort_by_timestamp: bool = True

    @classmethod
    def from_data(cls, data: dict[str, Any]) -> "DeltaSourceOptions":
        """Create source options from a data dictionary."""
        if "uri" not in data:
            raise InvalidSourceException("No uri provided in config")
        data_format = data.get("format", "row")
        partitions = []
        for partition_data in data.get("partitions", []):
            if "origin" not in partition_data:
                raise InvalidSourceException("No partition origin")
            partitions.append(DeltaLakePartition.from_data(partition_data))

        options = cls(
            data["uri"],
            data_format,
            data.get("column_mapping", {}),
            data.get("tag_columns", ["series name"]),
            data.get("field_columns", ["value"]),
            partitions,
            data.get("data_datetime_format"),
            data.get("data_timezone"),
            data.get("path_encoding"),
            data.get("sort_by_timestamp", True),
        )

        return options


class DeltaLakeSource:
    """Connect to a Delta Lake."""

    __options: DeltaSourceOptions
    __quality_mapper: QualityMapper

    def __init__(
        self,
        options: DeltaSourceOptions,
        quality_mapper: QualityMapper,
    ):
        """Create a new data source."""
        self.__options = options
        self.__quality_mapper = quality_mapper

    def search(self, selector: SeriesSearch) -> Generator[SeriesSelector, None, None]:
        """Detect series in the data."""
        if self.__options.data_format == "pivot":
            yield from self._search_pivot(selector.source)

        if self.__options.data_format == "row":
            yield from self._search_row(selector.source)

    # pylint: disable=no-self-use
    def get_metadata(self, selector: SeriesSelector) -> Metadata:
        """Feather currently always returns empty metadata."""
        return Metadata(selector)

    def get_data(
        self, selector: SeriesSelector, start_date: datetime, end_date: datetime
    ) -> pa.Table:
        """Read data in one of the predefined formats.

        The complete file will be loaded in an Arrow table during processing.
        """
        data = self.__read_data(selector, start_date, end_date)

        if self.__options.sort_by_timestamp:
            data = data.sort_by("ts")
        return data

    def get_file_extension(self) -> str:
        """Delta lakes do not support row-based formats."""
        raise NotImplementedError()

    def __read_data(
        self, selector: SeriesSelector, start_date: datetime, end_date: datetime
    ) -> pa.Table:
        if self.__options.data_format == "pivot":
            data = self._read_pivot_data()
            data = filter_pivot_data(data, selector)
            return filter_by_timerange(data, start_date, end_date)

        return self._read_row_partitioned_data(selector, start_date, end_date)

    def _search_pivot(self, source_name: str) -> Generator[SeriesSelector, None, None]:
        all_data = self._read_pivot_data()
        for name in all_data.column_names[1:]:
            yield SeriesSelector(source_name, name)

    def _read_row_data(self) -> pa.Table:
        column_names = (
            self.__options.tag_columns + ["ts"] + self.__options.field_columns
        )
        row_data = _read_table(DeltaTable(self.__options.uri))
        row_data = map_row_columns(
            row_data, column_names, self.__options.column_mapping, self.__quality_mapper
        )
        row_data = cast_ts_column(
            row_data, self.__options.data_datetime_format, self.__options.data_timezone
        )
        return row_data

    def _read_row_partitioned_data(
        self, selector: SeriesSelector, start_date: datetime, end_date: datetime
    ) -> pa.Table:
        column_names = (
            self.__options.tag_columns + ["ts"] + self.__options.field_columns
        )
        if self.__quality_mapper.is_present():
            column_names.append("quality")
        effective_column_mapping = {
            column_name: self._to_data_column_name(column_name)
            for column_name in column_names
        }

        delta_table = DeltaTable(self.__options.uri)
        schema = pa.schema(delta_table.schema().to_arrow())
        is_timestamp = False
        if pa.types.is_timestamp(schema.field(effective_column_mapping["ts"]).type):
            is_timestamp = True

        filters: list[tuple[str, str, Any]] = []
        for partition in self.__options.partitions:
            if partition.origin == PartitionOrigin.TAG:
                filters.append(self._format_tag_partition(partition, selector))
            if partition.origin == PartitionOrigin.TIMESTAMP:
                filters.append(
                    self._format_timestamp_partition(partition, start_date, end_date)
                )
        if is_timestamp:
            ts_type = schema.field(effective_column_mapping["ts"]).type
            filters.extend(
                [
                    (
                        effective_column_mapping["ts"],
                        ">=",
                        _timestamp_filter_value(start_date, ts_type.tz),
                    ),
                    (
                        effective_column_mapping["ts"],
                        "<",
                        _timestamp_filter_value(end_date, ts_type.tz),
                    ),
                ]
            )
        for tag_key, tag_value in selector.tags.items():
            filters.append(
                (effective_column_mapping[tag_key], "=", tag_value),
            )
        filters = [
            (column, op, _cast_filter_value(schema, column, value))
            for column, op, value in filters
        ]

        columns = ["ts", selector.field]
        if self.__quality_mapper.is_present():
            columns.append("quality")
        data_columns = [
            effective_column_mapping[column_name] for column_name in columns
        ]

        table = _read_table(delta_table, columns=data_columns, filters=filters)

        output_columns = ["ts", "value"]
        if self.__quality_mapper.is_present():
            output_columns.append("quality")
        table = table.rename_columns(output_columns)

        table = cast_ts_column(
            table, self.__options.data_datetime_format, self.__options.data_timezone
        )
        if not is_timestamp:
            table = filter_by_timerange(table, start_date, end_date)

        return conform_to_schema(table)

    def _to_data_column_name(self, column_name: str) -> str:
        return self.__options.column_mapping.get(column_name, column_name)

    def _read_pivot_data(self) -> pa.Table:
        all_data = _read_table(DeltaTable(self.__options.uri))
        all_data = map_pivot_columns(self.__options.column_mapping, all_data)
        all_data = cast_ts_column(
            all_data, self.__options.data_datetime_format, self.__options.data_timezone
        )
        return all_data

    def _search_row(self, source_name: str) -> Generator[SeriesSelector, None, None]:
        all_data = self._read_row_data()
        for tags in (
            all_data.group_by(self.__options.tag_columns).aggregate([]).to_pylist()
        ):
            for field_name in self.__options.field_columns:
                yield SeriesSelector(source_name, tags, field_name)

    def _read_file(self, file_like) -> pa.Table:
        return _read_table(DeltaTable(file_like))

    def _format_tag_partition(
        self,
        partition: DeltaLakePartition,
        selector: SeriesSelector,
    ) -> tuple[str, str, str]:
        column_name = self.__options.column_mapping.get(partition.key, partition.key)
        return (column_name, "=", selector.tags[partition.key])

    def _format_timestamp_partition(
        self,
        partition: DeltaLakePartition,
        start_date: datetime,
        end_date: datetime,
    ) -> tuple[str, str, list[str]]:
        resolution = Resolution(partition.key)
        column = resolution.value
        if partition.column is not None:
            column = partition.column

        format = partition.format
        partition_values = []
        max_partition_values_date = None

        if resolution == Resolution.YEAR:
            start_date = start_date.replace(month=1, day=1, hour=0, minute=0, second=0)
            interval: relativedelta | timedelta = relativedelta(years=1)
            if format is None:
                format = "%Y"
        elif resolution == Resolution.MONTH:
            start_date = start_date.replace(day=1, hour=0, minute=0, second=0)
            max_partition_values_date = start_date.replace(year=start_date.year + 1)
            interval = relativedelta(months=1)
        elif resolution == Resolution.DAY:
            start_date = start_date.replace(hour=0, minute=0, second=0)
            max_partition_values_date = start_date + timedelta(days=31)
            interval = relativedelta(days=1)
        elif resolution == Resolution.HOUR:
            start_date = start_date.replace(minute=0, second=0)
            max_partition_values_date = start_date + timedelta(days=1)
            interval = timedelta(hours=1)

        if (
            max_partition_values_date is not None
            and end_date > max_partition_values_date
        ):
            end_date = max_partition_values_date

        while start_date < end_date:
            if format is not None:
                partition_values.append(start_date.strftime(format))
            elif resolution == Resolution.MONTH:
                partition_values.append(f"{start_date.month}")
            elif resolution == Resolution.DAY:
                partition_values.append(f"{start_date.day}")
            elif resolution == Resolution.HOUR:
                partition_values.append(f"{start_date.hour}")
            start_date = start_date + interval

        return (column, "in", partition_values)


def _read_table(
    delta_table: "DeltaTable",
    *,
    columns: list[str] | None = None,
    filters: list[tuple[str, str, Any]] | None = None,
) -> pa.Table:
    """Read a Delta table using the DataFusion engine.

    Top-level string views are cast back to regular strings.
    """
    table = delta_table.to_pyarrow_table(
        columns=columns, filters=filters or None, engine="datafusion"
    )
    return table.cast(
        pa.schema(
            [
                field.with_type(pa.string())
                if pa.types.is_string_view(field.type)
                else field
                for field in table.schema
            ]
        )
    )


def _cast_filter_value(schema: pa.Schema, column: str, value: Any) -> Any:
    """Convert string filter values to integers for integer columns.

    Partition values and tag values are strings, but the column can be an integer.
    """
    if isinstance(value, list):
        return [_cast_filter_value(schema, column, v) for v in value]
    if isinstance(value, str) and pa.types.is_integer(schema.field(column).type):
        return int(value)
    return value


def from_config(config: dict, quality_mapper: QualityMapper) -> DeltaLakeSource:
    """Create a new delta lake data source from the given configuration dictionary."""
    if not HAS_DELTA_LAKE:
        raise MissingModuleException("deltalake", "delta")

    options = DeltaSourceOptions.from_data(config)
    if options.data_format not in ["row", "pivot"]:
        raise InvalidSourceException(
            'Delta lake sources support only the "row" and "pivot" format.'
        )
    if "uri" not in config:
        raise InvalidSourceException('Delta lake sources require an "uri" entry')
    return DeltaLakeSource(
        options,
        quality_mapper,
    )


def _timestamp_filter_value(value: datetime, tz: str | None) -> datetime:
    """Return a timestamp that compares correctly against a column in timezone tz.

    Timestamps without a timezone are assumed to be in UTC.
    """
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    value = value.astimezone(UTC)
    if tz is None:
        return value.replace(tzinfo=None)
    return value
