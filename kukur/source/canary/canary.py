"""Kukur source for Canary historians using the Views Read API."""

# SPDX-FileCopyrightText: 2026 Timeseer.AI
# SPDX-License-Identifier: Apache-2.0

import itertools
import json
import logging
import math
from collections.abc import Generator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from http import HTTPStatus
from typing import Any

import pyarrow as pa

from kukur import Metadata, SeriesSearch, SeriesSelector, quality
from kukur.exceptions import (
    DataNotFoundException,
    InvalidSourceException,
    KukurException,
    MissingModuleException,
)
from kukur.metadata import fields
from kukur.quality import Quality, QualityMapper

try:
    import requests

    HAS_REQUESTS = True
except ImportError:
    HAS_REQUESTS = False

logger = logging.getLogger(__name__)

SERIES_NAME = "series name"

_OPC_GOOD = 0xC0
_OPC_QUALITY = 0xFF
_CANARY_FLAGS = 0x80

QUALITY_MAPPING: dict[str, Any] = {
    "GOOD": [
        [(flags << 8) | _OPC_GOOD, (flags << 8) | _OPC_QUALITY]
        for flags in range(_CANARY_FLAGS)
    ]
}

_BROWSE_PAGE_SIZE = 10_000
_PROPERTIES_BATCH_SIZE = 100
_DATA_PAGE_SIZE = 100_000

_DEFAULT_PLOT_RAW_MAX_SECONDS = 86_400
_PLOT_CHUNK_MAX_SECONDS = 31 * 86_400
_PLOT_AGGREGATES = ["MinimumActualTime", "MaximumActualTime"]

_DESCRIPTION_PROPERTIES = ["Description"]
_UNIT_PROPERTIES = ["Units", "Engineering Units", "Eng Units"]
_FUNCTIONAL_LIMIT_PROPERTIES = [
    ("Low Limit", "High Limit"),
    ("Default Low Scale", "Default High Scale"),
]

_DIAGNOSTICS = "{Diagnostics}"
_GOOD_STATUS = "Good"
_ERRORS_STATUS = "Errors"
_NO_DATA_STATUS = "NoData"
_NO_LICENSE_STATUS = "NoLicense"
_RAW_PLOT_STATUSES = {_ERRORS_STATUS, _NO_LICENSE_STATUS}

_QUALITY_RANGE = 1 << 16
_QUALITY_SIGN = 1 << 15

_MAX_ERROR_LENGTH = 500


class CanaryError(KukurException):
    """Raised when a request to Canary fails."""


class CanaryStatusError(CanaryError):
    """Raised when Canary answers a request with a status other than Good."""

    def __init__(self, method: str, status_code: str, errors: list[str]):
        super().__init__(f"Canary {method} returned {status_code}: {'; '.join(errors)}")
        self.status_code = status_code


@dataclass
class CanaryConfiguration:
    """Connection properties of a Canary Views service."""

    url: str
    api_token: str | None
    path: str
    search: str
    plot_raw_max_seconds: int
    ca_certificate: str | None
    verify_ssl: bool
    timeout_seconds: float
    proxy: str | None
    tag_properties: list[str]

    @classmethod
    def from_data(cls, data: dict[str, Any]) -> "CanaryConfiguration":
        """Create from the source configuration."""
        url = data.get("url")
        if not isinstance(url, str) or url == "":
            raise InvalidSourceException('canary sources require a "url" entry')
        tag_properties = data.get("tag_properties", [])
        if not isinstance(tag_properties, list) or not all(
            isinstance(name, str) for name in tag_properties
        ):
            raise InvalidSourceException(
                '"tag_properties" must be a list of property names'
            )
        for name in tag_properties:
            if name in _get_metadata_field_names():
                raise InvalidSourceException(
                    f'"tag_properties" cannot set the "{name}" metadata field'
                )
        return cls(
            url=url.rstrip("/"),
            api_token=data.get("api_token") or None,
            path=data.get("path") or "",
            search=data.get("search") or "",
            plot_raw_max_seconds=data.get(
                "plot_raw_max_seconds", _DEFAULT_PLOT_RAW_MAX_SECONDS
            ),
            ca_certificate=data.get("ca_certificate") or None,
            verify_ssl=data.get("verify_ssl", True),
            timeout_seconds=data.get("timeout_seconds", 60),
            proxy=data.get("proxy") or None,
            tag_properties=tag_properties,
        )

    def verify(self) -> bool | str:
        """Return how requests verifies the TLS certificate of the server."""
        if not self.verify_ssl:
            return False
        if self.ca_certificate is not None:
            return self.ca_certificate
        return True

    def proxies(self) -> dict[str, str]:
        """Return the proxy servers that requests uses."""
        if self.proxy is None:
            return {}
        return {"http": self.proxy, "https": self.proxy}


@dataclass
class _Point:
    ts: datetime
    value: float | None
    quality: int | None


class _PointParser:
    def __init__(self, start_date: datetime, end_date: datetime):
        self.__start_date = start_date
        self.__end_date = end_date
        self.__invalid_timestamps = 0
        self.__non_numeric_values = 0
        self.__invalid_qualities = 0

    def parse(self, item: Any) -> _Point | None:
        t, v, q = _unpack(item)
        ts = _parse_timestamp(t)
        if ts is None:
            self.__invalid_timestamps = self.__invalid_timestamps + 1
            return None
        if ts < self.__start_date or ts >= self.__end_date:
            return None
        if v is None:
            value = None
        elif isinstance(v, bool):
            value = 1.0 if v else 0.0
        elif isinstance(v, int | float):
            value = float(v)
        elif isinstance(v, str):
            try:
                value = float(v.strip())
            except ValueError:
                self.__non_numeric_values = self.__non_numeric_values + 1
                return None
        else:
            self.__non_numeric_values = self.__non_numeric_values + 1
            return None
        return _Point(ts, value, self._parse_quality(q))

    def _parse_quality(self, q: Any) -> int | None:
        if q is None:
            return None
        if isinstance(q, bool) or not isinstance(q, int) or not 0 <= q < _QUALITY_RANGE:
            self.__invalid_qualities = self.__invalid_qualities + 1
            return None
        if q >= _QUALITY_SIGN:
            return q - _QUALITY_RANGE
        return q

    def report(self, tag: str) -> None:
        if self.__invalid_timestamps > 0:
            logger.warning(
                'Skipped %s values of Canary tag "%s" without a valid timestamp',
                self.__invalid_timestamps,
                tag,
            )
        if self.__non_numeric_values > 0:
            logger.warning(
                'Skipped %s values of Canary tag "%s" that are not numeric',
                self.__non_numeric_values,
                tag,
            )
        if self.__invalid_qualities > 0:
            logger.warning(
                'Returned %s qualities of Canary tag "%s" that are not 16-bit as missing',
                self.__invalid_qualities,
                tag,
            )


class CanarySource:
    """Read the tags of a Canary historian using the Views Read API."""

    def __init__(self, config: CanaryConfiguration, quality_mapping: dict[str, Any]):
        if not HAS_REQUESTS:
            raise MissingModuleException("requests", "canary")
        self.__config = config
        self.__quality_mapping = quality_mapping

    def search(self, selector: SeriesSearch) -> Generator[Metadata, None, None]:
        """Return all tags below the configured path."""
        with requests.Session() as session:
            tags = self._browse_tags(session)
            for batch in itertools.batched(tags, _PROPERTIES_BATCH_SIZE):
                properties = self._get_tag_properties(session, list(batch))
                for tag in batch:
                    yield _to_metadata(
                        SeriesSelector(selector.source, {SERIES_NAME: tag}),
                        properties.get(tag),
                        self.__config.tag_properties,
                    )

    def get_metadata(self, selector: SeriesSelector) -> Metadata:
        """Return the metadata of one tag."""
        tag = _get_tag(selector)
        with requests.Session() as session:
            properties = _get_tag_entry(self._get_tag_properties(session, [tag]), tag)
        if properties is None:
            logger.info('Canary has no properties for tag "%s"', tag)
        return _to_metadata(selector, properties, self.__config.tag_properties)

    def get_data(
        self, selector: SeriesSelector, start_date: datetime, end_date: datetime
    ) -> pa.Table:
        """Return the raw values of one tag, with their quality."""
        tag = _get_tag(selector)
        start_date, end_date = _to_utc(start_date), _to_utc(end_date)
        if start_date >= end_date:
            return self._to_table([])
        with requests.Session() as session:
            points = self._get_points(session, tag, start_date, end_date)
        return self._to_table(points)

    def get_plot_data(
        self,
        selector: SeriesSelector,
        start_date: datetime,
        end_date: datetime,
        interval_count: int,
    ) -> pa.Table:
        """Return the minimum and maximum value of each interval, at the time they occurred.

        Short ranges return raw values.
        """
        tag = _get_tag(selector)
        start_date, end_date = _to_utc(start_date), _to_utc(end_date)
        range_seconds = int((end_date - start_date).total_seconds())
        if range_seconds <= self.__config.plot_raw_max_seconds:
            return self.get_data(selector, start_date, end_date)

        interval_seconds = max(range_seconds // max(interval_count, 1), 1)
        chunk_seconds = interval_seconds * max(
            _PLOT_CHUNK_MAX_SECONDS // interval_seconds, 1
        )
        points: list[_Point] = []
        with requests.Session() as session:
            chunk_start = start_date
            while chunk_start < end_date:
                chunk_end = min(
                    chunk_start + timedelta(seconds=chunk_seconds), end_date
                )
                for aggregate in _PLOT_AGGREGATES:
                    try:
                        aggregate_points = self._get_points(
                            session,
                            tag,
                            chunk_start,
                            chunk_end,
                            (aggregate, interval_seconds),
                        )
                    except CanaryStatusError as err:
                        if err.status_code not in _RAW_PLOT_STATUSES:
                            raise
                        logger.info(
                            'Plotting raw values of Canary tag "%s": %s', tag, err
                        )
                        return self._to_table(
                            self._get_points(session, tag, start_date, end_date)
                        )
                    points.extend(
                        point for point in aggregate_points if point.value is not None
                    )
                chunk_start = chunk_end
        points.sort(key=lambda point: point.ts)
        return self._to_table(
            [
                point
                for index, point in enumerate(points)
                if index == 0 or points[index - 1].ts != point.ts
            ]
        )

    def _browse_tags(self, session) -> list[str]:
        include_diagnostics = _DIAGNOSTICS in self.__config.path
        tags: list[str] = []
        seen: set[str] = set()
        continuation: Any = None
        continuations: set[str] = set()
        while True:
            body: dict[str, Any] = {
                "path": self.__config.path,
                "deep": True,
                "search": self.__config.search,
                "maxSize": _BROWSE_PAGE_SIZE,
            }
            if continuation is not None:
                body["continuation"] = continuation
            result = self._post(session, "browseTags", body)
            for tag in result.get("tags") or []:
                if not include_diagnostics and _is_diagnostics(tag):
                    continue
                if tag not in seen:
                    seen.add(tag)
                    tags.append(tag)
            continuation = result.get("continuation")
            if _is_last_page(continuation):
                return tags
            _check_continuation("browseTags", continuation, continuations)

    def _get_tag_properties(
        self, session, tags: list[str]
    ) -> dict[str, dict[str, Any]]:
        try:
            result = self._post(session, "getTagProperties", {"tags": tags})
        except CanaryStatusError as err:
            if err.status_code != _ERRORS_STATUS:
                raise
            logger.warning(
                "Properties of %s Canary tags are not available: %s", len(tags), err
            )
            return {}
        properties = result.get("properties") or {}
        if not isinstance(properties, dict):
            raise CanaryError("Canary getTagProperties returned invalid properties")
        return properties

    def _get_points(  # noqa: PLR0913
        self,
        session,
        tag: str,
        start_date: datetime,
        end_date: datetime,
        aggregate: tuple[str, int] | None = None,
    ) -> list[_Point]:
        parser = _PointParser(start_date, end_date)
        points: list[_Point] = []
        continuation: Any = None
        continuations: set[str] = set()
        while True:
            body: dict[str, Any] = {
                "tags": [tag],
                "startTime": _to_canary_time(start_date),
                "endTime": _to_canary_time(end_date),
                "includeQuality": True,
                "includeBounds": False,
                "maxSize": _DATA_PAGE_SIZE,
            }
            if aggregate is not None:
                aggregate_name, interval_seconds = aggregate
                body["aggregateName"] = aggregate_name
                body["aggregateInterval"] = _to_timespan(interval_seconds)
            if continuation is not None:
                body["continuation"] = continuation
            try:
                result = self._post(session, "getTagData2", body)
            except CanaryStatusError as err:
                if err.status_code != _NO_DATA_STATUS:
                    raise
                logger.debug('Canary tag "%s" has no data: %s', tag, err)
                break
            data = result.get("data") or {}
            if not isinstance(data, dict):
                raise CanaryError("Canary getTagData2 returned invalid data")
            items = _get_tag_entry(data, tag) or []
            if not isinstance(items, list):
                raise CanaryError("Canary getTagData2 returned invalid data")
            for item in items:
                point = parser.parse(item)
                if point is not None:
                    points.append(point)
            continuation = result.get("continuation")
            if _is_last_page(continuation):
                break
            _check_continuation("getTagData2", continuation, continuations)
        parser.report(tag)
        return points

    def _to_table(self, points: list[_Point]) -> pa.Table:
        table = pa.Table.from_pydict(
            {
                "ts": pa.array(
                    [point.ts for point in points], pa.timestamp("us", "UTC")
                ),
                "value": pa.array([point.value for point in points], pa.float64()),
                "quality": pa.array([point.quality for point in points], pa.int16()),
            }
        )
        return quality.set_mapping(table, self.__quality_mapping)

    def _post(self, session, method: str, body: dict[str, Any]) -> dict[str, Any]:
        url = f"{self.__config.url}/api/v2/{method}"
        if self.__config.api_token is not None:
            body = body | {"apiToken": self.__config.api_token}
        response = session.post(
            url,
            json=body,
            timeout=self.__config.timeout_seconds,
            verify=self.__config.verify(),
            proxies=self.__config.proxies(),
        )
        if response.status_code >= HTTPStatus.BAD_REQUEST:
            raise CanaryError(
                f"Canary {method} request failed with status {response.status_code}: {_truncate(response.text)}"
            )
        try:
            result = response.json()
        except ValueError as err:
            raise CanaryError(
                f"Canary {method} returned an invalid response: {_truncate(response.text)}"
            ) from err
        if not isinstance(result, dict) or not isinstance(
            result.get("statusCode"), str
        ):
            raise CanaryError(
                f"Canary {method} returned no status: {_truncate(response.text)}"
            )
        if result["statusCode"] != _GOOD_STATUS:
            raise CanaryStatusError(
                method, result["statusCode"], _get_errors(result.get("errors"))
            )
        return result


def from_config(config: dict[str, Any], quality_mapper: QualityMapper) -> CanarySource:
    """Create a new Canary source.

    Quality codes with a good OPC quality and without the No Data flag are good,
    unless the configured quality mapping defines good quality codes.
    """
    canary_config = CanaryConfiguration.from_data(config)
    if not HAS_REQUESTS:
        raise MissingModuleException("requests", "canary")
    quality_mapping = QUALITY_MAPPING
    if quality_mapper.is_present():
        quality_mapping = quality_mapper.to_metadata()
        if len(quality_mapping[Quality.GOOD.name]) == 0:
            quality_mapping = quality_mapping | {
                Quality.GOOD.name: QUALITY_MAPPING[Quality.GOOD.name]
            }
    return CanarySource(canary_config, quality_mapping)


def _get_tag(selector: SeriesSelector) -> str:
    tag = selector.tags.get(SERIES_NAME)
    if tag is None:
        raise DataNotFoundException(
            f'Series "{selector.name}" has no "{SERIES_NAME}" tag'
        )
    return tag


def _get_metadata_field_names() -> set[str]:
    return {
        name
        for field, _ in Metadata(SeriesSelector("canary", "tag")).iter_fields()
        for name in [field.name(), field.serialized_name()]
    }


def _get_tag_entry(entries: dict[str, Any], tag: str) -> Any:
    if tag in entries:
        return entries[tag]
    if len(entries) == 1:
        return next(iter(entries.values()))
    return None


def _check_continuation(method: str, continuation: Any, seen: set[str]) -> None:
    key = json.dumps(continuation, sort_keys=True)
    if key in seen:
        raise CanaryError(f"Canary {method} returned a continuation twice")
    seen.add(key)


def _is_diagnostics(tag: str) -> bool:
    return tag.startswith(f"{_DIAGNOSTICS}.") or f".{_DIAGNOSTICS}." in tag


def _is_last_page(continuation: Any) -> bool:
    if continuation is None:
        return True
    if isinstance(continuation, str):
        return continuation == ""
    if isinstance(continuation, list):
        return all(item is None or item == "" for item in continuation)
    return False


def _to_metadata(
    selector: SeriesSelector,
    properties: Any,
    tag_properties: list[str],
) -> Metadata:
    metadata = Metadata(selector)
    if not isinstance(properties, dict):
        return metadata
    description = _get_property(properties, _DESCRIPTION_PROPERTIES)
    if description is not None:
        metadata.set_field(fields.Description, description)
    unit = _get_property(properties, _UNIT_PROPERTIES)
    if unit is not None:
        metadata.set_field(fields.Unit, unit)
    low, high = _get_functional_limits(properties)
    if low is not None:
        metadata.set_field(fields.LimitLowFunctional, low)
    if high is not None:
        metadata.set_field(fields.LimitHighFunctional, high)
    for name in tag_properties:
        value = _get_property(properties, [name])
        if value is not None:
            metadata.set_field_by_name(name, value)
    return metadata


def _get_functional_limits(
    properties: dict[str, Any],
) -> tuple[float | None, float | None]:
    for low_name, high_name in _FUNCTIONAL_LIMIT_PROPERTIES:
        low = _get_number(properties.get(low_name))
        high = _get_number(properties.get(high_name))
        if low is not None or high is not None:
            return low, high
    return None, None


def _get_number(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int | float):
        number = float(value)
    elif isinstance(value, str):
        try:
            number = float(value.strip())
        except ValueError:
            return None
    else:
        return None
    if not math.isfinite(number):
        return None
    return number


def _get_property(properties: dict[str, Any], names: list[str]) -> str | None:
    for name in names:
        value = properties.get(name)
        if isinstance(value, str) and value.strip() != "":
            return value.strip()
        if isinstance(value, int | float) and not isinstance(value, bool):
            return str(value)
    return None


def _unpack(item: Any) -> tuple[Any, Any, Any]:
    if isinstance(item, dict):
        return item.get("t"), item.get("v"), item.get("q")
    if isinstance(item, list):
        t, v, q = (item + [None, None, None])[:3]
        return t, v, q
    return None, None, None


def _parse_timestamp(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        timestamp = datetime.fromisoformat(value)
    except ValueError:
        return None
    if timestamp.tzinfo is None:
        return None
    return timestamp.astimezone(UTC)


def _to_utc(timestamp: datetime) -> datetime:
    if timestamp.tzinfo is None:
        return timestamp.replace(tzinfo=UTC)
    return timestamp.astimezone(UTC)


def _to_canary_time(timestamp: datetime) -> str:
    return timestamp.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _to_timespan(total_seconds: int) -> str:
    days, rest = divmod(total_seconds, 86_400)
    hours, rest = divmod(rest, 3600)
    minutes, seconds = divmod(rest, 60)
    time = f"{hours:02}:{minutes:02}:{seconds:02}"
    if days > 0:
        return f"{days}.{time}"
    return time


def _get_errors(errors: Any) -> list[str]:
    if not isinstance(errors, list):
        return []
    return [error if isinstance(error, str) else json.dumps(error) for error in errors]


def _truncate(text: str) -> str:
    return text[:_MAX_ERROR_LENGTH]
