"""Kukur source for PI Data Archives using PI Web API."""

# SPDX-FileCopyrightText: 2022 Timeseer.AI
# SPDX-License-Identifier: Apache-2.0

from collections.abc import Generator
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import pyarrow as pa

from kukur.source.piwebapi_af.pi_asset_framework import (
    DatabaseURLBuilder,
    PIWebAPIConnection,
    PointAttributeLookup,
    add_query_params,
    validate_batch_response,
)

try:
    import requests  # noqa: F401

    HAS_REQUESTS = True
except ImportError:
    HAS_REQUESTS = False


from kukur import (
    DataType,
    Dictionary,
    InterpolationType,
    Metadata,
    SeriesSearch,
    SeriesSelector,
    quality,
)
from kukur.exceptions import (
    DataNotFoundException,
    InvalidDataError,
    InvalidSourceException,
    MissingModuleException,
)
from kukur.metadata import fields
from kukur.quality import Quality
from kukur.timestamp import parse_timestamp

NOT_FOUND = 404
WEB_ID_TAG = "__id__"


@dataclass
class _RequestProperties:
    timeout_seconds: float
    max_returned_items_per_call: int


class _DictionaryLookup:  # pylint: disable=too-few-public-methods
    def __init__(
        self,
        session,
        request_properties: _RequestProperties,
        data_archive: dict,
    ):
        self.__session = session
        self.__request_properties = request_properties
        self.__data_archive = data_archive
        self.__digital_set_links: dict[str, str] | None = None
        self.__dictionaries: dict[str, Dictionary] = {}

    def get(self, name: str) -> Dictionary:
        """Return a dictionary with the given name.

        This caches dictionaries.
        """
        if name not in self.__dictionaries:
            self.__dictionaries[name] = self._get_dictionary(name)
        return self.__dictionaries[name]

    def _get_dictionary(self, name: str) -> Dictionary:
        if self.__digital_set_links is None:
            self.__digital_set_links = self._get_digital_set_links()
        response = self.__session.get(
            self.__digital_set_links[name],
            timeout=self.__request_properties.timeout_seconds,
            params=dict(maxCount=self.__request_properties.max_returned_items_per_call),
        )
        response.raise_for_status()

        return Dictionary(
            mapping={
                item["Value"]: item["Name"] for item in response.json().get("Items", [])
            }
        )

    def _get_digital_set_links(self) -> dict[str, str]:
        response = self.__session.get(
            self.__data_archive["Links"]["EnumerationSets"],
            timeout=self.__request_properties.timeout_seconds,
            params=dict(maxCount=self.__request_properties.max_returned_items_per_call),
        )
        response.raise_for_status()

        return {
            item["Name"]: item["Links"]["Values"]
            for item in response.json().get("Items", [])
        }


class PIWebAPIDataArchiveSource:
    """Connect to PI Data Archives using the PI Web API."""

    def __init__(self, config: dict):
        self._config = config

    def search(self, selector: SeriesSearch) -> Generator[Metadata, None, None]:
        """Return all tags in the Data Archive."""
        with PIWebAPIConnection(self._config) as connection:
            yield from PIDataArchive(connection, self._config).search(selector)

    def get_metadata(self, selector: SeriesSelector) -> Metadata:
        """Return metadata for one tag."""
        with PIWebAPIConnection(self._config) as connection:
            return PIDataArchive(connection, self._config).get_metadata(selector)

    def get_data(
        self, selector: SeriesSelector, start_date: datetime, end_date: datetime
    ) -> pa.Table:
        """Return recorded data for the given time series in the given time period."""
        with PIWebAPIConnection(self._config) as connection:
            return PIDataArchive(connection, self._config).get_data(
                selector, start_date, end_date
            )

    def get_plot_data(
        self,
        selector: SeriesSelector,
        start_date: datetime,
        end_date: datetime,
        interval_count: int,
    ) -> pa.Table:
        """Return recorded data for the given time series in the given time period."""
        with PIWebAPIConnection(self._config) as connection:
            return PIDataArchive(connection, self._config).get_plot_data(
                selector, start_date, end_date, interval_count
            )


class PIDataArchive:
    """Connect to PI Data Archive using PI Web API."""

    def __init__(self, connection: PIWebAPIConnection, config: dict):
        self.__data_archive_uri = config["data_archive_uri"]
        self._session = connection.session
        self._url = DatabaseURLBuilder(self.__data_archive_uri)
        self._web_id_type: str | None = config.get("web_id_type")

        self._request_properties = _RequestProperties(
            timeout_seconds=config.get("timeout_seconds", 60),
            max_returned_items_per_call=config.get(
                "max_returned_items_per_call", 150000
            ),
        )
        self._point_attribute_lookup = PointAttributeLookup(
            config.get("point_attributes", []),
            self._session,
            self._url.root("batch"),
            self._request_properties.timeout_seconds,
            config.get("max_returned_metadata_items_per_call", 150),
        )

    def search(self, selector: SeriesSearch) -> Generator[Metadata, None, None]:
        """Return all tags in the Data Archive."""
        response = self._session.get(
            self.__data_archive_uri,
            timeout=self._request_properties.timeout_seconds,
            params=dict(selectedFields="Links.Points;Links.EnumerationSets"),
        )
        response.raise_for_status()

        data_archive = response.json()

        dictionary_lookup = _DictionaryLookup(
            self._session, self._request_properties, data_archive
        )

        page = 0
        while True:
            response = self._session.get(
                data_archive["Links"]["Points"],
                timeout=self._request_properties.timeout_seconds,
                params=dict(
                    maxCount=self._request_properties.max_returned_items_per_call,
                    startIndex=page
                    * self._request_properties.max_returned_items_per_call,
                    **self._web_id_params(),
                ),
            )
            response.raise_for_status()
            points = response.json().get("Items", [])
            if len(points) == 0:
                break

            page = page + 1
            point_attribute_values = self._point_attribute_lookup.lookup(
                [point["Links"]["Self"] for point in points]
            )
            for point in points:
                metadata = _get_metadata(
                    self._series_selector(selector.source, point),
                    point,
                    dictionary_lookup,
                    point_attribute_values.get(point["Links"]["Self"], {}),
                )
                if metadata is not None:
                    yield metadata

    def get_metadata(self, selector: SeriesSelector) -> Metadata:
        """Return metadata for one tag."""
        response = self._session.get(
            self.__data_archive_uri,
            timeout=self._request_properties.timeout_seconds,
            params=dict(selectedFields="Links.Points;Links.EnumerationSets"),
        )
        response.raise_for_status()

        data_archive = response.json()
        dictionary_lookup = _DictionaryLookup(
            self._session, self._request_properties, data_archive
        )

        if WEB_ID_TAG in selector.tags:
            point = self._get_point_by_web_id(selector.tags[WEB_ID_TAG])
        else:
            point = self._get_point_by_name(data_archive, selector.name)

        point_attribute_values = self._point_attribute_lookup.lookup(
            [point["Links"]["Self"]]
        )
        metadata = _get_metadata(
            self._series_selector(selector.source, point),
            point,
            dictionary_lookup,
            point_attribute_values.get(point["Links"]["Self"], {}),
        )
        if metadata is None:
            return Metadata(selector)
        return metadata

    def _get_point_by_web_id(self, web_id: str) -> dict:
        response = self._session.get(
            self._url.root(["points", web_id]),
            timeout=self._request_properties.timeout_seconds,
            params=self._web_id_params(),
        )
        if response.status_code == NOT_FOUND:
            raise InvalidDataError("Series not found")
        response.raise_for_status()
        return response.json()

    def _get_point_by_name(self, data_archive: dict, name: str) -> dict:
        response = self._session.get(
            data_archive["Links"]["Points"],
            timeout=self._request_properties.timeout_seconds,
            params=dict(nameFilter=name, **self._web_id_params()),
        )
        response.raise_for_status()

        items = response.json()["Items"]
        if len(items) == 0:
            raise InvalidDataError("Series not found")
        return items[0]

    def _web_id_params(self) -> dict[str, str]:
        if self._web_id_type is None:
            return {}
        return {"webIdType": self._web_id_type}

    def _series_selector(self, source: str, point: dict) -> SeriesSelector:
        if self._web_id_type is None:
            return SeriesSelector(source, point["Name"])
        return SeriesSelector(
            source, {"series name": point["Name"], WEB_ID_TAG: point["WebId"]}
        )

    def get_data(
        self, selector: SeriesSelector, start_date: datetime, end_date: datetime
    ) -> pa.Table:
        """Return data for the given time series in the given time period."""
        if WEB_ID_TAG in selector.tags:
            return self._get_data_by_web_id(
                selector.tags[WEB_ID_TAG], "recorded", start_date, end_date
            )
        point = self._get_point(selector, "RecordedData")
        return self._get_data(
            point["Links"]["RecordedData"],
            point.get("PointType"),
            start_date,
            end_date,
        )

    def get_plot_data(
        self,
        selector: SeriesSelector,
        start_date: datetime,
        end_date: datetime,
        interval_count: int,
    ) -> pa.Table:
        """Return data for the given time series in the given time period."""
        if WEB_ID_TAG in selector.tags:
            return self._get_data_by_web_id(
                selector.tags[WEB_ID_TAG], "plot", start_date, end_date, interval_count
            )
        point = self._get_point(selector, "PlotData")
        return self._get_data(
            point["Links"]["PlotData"],
            point.get("PointType"),
            start_date,
            end_date,
            interval_count,
        )

    def _get_data_by_web_id(  # noqa: PLR0913
        self,
        web_id: str,
        stream_type: str,
        start_date: datetime,
        end_date: datetime,
        interval_count: int | None = None,
    ) -> pa.Table:
        """Read the point type together with the first page of data, in one batch request."""
        data_url = self._url.root(["streams", web_id, stream_type])
        response = self._session.post(
            self._url.root("batch"),
            timeout=self._request_properties.timeout_seconds,
            json={
                "Point": {
                    "Method": "GET",
                    "Resource": add_query_params(
                        self._url.root(["points", web_id]),
                        {"selectedFields": "PointType"},
                    ),
                },
                "Data": {
                    "Method": "GET",
                    "Resource": add_query_params(
                        data_url,
                        self._data_params(start_date, end_date, interval_count),
                    ),
                },
            },
        )
        response.raise_for_status()
        result = response.json()
        if any(item["Status"] == NOT_FOUND for item in result.values()):
            raise DataNotFoundException(f"Data not found for {data_url}")
        validate_batch_response(result)

        return self._get_data(
            data_url,
            result["Point"]["Content"].get("PointType"),
            start_date,
            end_date,
            interval_count,
            first_page=result["Data"]["Content"]["Items"],
        )

    def _data_params(
        self, start_date: datetime, end_date: datetime, interval_count: int | None
    ) -> dict[str, str | int]:
        params: dict[str, str | int] = {
            "maxCount": str(self._request_properties.max_returned_items_per_call),
            "startTime": start_date.isoformat(),
            "endTime": end_date.isoformat(),
            "selectedFields": "Items.Value;Items.Timestamp;Items.Good",
        }
        if interval_count is not None:
            params["intervals"] = interval_count
        return params

    def _get_data_page(self, data_url: str, params: dict[str, str | int]) -> list[dict]:
        response = self._session.get(
            data_url,
            timeout=self._request_properties.timeout_seconds,
            params=params,
        )
        if response.status_code == NOT_FOUND:
            raise DataNotFoundException(f"Data not found for {data_url}")
        response.raise_for_status()
        return response.json()["Items"]

    def _get_data(  # noqa: PLR0913
        self,
        data_url: str,
        point_type: str | None,
        start_date: datetime,
        end_date: datetime,
        interval_count: int | None = None,
        *,
        first_page: list[dict] | None = None,
    ) -> pa.Table:
        """Read data, handling pagination. The first page is requested unless it is given."""
        timestamps = []
        values: list[float | int | str | datetime | None] = []
        quality_flags = []

        while True:
            if first_page is not None:
                data_points, first_page = first_page, None
            else:
                data_points = self._get_data_page(
                    data_url, self._data_params(start_date, end_date, interval_count)
                )

            last_timestamp: datetime | None = None
            for data_point in data_points:
                timestamp = parse_timestamp(data_point["Timestamp"])
                last_timestamp = timestamp
                timestamps.append(timestamp)
                value = data_point["Value"]
                if isinstance(value, dict):
                    if value.get("IsSystem", False):
                        values.append(None)
                        quality_flags.append(value["Value"])
                        continue
                    values.append(value["Value"])
                elif point_type == "Timestamp" and value is not None:
                    values.append(parse_timestamp(value))
                else:
                    values.append(value)

                if data_point["Good"]:
                    quality_flags.append(Quality.GOOD.value)
                else:
                    quality_flags.append(Quality.BAD.value)

            if (
                len(data_points) != self._request_properties.max_returned_items_per_call
                or last_timestamp is None
            ):
                break

            start_date = last_timestamp
            while len(timestamps) > 0 and timestamps[-1] == start_date:
                timestamps.pop()
                values.pop()
                quality_flags.pop()

        table = pa.Table.from_pydict(
            {
                "ts": timestamps,
                "value": values,
                "quality": pa.array(quality_flags, pa.int16()),
            }
        )
        return quality.set_mapping(table, quality.DEFAULT_MAPPING)

    def _get_data_url(self, selector: SeriesSelector) -> str:
        return self._get_point(selector, "RecordedData")["Links"]["RecordedData"]

    def _get_point(self, selector: SeriesSelector, link: str) -> dict:
        response = self._session.get(
            self.__data_archive_uri,
            timeout=self._request_properties.timeout_seconds,
            params=dict(selectedFields="Links.Points"),
        )
        response.raise_for_status()

        data_archive = response.json()
        response = self._session.get(
            data_archive["Links"]["Points"],
            timeout=self._request_properties.timeout_seconds,
            params=dict(
                maxCount=str(self._request_properties.max_returned_items_per_call),
                nameFilter=selector.name,
                selectedFields=f"Items.PointType;Items.Links.{link}",
            ),
        )
        response.raise_for_status()

        data_points = response.json()["Items"]
        if len(data_points) == 0:
            raise DataNotFoundException(f"no {link} link for series '{selector.name}'")

        return data_points[0]


def _get_metadata(
    selector: SeriesSelector,
    point: dict,
    dictionary_lookup: _DictionaryLookup,
    point_attribute_values: dict[str, Any],
) -> Metadata | None:
    metadata = Metadata(selector)
    metadata.set_field(fields.Description, point["Descriptor"])
    metadata.set_field(fields.Unit, point["EngineeringUnits"])

    if point["Step"]:
        metadata.set_field(fields.InterpolationType, InterpolationType.STEPPED)
    else:
        metadata.set_field(fields.InterpolationType, InterpolationType.LINEAR)

    metadata.set_field(fields.LimitLowFunctional, point["Zero"])
    metadata.set_field(fields.LimitHighFunctional, point["Zero"] + point["Span"])

    if len(point["DigitalSetName"]) > 0:
        dictionary_name = point["DigitalSetName"]
        metadata.set_field(fields.DictionaryName, dictionary_name)
        metadata.set_field(fields.Dictionary, dictionary_lookup.get(dictionary_name))

    point_type = point["PointType"]
    point_types = {
        "Digital": DataType.DICTIONARY,
        "Float16": DataType.FLOAT32,
        "Float32": DataType.FLOAT32,
        "Float64": DataType.FLOAT64,
        "Int16": DataType.FLOAT32,
        "Int32": DataType.FLOAT64,
        "String": DataType.STRING,
        "Timestamp": DataType.DATETIME,
    }
    if point_type not in point_types:
        return None
    metadata.set_field(fields.DataType, point_types[point_type])
    for name, value in point_attribute_values.items():
        metadata.set_field_by_name(name, value)
    return metadata


def from_config(config: dict) -> PIWebAPIDataArchiveSource:
    """Create a new PIWebAPIDataArchiveSource."""
    if "data_archive_uri" not in config:
        raise InvalidSourceException(
            'piwebapi-da sources require a "data_archive_uri" entry'
        )
    if not HAS_REQUESTS:
        raise MissingModuleException("requests", "piwebapi-da")
    return PIWebAPIDataArchiveSource(config)
