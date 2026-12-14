# SPDX-FileCopyrightText: 2022 Timeseer.AI
# SPDX-License-Identifier: Apache-2.0

import logging
from datetime import datetime
from unittest.mock import patch
from urllib.parse import parse_qs, urlparse

import pyarrow as pa
import pytest
import requests
from dateutil.parser import parse as parse_date

from kukur import DataType, Quality, SeriesSelector, quality
from kukur.base import SeriesSearch
from kukur.exceptions import DataNotFoundException
from kukur.metadata import fields
from kukur.source.piwebapi_da import from_config

SAMPLE_POINTS = [
    {
        "WebId": "1",
        "Id": 8,
        "Name": "CDT158",
        "Path": "\\\\vm-ts-pi\\CDT158",
        "Descriptor": "Atmospheric Tower OH Vapor",
        "PointClass": "classic",
        "PointType": "Float32",
        "DigitalSetName": "",
        "EngineeringUnits": "DEG. C",
        "Span": 200.0,
        "Zero": 50.0,
        "Step": False,
        "Future": False,
        "DisplayDigits": -5,
        "Links": {
            "Self": "https://test_pi.net/points/1",
            "DataServer": "https://test_pi.net/dataservers/F1DSBd9Ab83Z90SNSjy4JtD5fQVk0tVFMtUEk",
            "Attributes": "https://test_pi.net/points/1/attributes",
            "InterpolatedData": "https://test_pi.net/streams/1/interpolated",
            "RecordedData": "https://test_pi.net/streams/1/recorded",
            "PlotData": "https://test_pi.net/streams/1/plot",
            "SummaryData": "https://test_pi.net/streams/1/summary",
            "Value": "https://test_pi.net/streams/1/value",
            "EndValue": "https://test_pi.net/streams/1/end",
        },
    },
    {
        "WebId": "2",
        "Id": 13,
        "Name": "CDT159",
        "Path": "\\\\vm-ts-pi\\CDT159",
        "Descriptor": "PICampaign storage point. PI Batch Database generated, do not delete or edit.",
        "PointClass": "base",
        "PointType": "String",
        "DigitalSetName": "",
        "EngineeringUnits": "",
        "Span": 100.0,
        "Zero": 0.0,
        "Step": True,
        "Future": False,
        "DisplayDigits": -5,
        "Links": {
            "Self": "https://test_pi.net/points/2",
            "DataServer": "https://test_pi.net/dataservers/F1DSBd9Ab83Z90SNSjy4JtD5fQVk0tVFMtUEk",
            "Attributes": "https://test_pi.net/points/2/attributes",
            "InterpolatedData": "https://test_pi.net/streams/2/interpolated",
            "RecordedData": "https://test_pi.net/streams/2/recorded",
            "PlotData": "https://test_pi.net/streams/2/plot",
            "SummaryData": "https://test_pi.net/streams/2/summary",
            "Value": "https://test_pi.net/streams/2/value",
            "EndValue": "https://test_pi.net/streams/2/end",
        },
    },
]
DATA_POINTS = [
    {"Timestamp": "2020-01-01T00:00:00Z", "Value": 81.83204, "Good": True},
    {"Timestamp": "2020-01-01T07:33:25Z", "Value": 13.6064939, "Good": True},
    {"Timestamp": "2020-01-01T08:37:25Z", "Value": 0.9678813, "Good": True},
    {"Timestamp": "2020-01-01T09:42:25Z", "Value": 3.38636, "Good": True},
    {"Timestamp": "2020-01-01T09:42:25Z", "Value": 23.6581783, "Good": True},
    {"Timestamp": "2020-01-01T09:42:25Z", "Value": 23.6581783, "Good": True},
    {"Timestamp": "2020-01-01T09:44:25Z", "Value": 23.6581783, "Good": True},
    {
        "Timestamp": "2020-01-01T17:24:18Z",
        "Value": {"Name": "Shutdown", "Value": 254, "IsSystem": True},
        "Good": False,
    },
    {"Timestamp": "2020-01-02T00:00:00Z", "Value": 81.83204, "Good": True},
    {"Timestamp": "2020-01-02T07:33:25Z", "Value": 13.6064939, "Good": True},
    {"Timestamp": "2020-01-02T08:37:25Z", "Value": 0.9678813, "Good": True},
    {"Timestamp": "2020-01-02T09:42:25Z", "Value": 3.38636, "Good": True},
    {"Timestamp": "2020-01-02T10:56:25Z", "Value": 23.6581783, "Good": True},
    {"Timestamp": "2020-01-03T00:00:00Z", "Value": 81.83204, "Good": True},
    {"Timestamp": "2020-01-03T07:33:25Z", "Value": 13.6064939, "Good": True},
    {"Timestamp": "2020-01-03T08:37:25Z", "Value": 0.9678813, "Good": True},
    {"Timestamp": "2020-01-03T09:42:25Z", "Value": 3.38636, "Good": True},
    {"Timestamp": "2020-01-03T10:56:25Z", "Value": 23.6581783, "Good": True},
]

PLOT_POINTS = [
    {"Timestamp": "2021-01-01T00:00:00Z", "Value": 81.83204, "Good": True},
    {"Timestamp": "2021-01-01T07:33:25Z", "Value": 13.6064939, "Good": True},
    {"Timestamp": "2021-01-01T08:37:25Z", "Value": 0.9678813, "Good": True},
    {"Timestamp": "2021-01-01T09:42:25Z", "Value": 3.38636, "Good": True},
    {"Timestamp": "2021-01-01T09:42:25Z", "Value": 23.6581783, "Good": True},
    {"Timestamp": "2021-01-01T09:42:25Z", "Value": 23.6581783, "Good": True},
    {"Timestamp": "2021-01-01T09:44:25Z", "Value": 23.6581783, "Good": True},
    {
        "Timestamp": "2021-01-01T17:24:18Z",
        "Value": {"Name": "Shutdown", "Value": 254, "IsSystem": True},
        "Good": False,
    },
    {"Timestamp": "2021-01-02T00:00:00Z", "Value": 81.83204, "Good": True},
    {"Timestamp": "2021-01-02T07:33:25Z", "Value": 13.6064939, "Good": True},
    {"Timestamp": "2021-01-02T08:37:25Z", "Value": 0.9678813, "Good": True},
    {"Timestamp": "2021-01-02T09:42:25Z", "Value": 3.38636, "Good": True},
    {"Timestamp": "2021-01-02T10:56:25Z", "Value": 23.6581783, "Good": True},
    {"Timestamp": "2021-01-03T00:00:00Z", "Value": 81.83204, "Good": True},
    {"Timestamp": "2021-01-03T07:33:25Z", "Value": 13.6064939, "Good": True},
    {"Timestamp": "2021-01-03T08:37:25Z", "Value": 0.9678813, "Good": True},
    {"Timestamp": "2021-01-03T09:42:25Z", "Value": 3.38636, "Good": True},
    {"Timestamp": "2021-01-03T10:56:25Z", "Value": 23.6581783, "Good": True},
]


def _get_data(points: list[dict], start_date: datetime, end_date: datetime, limit: int):
    def between_dates(item):
        date = parse_date(item["Timestamp"])
        return date >= start_date and date <= end_date

    return list(filter(between_dates, points))[:limit]


def mocked_requests_get(*args, **kwargs):
    class MockResponse:
        def __init__(self, json_data, status_code):
            self.json_data = json_data
            self.status_code = status_code

        def raise_for_status(self):
            return

        def json(self):
            return self.json_data

    if args[0] == "https://test_pi.net":
        response = {"Links": {"Points": "https://test_pi.net/points"}}
        return MockResponse(response, 200)

    if args[0] == "https://test_pi.net/points":
        params = kwargs.get("params", {})
        start_index = int(params.get("startIndex", 0))

        response = {"Items": SAMPLE_POINTS}
        if start_index > 0:
            response["Items"] = []
        return MockResponse(response, 200)

    if args[0] == "https://test_pi.net/streams/1/recorded":
        params = kwargs.get("params", {})
        start_date = parse_date(params["startTime"])
        end_date = parse_date(params["endTime"])
        max_count = int(params["maxCount"])

        response = {"Items": _get_data(DATA_POINTS, start_date, end_date, max_count)}
        return MockResponse(response, 200)

    if args[0] == "https://test_pi.net/streams/1/plot":
        params = kwargs.get("params", {})
        start_date = parse_date(params["startTime"])
        end_date = parse_date(params["endTime"])
        max_count = int(params["maxCount"])
        assert "intervals" in params

        response = {"Items": _get_data(PLOT_POINTS, start_date, end_date, max_count)}
        return MockResponse(response, 200)

    raise Exception(args[0])


def mocked_requests_get_system(*args, **kwargs):
    """Return only data points with IsSystem=True."""

    class MockResponse:
        def __init__(self, json_data, status_code):
            self.json_data = json_data
            self.status_code = status_code

        def raise_for_status(self):
            return

        def json(self):
            return self.json_data

    if args[0] == "https://test_pi.net":
        response = {"Links": {"Points": "https://test_pi.net/points"}}
        return MockResponse(response, 200)

    if args[0] == "https://test_pi.net/points":
        response = {
            "Items": [
                {"Links": {"RecordedData": "https://test_pi.net/streams/1/recorded"}}
            ]
        }
        return MockResponse(response, 200)

    if args[0] == "https://test_pi.net/streams/1/recorded":
        params = kwargs.get("params", {})
        start_time = parse_date(params["startTime"])
        if start_time == parse_date("2020-01-01T17:24:21Z"):
            response = {
                "Items": [
                    {
                        "Timestamp": "2020-01-01T17:24:21Z",
                        "Value": {"Name": "Shutdown", "Value": 254, "IsSystem": True},
                        "Good": False,
                    },
                    {
                        "Timestamp": "2020-01-02T00:00:00Z",
                        "Value": 81.83204,
                        "Good": True,
                    },
                ]
            }
        else:
            response = {
                "Items": [
                    {
                        "Timestamp": "2020-01-01T17:24:18Z",
                        "Value": {"Name": "Shutdown", "Value": 254, "IsSystem": True},
                        "Good": False,
                    },
                    {
                        "Timestamp": "2020-01-01T17:24:19Z",
                        "Value": {"Name": "Shutdown", "Value": 254, "IsSystem": True},
                        "Good": False,
                    },
                    {
                        "Timestamp": "2020-01-01T17:24:20Z",
                        "Value": {"Name": "Shutdown", "Value": 254, "IsSystem": True},
                        "Good": False,
                    },
                    {
                        "Timestamp": "2020-01-01T17:24:21Z",
                        "Value": {"Name": "Shutdown", "Value": 254, "IsSystem": True},
                        "Good": False,
                    },
                ]
            }

        return MockResponse(response, 200)

    raise Exception(args[0])


@patch("requests.Session.get", side_effect=mocked_requests_get)
def test_search(_) -> None:
    source = from_config(
        {
            "data_archive_uri": "https://test_pi.net",
            "max_returned_items_per_call": 5,
            "username": "test",
            "password": "test",
            "verify_ssl": "false",
        }
    )
    series = list(source.search(SeriesSearch("Test")))
    assert len(series) == 2
    assert series[0].series.name == "CDT158"
    assert series[1].series.name == "CDT159"


@patch("requests.Session.get", side_effect=mocked_requests_get)
def test_get_data_without_limits(_) -> None:
    source = from_config(
        {
            "data_archive_uri": "https://test_pi.net",
            "max_returned_items_per_call": 10,
            "username": "test",
            "password": "test",
            "verify_ssl": "false",
        }
    )
    start_date = parse_date("2020-01-01T00:00:00Z")
    end_date = parse_date("2020-01-02T00:00:00Z")
    data = source.get_data(SeriesSelector("Test", "CDT158"), start_date, end_date)
    assert len(data) == 9


@patch("requests.Session.get", side_effect=mocked_requests_get)
def test_get_data_multiple_requests(_) -> None:
    source = from_config(
        {
            "data_archive_uri": "https://test_pi.net",
            "max_returned_items_per_call": 4,
            "username": "test",
            "password": "test",
            "verify_ssl": "false",
        }
    )
    start_date = parse_date("2020-01-01T00:00:00Z")
    end_date = parse_date("2020-01-02T10:56:25Z")

    data = source.get_data(SeriesSelector("Test", "CDT158"), start_date, end_date)
    assert len(data) == 13
    assert data["ts"][0].as_py() == parse_date("2020-01-01T00:00:00Z")
    assert data["ts"][-1].as_py() == parse_date("2020-01-02T10:56:25Z")


@patch("requests.Session.get", side_effect=mocked_requests_get)
def test_get_data_dates_outside_limits(_) -> None:
    source = from_config(
        {
            "data_archive_uri": "https://test_pi.net",
            "max_returned_items_per_call": 4,
            "username": "test",
            "password": "test",
            "verify_ssl": "false",
        }
    )
    start_date = parse_date("2019-10-01T00:00:00Z")
    end_date = parse_date("2020-02-01T10:56:25Z")

    data = source.get_data(SeriesSelector("Test", "CDT158"), start_date, end_date)
    assert len(data) == 18
    assert data["ts"][0].as_py() == parse_date("2020-01-01T00:00:00Z")
    assert data["ts"][-1].as_py() == parse_date("2020-01-03T10:56:25Z")


@patch("requests.Session.get", side_effect=mocked_requests_get_system)
def test_get_data_system_points(_) -> None:
    source = from_config(
        {
            "data_archive_uri": "https://test_pi.net",
            "max_returned_items_per_call": 4,
            "username": "test",
            "password": "test",
            "verify_ssl": "false",
        }
    )
    start_date = parse_date("2019-10-01T00:00:00Z")
    end_date = parse_date("2020-02-01T10:56:25Z")

    data = source.get_data(SeriesSelector("Test", "CDT158"), start_date, end_date)
    assert len(data) == 5
    assert data["ts"][0].as_py() == parse_date("2020-01-01T17:24:18Z")
    assert data["quality"][0].as_py() == 254
    assert data["ts"][-1].as_py() == parse_date("2020-01-02T00:00:00Z")
    assert data["quality"][-1].as_py() == Quality.GOOD.value
    assert data.schema.field("quality").type == pa.int16()
    assert quality.get_mapping(data) == {"GOOD": [0]}
    simplified = quality.simplify(data)["quality"]
    assert simplified[0].as_py() == Quality.BAD.value
    assert simplified[-1].as_py() == Quality.GOOD.value


@patch("requests.Session.get", side_effect=mocked_requests_get_system)
def test_get_data_system_points_value_is_null(_) -> None:
    source = from_config(
        {
            "data_archive_uri": "https://test_pi.net",
            "max_returned_items_per_call": 4,
            "username": "test",
            "password": "test",
            "verify_ssl": "false",
        }
    )
    start_date = parse_date("2019-10-01T00:00:00Z")
    end_date = parse_date("2020-02-01T10:56:25Z")

    data = source.get_data(SeriesSelector("Test", "CDT158"), start_date, end_date)
    assert data["value"][0].as_py() is None
    assert data["value"][-1].as_py() == 81.83204


@patch("requests.Session.get", side_effect=mocked_requests_get)
def test_get_plot_data_without_limits(_) -> None:
    source = from_config(
        {
            "data_archive_uri": "https://test_pi.net",
            "max_returned_items_per_call": 10,
            "username": "test",
            "password": "test",
            "verify_ssl": "false",
        }
    )
    start_date = parse_date("2021-01-01T00:00:00Z")
    end_date = parse_date("2021-01-02T00:00:00Z")
    data = source.get_plot_data(
        SeriesSelector("Test", "CDT158"), start_date, end_date, interval_count=200
    )
    assert len(data) == 9


TIMESTAMP_POINT = {
    **SAMPLE_POINTS[0],
    "WebId": "3",
    "Name": "CDT160",
    "PointType": "Timestamp",
    "Links": {
        "Self": "https://test_pi.net/points/3",
        "RecordedData": "https://test_pi.net/streams/3/recorded",
        "PlotData": "https://test_pi.net/streams/3/plot",
    },
}
TIMESTAMP_DATA_POINTS = [
    {
        "Timestamp": "2020-01-01T00:00:00Z",
        "Value": "2019-06-01T08:30:00Z",
        "Good": True,
    },
    {
        "Timestamp": "2020-01-02T00:00:00Z",
        "Value": {"Name": "Shutdown", "Value": 254, "IsSystem": True},
        "Good": False,
    },
]


def mocked_requests_get_timestamp_point(*args, **kwargs):
    class MockResponse:
        def __init__(self, json_data):
            self.json_data = json_data
            self.status_code = 200

        def raise_for_status(self):
            return

        def json(self):
            return self.json_data

    if args[0] == "https://test_pi.net":
        return MockResponse({"Links": {"Points": "https://test_pi.net/points"}})

    if args[0] == "https://test_pi.net/points":
        start_index = int(kwargs.get("params", {}).get("startIndex", 0))
        return MockResponse({"Items": [] if start_index > 0 else [TIMESTAMP_POINT]})

    if args[0] in [
        "https://test_pi.net/streams/3/recorded",
        "https://test_pi.net/streams/3/plot",
    ]:
        return MockResponse({"Items": TIMESTAMP_DATA_POINTS})

    raise Exception(args[0])


def _timestamp_point_source():
    return from_config(
        {
            "data_archive_uri": "https://test_pi.net",
            "username": "test",
            "password": "test",
            "verify_ssl": "false",
        }
    )


@patch("requests.Session.get", side_effect=mocked_requests_get_timestamp_point)
def test_search_timestamp_point(_) -> None:
    series = list(_timestamp_point_source().search(SeriesSearch("Test")))
    assert len(series) == 1
    assert series[0].get_field(fields.DataType) == DataType.DATETIME


@patch("requests.Session.get", side_effect=mocked_requests_get_timestamp_point)
def test_get_data_timestamp_point(_) -> None:
    data = _timestamp_point_source().get_data(
        SeriesSelector("Test", "CDT160"),
        parse_date("2020-01-01T00:00:00Z"),
        parse_date("2020-01-03T00:00:00Z"),
    )
    assert data["value"].type == pa.timestamp("us", "UTC")
    assert data["value"].to_pylist() == [parse_date("2019-06-01T08:30:00Z"), None]


@patch("requests.Session.get", side_effect=mocked_requests_get_timestamp_point)
def test_get_plot_data_timestamp_point(_) -> None:
    data = _timestamp_point_source().get_plot_data(
        SeriesSelector("Test", "CDT160"),
        parse_date("2020-01-01T00:00:00Z"),
        parse_date("2020-01-03T00:00:00Z"),
        interval_count=200,
    )
    assert data["value"].to_pylist() == [parse_date("2019-06-01T08:30:00Z"), None]


DATA_ARCHIVE_URI = "https://test_pi.net/piwebapi/dataservers/DS1"

POINT_ATTRIBUTE_VALUES = {
    ("1", "pointsource"): "L",
    ("1", "location1"): 0,
    ("2", "pointsource"): "R",
}


def mocked_requests_get_data_archive(*args, **kwargs):
    if args[0] == DATA_ARCHIVE_URI:
        return mocked_requests_get("https://test_pi.net", **kwargs)
    return mocked_requests_get(*args, **kwargs)


class MockPostResponse:
    def __init__(self, json_data, status_code):
        self.json_data = json_data
        self.status_code = status_code

    def raise_for_status(self):
        return

    def json(self):
        return self.json_data


def _point_attribute_response(batch_query: dict, failing: set) -> dict:
    result = {}
    for batch_id, request in batch_query.items():
        _, _, point_id, _, attribute_name = urlparse(request["Resource"]).path.split(
            "/"
        )
        if (point_id, attribute_name) in failing:
            result[batch_id] = {
                "Status": 500,
                "Headers": {},
                "Content": {"Errors": ["Lookup failed"]},
            }
        elif (point_id, attribute_name) in POINT_ATTRIBUTE_VALUES:
            result[batch_id] = {
                "Status": 200,
                "Headers": {},
                "Content": {
                    "Value": POINT_ATTRIBUTE_VALUES[(point_id, attribute_name)]
                },
            }
        else:
            result[batch_id] = {
                "Status": 404,
                "Headers": {},
                "Content": {
                    "Errors": [f"No point attribute named '{attribute_name}' exists."]
                },
            }
    return result


def _mocked_requests_point_attributes(failing: set):
    def post(*args, **kwargs):
        assert args[0] == "https://test_pi.net/piwebapi/batch"
        return MockPostResponse(_point_attribute_response(kwargs["json"], failing), 207)

    return post


def _point_attribute_source(**config):
    return from_config(
        {
            "data_archive_uri": DATA_ARCHIVE_URI,
            "point_attributes": ["pointsource", "location1"],
            **config,
        }
    )


@patch("requests.Session.get", side_effect=mocked_requests_get_data_archive)
def test_search_point_attributes(_get, caplog) -> None:
    with (
        patch(
            "requests.Session.post",
            side_effect=_mocked_requests_point_attributes(set()),
        ) as post,
        caplog.at_level(logging.WARNING),
    ):
        series = list(_point_attribute_source().search(SeriesSearch("Test")))

    assert post.call_count == 1
    assert len(post.call_args.kwargs["json"]) == 4
    assert series[0].get_field_by_name("pointsource") == "L"
    assert series[0].get_field_by_name("location1") == 0
    assert series[1].get_field_by_name("pointsource") == "R"
    assert series[1].get_field_by_name("location1") is None
    assert caplog.text == ""


@patch("requests.Session.get", side_effect=mocked_requests_get_data_archive)
def test_get_metadata_point_attributes(_get) -> None:
    with patch(
        "requests.Session.post", side_effect=_mocked_requests_point_attributes(set())
    ) as post:
        metadata = _point_attribute_source().get_metadata(
            SeriesSelector("Test", "CDT158")
        )

    assert len(post.call_args.kwargs["json"]) == 2
    assert metadata.get_field_by_name("pointsource") == "L"
    assert metadata.get_field_by_name("location1") == 0


@patch("requests.Session.get", side_effect=mocked_requests_get_data_archive)
def test_search_point_attributes_in_batches(_get) -> None:
    with patch(
        "requests.Session.post", side_effect=_mocked_requests_point_attributes(set())
    ) as post:
        series = list(
            _point_attribute_source(max_returned_metadata_items_per_call=3).search(
                SeriesSearch("Test")
            )
        )

    assert [len(call.kwargs["json"]) for call in post.call_args_list] == [3, 1]
    assert series[1].get_field_by_name("pointsource") == "R"


@patch("requests.Session.get", side_effect=mocked_requests_get_data_archive)
def test_search_point_attributes_failed_lookup(_get, caplog) -> None:
    with (
        patch(
            "requests.Session.post",
            side_effect=_mocked_requests_point_attributes({("1", "pointsource")}),
        ),
        caplog.at_level(logging.WARNING),
    ):
        series = list(_point_attribute_source().search(SeriesSearch("Test")))

    assert len(series) == 2
    assert series[0].get_field_by_name("pointsource") is None
    assert series[0].get_field_by_name("location1") == 0
    assert "Lookup failed" in caplog.text


@patch("requests.Session.get", side_effect=mocked_requests_get_data_archive)
def test_search_point_attributes_failed_batch(_get, caplog) -> None:
    with (
        patch(
            "requests.Session.post",
            side_effect=requests.exceptions.ReadTimeout("Read timed out"),
        ),
        caplog.at_level(logging.WARNING),
    ):
        series = list(_point_attribute_source().search(SeriesSearch("Test")))

    assert len(series) == 2
    assert series[0].get_field_by_name("pointsource") is None
    assert "Read timed out" in caplog.text


@patch("requests.Session.get", side_effect=mocked_requests_get_data_archive)
def test_search_without_point_attributes(_get) -> None:
    with patch("requests.Session.post") as post:
        series = list(
            from_config({"data_archive_uri": DATA_ARCHIVE_URI}).search(
                SeriesSearch("Test")
            )
        )

    assert len(series) == 2
    assert post.call_count == 0


def _rate_limited_response() -> requests.Response:
    response = requests.Response()
    response.status_code = 429
    return response


def _rate_limited_first(count: int, respond):
    calls = 0

    def request(*args, **kwargs):
        nonlocal calls
        calls = calls + 1
        if calls <= count:
            return _rate_limited_response()
        return respond(*args, **kwargs)

    return request


def test_search_backs_off_when_points_are_rate_limited(
    throttle_sleeps: list[float],
) -> None:
    rate_limited_points = _rate_limited_first(1, mocked_requests_get_data_archive)

    def get(*args, **kwargs):
        if args[0] == "https://test_pi.net/points":
            return rate_limited_points(*args, **kwargs)
        return mocked_requests_get_data_archive(*args, **kwargs)

    with patch("requests.Session.get", side_effect=get):
        series = list(
            from_config({"data_archive_uri": DATA_ARCHIVE_URI}).search(
                SeriesSearch("Test")
            )
        )

    assert len(series) == 2
    assert throttle_sleeps == [1]


@patch("requests.Session.get", side_effect=mocked_requests_get_data_archive)
def test_search_backs_off_when_point_attributes_are_rate_limited(
    _get, throttle_sleeps: list[float]
) -> None:
    with patch(
        "requests.Session.post",
        side_effect=_rate_limited_first(2, _mocked_requests_point_attributes(set())),
    ) as post:
        series = list(_point_attribute_source().search(SeriesSearch("Test")))

    assert post.call_count == 3
    assert throttle_sleeps == [1, 2]
    assert series[0].get_field_by_name("pointsource") == "L"


@patch("requests.Session.get", side_effect=mocked_requests_get_data_archive)
def test_search_stops_backing_off_point_attributes(
    _get, caplog, throttle_sleeps: list[float]
) -> None:
    with (
        patch("requests.Session.post", return_value=_rate_limited_response()) as post,
        caplog.at_level(logging.WARNING),
    ):
        series = list(
            _point_attribute_source(throttle_backoff_count=2).search(
                SeriesSearch("Test")
            )
        )

    assert post.call_count == 3
    assert throttle_sleeps == [1, 2]
    assert len(series) == 2
    assert series[0].get_field_by_name("pointsource") is None
    assert "429" in caplog.text


WEB_API_URI = "https://test_pi.net/piwebapi"
POINTS_BY_WEB_ID = {
    point["WebId"]: point for point in [*SAMPLE_POINTS, TIMESTAMP_POINT]
}


def mocked_requests_get_web_id(*args, **kwargs):
    """Serve points and streams by WebId, relative to the root of the Web API."""
    url = args[0]
    if url.startswith(f"{WEB_API_URI}/points/"):
        web_id = url.removeprefix(f"{WEB_API_URI}/points/")
        if web_id not in POINTS_BY_WEB_ID:
            return MockPostResponse({"Errors": ["Not found"]}, 404)
        return MockPostResponse(POINTS_BY_WEB_ID[web_id], 200)
    if url.startswith(f"{WEB_API_URI}/streams/"):
        web_id = url.removeprefix(f"{WEB_API_URI}/streams/").split("/")[0]
        if web_id not in POINTS_BY_WEB_ID:
            return MockPostResponse({"Errors": ["Not found"]}, 404)
        if web_id == "3":
            return mocked_requests_get_timestamp_point(
                url.replace("/piwebapi", ""), **kwargs
            )
        return mocked_requests_get(url.replace("/piwebapi", ""), **kwargs)
    return mocked_requests_get_data_archive(*args, **kwargs)


def mocked_requests_post_web_id(*args, **kwargs):
    assert args[0] == f"{WEB_API_URI}/batch"
    result = {}
    for batch_id, request in kwargs["json"].items():
        assert request["Method"] == "GET"
        parts = urlparse(request["Resource"])
        params = {key: value[0] for key, value in parse_qs(parts.query).items()}
        response = mocked_requests_get_web_id(
            parts._replace(query="").geturl(), params=params
        )
        result[batch_id] = {
            "Status": response.status_code,
            "Headers": {},
            "Content": response.json(),
        }
    return MockPostResponse(result, 207)


def _web_id_source(**config):
    return from_config(
        {"data_archive_uri": DATA_ARCHIVE_URI, "web_id_type": "IDOnly", **config}
    )


@patch("requests.Session.get", side_effect=mocked_requests_get_data_archive)
def test_search_web_id(get) -> None:
    series = list(_web_id_source().search(SeriesSearch("Test")))
    points_calls = [
        call
        for call in get.call_args_list
        if call.args[0] == "https://test_pi.net/points"
    ]
    assert points_calls[0].kwargs["params"]["webIdType"] == "IDOnly"
    assert [metadata.series.tags for metadata in series] == [
        {"series name": "CDT158", "__id__": "1"},
        {"series name": "CDT159", "__id__": "2"},
    ]


@patch("requests.Session.get", side_effect=mocked_requests_get_data_archive)
def test_search_without_web_id(get) -> None:
    series = list(
        from_config({"data_archive_uri": DATA_ARCHIVE_URI}).search(SeriesSearch("Test"))
    )
    assert all(
        "webIdType" not in call.kwargs.get("params", {}) for call in get.call_args_list
    )
    assert [metadata.series.tags for metadata in series] == [
        {"series name": "CDT158"},
        {"series name": "CDT159"},
    ]


@patch("requests.Session.get", side_effect=mocked_requests_get_web_id)
def test_get_metadata_web_id(get) -> None:
    metadata = _web_id_source().get_metadata(
        SeriesSelector("Test", {"series name": "CDT158", "__id__": "1"})
    )
    assert metadata.series.tags == {"series name": "CDT158", "__id__": "1"}
    assert metadata.get_field(fields.Description) == "Atmospheric Tower OH Vapor"
    assert f"{WEB_API_URI}/points/1" in [call.args[0] for call in get.call_args_list]


@patch("requests.Session.get", side_effect=mocked_requests_get_web_id)
def test_get_data_web_id(get) -> None:
    with patch(
        "requests.Session.post", side_effect=mocked_requests_post_web_id
    ) as post:
        data = _web_id_source(max_returned_items_per_call=4).get_data(
            SeriesSelector("Test", {"series name": "CDT158", "__id__": "1"}),
            parse_date("2020-01-01T00:00:00Z"),
            parse_date("2020-01-02T00:00:00Z"),
        )

    assert post.call_count == 1
    assert {call.args[0] for call in get.call_args_list} == {
        f"{WEB_API_URI}/streams/1/recorded"
    }
    assert len(data) == 9
    assert data["value"].to_pylist()[0] == 81.83204


@patch("requests.Session.get", side_effect=mocked_requests_get_web_id)
def test_get_plot_data_web_id(get) -> None:
    with patch(
        "requests.Session.post", side_effect=mocked_requests_post_web_id
    ) as post:
        data = _web_id_source(max_returned_items_per_call=10).get_plot_data(
            SeriesSelector("Test", {"series name": "CDT158", "__id__": "1"}),
            parse_date("2021-01-01T00:00:00Z"),
            parse_date("2021-01-02T00:00:00Z"),
            interval_count=200,
        )

    assert post.call_count == 1
    assert get.call_count == 0
    assert len(data) == 9


@patch("requests.Session.get", side_effect=mocked_requests_get_web_id)
def test_get_data_web_id_timestamp_point(_) -> None:
    with patch("requests.Session.post", side_effect=mocked_requests_post_web_id):
        data = _web_id_source().get_data(
            SeriesSelector("Test", {"series name": "CDT160", "__id__": "3"}),
            parse_date("2020-01-01T00:00:00Z"),
            parse_date("2020-01-03T00:00:00Z"),
        )

    assert data["value"].type == pa.timestamp("us", "UTC")
    assert data["value"].to_pylist() == [parse_date("2019-06-01T08:30:00Z"), None]


@patch("requests.Session.get", side_effect=mocked_requests_get_web_id)
def test_get_data_web_id_not_found(_) -> None:
    with (
        patch("requests.Session.post", side_effect=mocked_requests_post_web_id),
        pytest.raises(DataNotFoundException),
    ):
        _web_id_source().get_data(
            SeriesSelector("Test", {"series name": "CDT999", "__id__": "999"}),
            parse_date("2020-01-01T00:00:00Z"),
            parse_date("2020-01-03T00:00:00Z"),
        )
