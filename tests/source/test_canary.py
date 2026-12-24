"""Test the Canary source against a mock Views service."""

# SPDX-FileCopyrightText: 2026 Timeseer.AI
# SPDX-License-Identifier: Apache-2.0

import ipaddress
import itertools
import json
import logging
import math
import ssl
import threading
import tomllib
from collections.abc import Generator
from datetime import UTC, datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import pyarrow as pa
import pytest
import requests

from kukur import SeriesSearch, SeriesSelector, quality
from kukur.exceptions import DataNotFoundException, InvalidSourceException
from kukur.metadata import fields
from kukur.quality import QualityMapper
from kukur.source import SourceFactory
from kukur.source.canary import canary

TOKEN = "test-token"
MAX_REQUESTS = 200
SERVER_TIMEZONE = timezone(timedelta(hours=-5))

START = datetime(2026, 12, 1, tzinfo=UTC)
START_SECONDS = int(START.timestamp())

TAGS: dict[str, dict[str, Any]] = {
    "Plant.Area1.Temperature": {
        "Description": "Reactor temperature",
        "Units": "°C",
        "Low Limit": "-5",
        "High Limit": "120",
    },
    "Plant.Area1.Flow": {"Description": " Feed flow ", "Units": "m3/h"},
    "Plant.Area1.Pump.Running": {"Description": "Pump running"},
    "Plant.Area1.Batch.Name": {"Description": "Batch name"},
    "Plant.Area1.Setpoint": {"Description": "Setpoint"},
    "Plant.Area2.Level": {
        "Description": "Tank level",
        "Units": " ",
        "Engineering Units": "m",
        "High Limit": "4.5",
    },
    "Plant.Area2.Empty": {"Description": "Never logged"},
    "Plant.Area2.NoLicense": {"Description": "Aggregates not licensed"},
    "Plant.Area2.Flaky": {"Description": "Fails"},
    "Plant.Area2.Odd": {},
    "Plant.{Diagnostics}.Sys.Memory Physical": {"Description": "Memory"},
    "Other.View.Pressure": {
        "Description": "Pressure",
        "Eng Units": "bar",
        "Default High Scale": "n/a",
        "Sample Interval": "1000",
    },
}
TAG_STEPS = {
    "Plant.Area1.Temperature": 10,
    "Plant.Area1.Flow": 3600,
    "Plant.Area1.Pump.Running": 3600,
    "Plant.Area1.Batch.Name": 1800,
    "Plant.Area1.Setpoint": 3600,
    "Plant.Area2.Level": 60,
    "Plant.Area2.NoLicense": 3600,
    "Plant.{Diagnostics}.Sys.Memory Physical": 300,
    "Other.View.Pressure": 600,
}
PROPERTIES = {
    "Default High Scale": "150",
    "Default Low Scale": "0",
    "DataPermissions": "domain_users(R);admins(RW)",
}

PLANT_TAGS = [
    "Plant.Area1.Temperature",
    "Plant.Area1.Flow",
    "Plant.Area1.Pump.Running",
    "Plant.Area1.Batch.Name",
    "Plant.Area1.Setpoint",
    "Plant.Area2.Level",
    "Plant.Area2.Empty",
    "Plant.Area2.NoLicense",
    "Plant.Area2.Flaky",
    "Plant.Area2.Odd",
]

MINIMUM = "MinimumActualTime"
MAXIMUM = "MaximumActualTime"


def to_canary_time(ts: datetime) -> str:
    """Format a timestamp like Canary: in server time, with 7 fractional digits."""
    text = ts.astimezone(SERVER_TIMEZONE).isoformat(timespec="microseconds")
    return f"{text[:-6]}0{text[-6:]}"


def value_at(seconds: int, step: int) -> float:
    return float(seconds // step % 97)


def raw_item(tag: str, seconds: int) -> list[Any]:
    step = TAG_STEPS[tag]
    t = to_canary_time(datetime.fromtimestamp(seconds, UTC))
    n = seconds // step
    if tag == "Plant.Area1.Pump.Running":
        return [{"t": t, "v": n % 2 == 0, "q": 192}]
    if tag == "Plant.Area1.Batch.Name":
        return [{"t": t, "v": f"BATCH-{n}", "q": 192}]
    if tag == "Plant.Area1.Setpoint":
        return [{"t": t, "v": f" {n % 97}.5 ", "q": 192}]
    if tag == "Plant.Area2.Level":
        minute = n % 120
        if minute == 100:
            return [[t, None, 32768]]
        if 100 < minute < 110:
            return []
        if minute == 50:
            return [[t, 0.0, 0]]
        return [[t, value_at(seconds, step), 192]]
    return [{"t": t, "v": value_at(seconds, step), "q": 192}]


def odd_items(start: datetime) -> list[Any]:
    def t(seconds: int) -> str:
        return to_canary_time(start + timedelta(seconds=seconds))

    return [
        {"t": t(0), "v": 1.0, "q": 192},
        {"t": "yesterday", "v": 2.0, "q": 192},
        {"t": "2026-12-01T00:00:03", "v": 3.0, "q": 192},
        {"v": 4.0, "q": 192},
        {"t": t(5), "v": {"value": 5.0}, "q": 192},
        {"t": t(6), "v": 6.0, "q": 70000},
        {"t": t(7), "v": 7.0, "q": -1},
        {"t": t(8), "v": 8.0, "q": "192"},
        {"t": t(9), "v": 9.0},
        [t(10), 10.0],
        42,
        {"t": t(11), "v": None, "q": 32768},
    ]


def raw_items(tag: str, start: datetime, end: datetime) -> list[Any]:
    """Return the raw values of a tag, including a value at the end, like Canary."""
    if tag == "Plant.Area2.Odd":
        return odd_items(start)
    step = TAG_STEPS[tag]
    items = []
    seconds = math.ceil(start.timestamp() / step) * step
    while seconds <= end.timestamp():
        items.extend(raw_item(tag, seconds))
        seconds = seconds + step
    return items


def unpack(item: Any) -> tuple[Any, Any, Any]:
    if isinstance(item, dict):
        return item.get("t"), item.get("v"), item.get("q")
    return item[0], item[1], item[2]


def aggregate_items(
    tag: str, name: str, start: datetime, end: datetime, interval: timedelta
) -> list[dict[str, Any]]:
    """Return the minimum or maximum good value of each interval, at the time it occurred."""
    buckets: list[list[tuple[str, float]]] = [
        [] for _ in range(math.ceil((end - start) / interval))
    ]
    for item in raw_items(tag, start, end):
        t, v, q = unpack(item)
        if datetime.fromisoformat(t) >= end or q != 192 or not isinstance(v, float):
            continue
        buckets[int((datetime.fromisoformat(t) - start) / interval)].append((t, v))
    items = []
    for index, bucket in enumerate(buckets):
        if len(bucket) == 0:
            items.append(
                {"t": to_canary_time(start + index * interval), "v": None, "q": 32768}
            )
            continue
        pick = min if name == MINIMUM else max
        t, v = pick(bucket, key=lambda point: point[1])
        items.append({"t": t, "v": v, "q": 192})
    return items


def parse_timespan(text: str) -> timedelta:
    days = 0
    if "." in text:
        day_text, text = text.split(".")
        days = int(day_text)
    hours, minutes, seconds = text.split(":")
    return timedelta(
        days=days, hours=int(hours), minutes=int(minutes), seconds=int(seconds)
    )


class MockCanary:
    """A Canary Views service that answers Read API requests from generated data."""

    def __init__(self, ssl_context: ssl.SSLContext | None = None):
        self.requests: list[dict[str, Any]] = []
        self.browse_page_size = 3
        self.data_page_size = 1000
        self.extra_tags: list[str] = []
        self.failing_properties: set[str] = set()
        self.properties_status = "Errors"
        self.properties_reply: dict[str, Any] | None = None
        self.data_replies: dict[str, dict[str, Any]] = {}
        self.aggregate_status: str | None = None
        self.http_errors: dict[str, int] = {}
        self.continuation_cycle = 0
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self.server.canary = self
        scheme = "http"
        if ssl_context is not None:
            self.server.socket = ssl_context.wrap_socket(
                self.server.socket, server_side=True
            )
            scheme = "https"
        self.url = f"{scheme}://127.0.0.1:{self.server.server_address[1]}"
        self.__thread = threading.Thread(
            target=self.server.serve_forever, kwargs={"poll_interval": 0.01}
        )

    def start(self):
        self.__thread.start()

    def stop(self):
        self.server.shutdown()
        self.server.server_close()
        self.__thread.join()

    def bodies(self, method: str) -> list[dict[str, Any]]:
        return [
            request["body"] for request in self.requests if request["method"] == method
        ]

    def handle(self, handler: BaseHTTPRequestHandler):
        length = int(handler.headers.get("Content-Length", 0))
        body = json.loads(handler.rfile.read(length) or b"{}")
        path = urlsplit(handler.path).path
        method = path.rsplit("/", 1)[-1]
        token = body.pop("apiToken", None)
        self.requests.append(
            {
                "method": method,
                "path": path,
                "proxied": handler.path.startswith("http"),
                "host": handler.headers.get("Host"),
                "authorization": handler.headers.get("Authorization"),
                "token": token,
                "body": body,
            }
        )
        if not path.startswith("/api/v2/"):
            return _reply(handler, 404, {"message": "Not found"})
        if len(self.requests) > MAX_REQUESTS:
            return _reply(handler, 429, {"message": "Too many requests"})
        if method in self.http_errors:
            return _reply(handler, self.http_errors[method], {"message": "Error"})
        if token != TOKEN:
            return _reply(
                handler, 401, {"statusCode": "Errors", "errors": ["Invalid api token"]}
            )
        if method == "browseTags":
            return _reply(handler, 200, self._browse_tags(body))
        if method == "getTagProperties":
            return _reply(handler, 200, self._get_tag_properties(body))
        if method == "getTagData2":
            return self._get_tag_data(handler, body)
        return _reply(
            handler,
            200,
            {"statusCode": "Errors", "errors": [f"Unknown method {method}"]},
        )

    def _all_tags(self) -> list[str]:
        return list(TAGS) + self.extra_tags

    def _browse_tags(self, body: dict[str, Any]) -> dict[str, Any]:
        path = body.get("path", "")
        words = body.get("search", "").lower().split()
        tags = [
            tag
            for tag in self._all_tags()
            if (path == "" or tag.startswith(f"{path}."))
            and all(word in tag.lower() for word in words)
        ]
        if len(tags) > 0:
            tags.append(tags[0])
        index = 0
        if body.get("continuation"):
            index = int(body["continuation"].split("=")[1])
        size = min(body.get("maxSize", 10000), self.browse_page_size)
        page = tags[index : index + size]
        continuation = None
        if index + size < len(tags):
            continuation = f"next={index + size}"
        if self.continuation_cycle > 0:
            continuation = (
                f"next={size * (1 + index // size % self.continuation_cycle)}"
            )
        return {
            "statusCode": "Good",
            "errors": [],
            "tags": page,
            "continuation": continuation,
        }

    def _get_tag_properties(self, body: dict[str, Any]) -> dict[str, Any]:
        if self.properties_reply is not None:
            return self.properties_reply
        tags = body.get("tags", [])
        if any(tag in self.failing_properties for tag in tags):
            return {
                "statusCode": self.properties_status,
                "errors": ["Properties unavailable"],
            }
        all_tags = self._all_tags()
        return {
            "statusCode": "Good",
            "errors": [],
            "properties": {
                tag: PROPERTIES | TAGS.get(tag, {"Description": tag})
                for tag in tags
                if tag in all_tags
            },
        }

    def _get_tag_data(self, handler: BaseHTTPRequestHandler, body: dict[str, Any]):
        tag = body["tags"][0]
        if tag in self.data_replies:
            return _reply(handler, 200, self.data_replies[tag])
        if tag not in TAGS:
            return _reply(
                handler,
                200,
                {
                    "statusCode": "Errors",
                    "errors": [f"Tag '{tag}' does not exist"],
                    "data": {},
                    "continuation": None,
                },
            )
        if tag == "Plant.Area2.Empty":
            return _reply(
                handler,
                200,
                {
                    "statusCode": "NoData",
                    "errors": ["TagKey contains no TrendVectors", "0x800403F8"],
                    "data": {},
                    "continuation": [],
                },
            )
        if tag == "Plant.Area2.Flaky":
            return _reply(handler, 500, {"message": "Internal error"})
        start = datetime.fromisoformat(body["startTime"])
        end = datetime.fromisoformat(body["endTime"])
        aggregate = body.get("aggregateName")
        if aggregate is None:
            items: list[Any] = raw_items(tag, start, end)
        elif self.aggregate_status is not None:
            return _reply(
                handler,
                200,
                {
                    "statusCode": self.aggregate_status,
                    "errors": ["Aggregates unavailable"],
                    "data": {},
                    "continuation": [],
                },
            )
        elif tag == "Plant.Area2.NoLicense":
            return _reply(
                handler,
                200,
                {
                    "statusCode": "NoLicense",
                    "errors": ["GetAggregateDataAsync", "Status code 'NoLicense'"],
                    "data": {},
                    "continuation": [],
                },
            )
        elif tag == "Plant.Area1.Batch.Name":
            return _reply(
                handler,
                200,
                {
                    "statusCode": "Errors",
                    "errors": ["Aggregate not supported for string data"],
                    "data": {},
                    "continuation": [],
                },
            )
        else:
            items = aggregate_items(
                tag, aggregate, start, end, parse_timespan(body["aggregateInterval"])
            )
        index = 0
        if body.get("continuation"):
            index = int(body["continuation"][0])
        size = self.data_page_size
        if body.get("maxSize", 0) > 0:
            size = min(body["maxSize"], size)
        continuation = []
        if index + size < len(items):
            continuation = [str(index + size)]
        if self.continuation_cycle > 0:
            continuation = [str(size * (1 + index // size % self.continuation_cycle))]
        return _reply(
            handler,
            200,
            {
                "statusCode": "Good",
                "errors": [],
                "data": {tag: items[index : index + size]},
                "continuation": continuation,
            },
        )


class _Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):  # noqa: N802
        self.server.canary.handle(self)


def _reply(handler: BaseHTTPRequestHandler, status: int, payload: dict[str, Any]):
    body = json.dumps(payload).encode()
    handler.send_response(status)
    handler.send_header("Content-Type", "application/json; charset=utf-8")
    handler.send_header("Content-Length", str(len(body)))
    handler.end_headers()
    handler.wfile.write(body)


@pytest.fixture(autouse=True)
def without_environment_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep proxy and certificate settings of the environment out of the tests."""
    for name in [
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "NO_PROXY",
        "REQUESTS_CA_BUNDLE",
        "CURL_CA_BUNDLE",
    ]:
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.lower(), raising=False)


@pytest.fixture
def server() -> Generator[MockCanary, None, None]:
    mock = MockCanary()
    mock.start()
    yield mock
    mock.stop()


def make_source(server: MockCanary, **options) -> canary.CanarySource:
    config = {"type": "canary", "url": server.url, "api_token": TOKEN} | options
    return canary.from_config(config, QualityMapper())


def make_kukur_source(server: MockCanary, **options):
    config = {"type": "canary", "url": server.url, "api_token": TOKEN} | options
    return SourceFactory({"source": {"Canary": config}}).get_source("Canary")


def selector(tag: str) -> SeriesSelector:
    return SeriesSelector("Canary", tag)


def search_names(source: canary.CanarySource) -> list[str]:
    return [
        metadata.series.tags["series name"]
        for metadata in source.search(SeriesSearch("Canary"))
    ]


@pytest.mark.parametrize("config", [{}, {"url": ""}])
def test_url_is_required(config: dict[str, Any]):
    with pytest.raises(InvalidSourceException, match="url"):
        canary.from_config({"type": "canary"} | config, QualityMapper())


def test_documented_configuration():
    """The configuration template in the documentation works when copied as-is."""
    documentation = Path("docs/source/canary.asciidoc").read_text(encoding="utf-8")
    template = documentation.split("```toml\n")[1].split("```")[0]
    source_config = tomllib.loads(template.replace("<name>", "Canary"))["source"][
        "Canary"
    ]

    config = canary.CanaryConfiguration.from_data(source_config)

    assert config.url == "https://<canary server>:55236"
    assert config.api_token == "<api token>"
    assert config.path == ""
    assert config.search == ""
    assert config.plot_raw_max_seconds == 86400
    assert config.timeout_seconds == 60
    assert config.tag_properties == []
    assert config.verify() is True
    assert config.proxies() == {}


def test_factory():
    source = SourceFactory(
        {"source": {"Canary": {"type": "canary", "url": "https://canary:55236"}}}
    ).get_source("Canary")
    assert source is not None


def test_api_token_is_sent_in_the_body(server: MockCanary):
    source = make_source(server, url=f"{server.url}/")
    source.get_metadata(selector("Plant.Area1.Temperature"))

    (request,) = server.requests
    assert request["path"] == "/api/v2/getTagProperties"
    assert request["token"] == TOKEN
    assert request["authorization"] is None


@pytest.mark.parametrize(("api_token", "sent"), [("wrong", "wrong"), ("", None)])
def test_rejected_api_token(server: MockCanary, api_token: str, sent: str | None):
    source = make_source(server, api_token=api_token)
    with pytest.raises(canary.CanaryError, match="401"):
        list(source.search(SeriesSearch("Canary")))

    (request,) = server.requests
    assert request["token"] == sent


def test_search(server: MockCanary):
    source = make_source(server, path="Plant")
    metadata = {
        item.series.tags["series name"]: item
        for item in source.search(SeriesSearch("Canary"))
    }

    assert list(metadata) == PLANT_TAGS
    temperature = metadata["Plant.Area1.Temperature"]
    assert temperature.series == selector("Plant.Area1.Temperature")
    assert temperature.get_field(fields.Description) == "Reactor temperature"
    assert temperature.get_field(fields.Unit) == "°C"
    assert temperature.get_field(fields.LimitLowFunctional) == -5.0
    assert temperature.get_field(fields.LimitHighFunctional) == 120.0
    flow = metadata["Plant.Area1.Flow"]
    assert flow.get_field(fields.Description) == "Feed flow"
    assert flow.get_field(fields.LimitLowFunctional) == 0.0
    assert flow.get_field(fields.LimitHighFunctional) == 150.0
    assert metadata["Plant.Area2.Level"].get_field(fields.Unit) == "m"
    assert metadata["Plant.Area2.Odd"].get_field(fields.Description) == ""

    bodies = server.bodies("browseTags")
    assert bodies[0] == {"path": "Plant", "deep": True, "search": "", "maxSize": 10000}
    assert [body.get("continuation") for body in bodies] == [
        None,
        "next=3",
        "next=6",
        "next=9",
    ]
    assert server.bodies("getTagProperties") == [{"tags": PLANT_TAGS}]


def test_search_all_views(server: MockCanary):
    assert search_names(make_source(server)) == [*PLANT_TAGS, "Other.View.Pressure"]


def test_search_text(server: MockCanary):
    source = make_source(server, path="Plant", search="Area2")
    assert search_names(source) == [tag for tag in PLANT_TAGS if "Area2" in tag]
    assert server.bodies("browseTags")[0]["search"] == "Area2"


def test_search_diagnostics(server: MockCanary):
    source = make_source(server, path="Plant.{Diagnostics}")
    assert search_names(source) == ["Plant.{Diagnostics}.Sys.Memory Physical"]


@pytest.mark.parametrize("cycle", [1, 2])
def test_search_repeated_continuation(server: MockCanary, cycle: int):
    server.continuation_cycle = cycle
    with pytest.raises(canary.CanaryError, match="continuation twice"):
        search_names(make_source(server))
    assert len(server.bodies("browseTags")) == cycle + 1


def test_search_reads_properties_in_batches(server: MockCanary):
    server.extra_tags = [f"Plant.Bulk.Tag{index:03}" for index in range(250)]
    server.browse_page_size = 10000
    metadata = list(make_source(server, path="Plant").search(SeriesSearch("Canary")))

    assert len(metadata) == len(PLANT_TAGS) + 250
    assert metadata[-1].get_field(fields.Description) == "Plant.Bulk.Tag249"
    assert [len(body["tags"]) for body in server.bodies("getTagProperties")] == [
        100,
        100,
        60,
    ]


def test_search_without_properties(
    server: MockCanary, caplog: pytest.LogCaptureFixture
):
    server.extra_tags = [f"Plant.Bulk.Tag{index:03}" for index in range(250)]
    server.failing_properties = {"Plant.Bulk.Tag150"}
    server.browse_page_size = 10000
    metadata = list(make_source(server, path="Plant").search(SeriesSearch("Canary")))

    descriptions = [item.get_field(fields.Description) for item in metadata]
    assert descriptions[99] == "Plant.Bulk.Tag089"
    assert descriptions[100:200] == [""] * 100
    assert descriptions[200] == "Plant.Bulk.Tag190"
    assert "Properties of 100 Canary tags are not available" in caplog.text
    assert "Properties unavailable" in caplog.text


@pytest.mark.parametrize("status", ["ClientConnectionUnavailable", "BadUserToken"])
def test_search_properties_status_error(server: MockCanary, status: str):
    server.failing_properties = {"Plant.Area1.Flow"}
    server.properties_status = status
    with pytest.raises(canary.CanaryStatusError, match=status):
        list(make_source(server).search(SeriesSearch("Canary")))


def test_search_server_error(server: MockCanary):
    server.http_errors = {"browseTags": 503}
    with pytest.raises(canary.CanaryError, match="503"):
        search_names(make_source(server))


def test_get_metadata(server: MockCanary):
    metadata = make_source(server).get_metadata(selector("Plant.Area2.Level"))

    assert metadata.series == selector("Plant.Area2.Level")
    assert metadata.get_field(fields.Description) == "Tank level"
    assert metadata.get_field(fields.Unit) == "m"
    assert metadata.get_field(fields.LimitLowFunctional) is None
    assert metadata.get_field(fields.LimitHighFunctional) == 4.5
    assert metadata.get_field(fields.LimitLowPhysical) is None
    assert metadata.get_field(fields.LimitHighPhysical) is None
    assert server.bodies("getTagProperties") == [{"tags": ["Plant.Area2.Level"]}]


def test_get_metadata_eng_units_and_scale(server: MockCanary):
    metadata = make_source(server).get_metadata(selector("Other.View.Pressure"))

    assert metadata.get_field(fields.Unit) == "bar"
    assert metadata.get_field(fields.LimitLowFunctional) == 0.0
    assert metadata.get_field(fields.LimitHighFunctional) is None
    assert metadata.get_field_by_name("Sample Interval") is None


def test_tag_properties(server: MockCanary):
    source = make_source(
        server, tag_properties=["Sample Interval", "Default High Scale", "Missing"]
    )
    metadata = source.get_metadata(selector("Other.View.Pressure"))

    assert metadata.get_field_by_name("Sample Interval") == "1000"
    assert metadata.get_field_by_name("Default High Scale") == "n/a"
    assert metadata.get_field_by_name("Missing") is None

    found = {
        item.series.tags["series name"]: item
        for item in source.search(SeriesSearch("Canary"))
    }
    assert found["Other.View.Pressure"].get_field_by_name("Sample Interval") == "1000"
    assert found["Plant.Area1.Flow"].get_field_by_name("Default High Scale") == "150"
    assert found["Plant.Area1.Flow"].get_field_by_name("Sample Interval") is None


@pytest.mark.parametrize(
    "name", ["description", "unit", "functional lower limit", "limitHighFunctional"]
)
def test_tag_properties_cannot_set_metadata_fields(name: str):
    with pytest.raises(InvalidSourceException, match=f'"{name}"'):
        canary.from_config(
            {"type": "canary", "url": "https://canary:55236"}
            | {"tag_properties": ["Sample Interval", name]},
            QualityMapper(),
        )


@pytest.mark.parametrize("tag_properties", ["Sample Interval", ["Units", 1], {}])
def test_tag_properties_must_be_a_list_of_names(tag_properties: Any):
    with pytest.raises(InvalidSourceException, match="tag_properties"):
        canary.from_config(
            {"type": "canary", "url": "https://canary:55236"}
            | {"tag_properties": tag_properties},
            QualityMapper(),
        )


@pytest.mark.parametrize(
    ("properties", "limits"),
    [
        ({}, (None, None)),
        ({"Low Limit": "-5", "High Limit": "120"}, (-5.0, 120.0)),
        ({"Low Limit": " 1.5 ", "High Limit": 3}, (1.5, 3.0)),
        (
            {"High Limit": "4.5", "Default Low Scale": "0", "Default High Scale": "10"},
            (None, 4.5),
        ),
        ({"Default Low Scale": "0", "Default High Scale": "150"}, (0.0, 150.0)),
        (
            {"Low Limit": "n/a", "Default Low Scale": "0", "Default High Scale": "150"},
            (0.0, 150.0),
        ),
        (
            {"Low Limit": True, "High Limit": "nan", "Default High Scale": "inf"},
            (None, None),
        ),
    ],
)
def test_get_functional_limits(
    properties: dict[str, Any], limits: tuple[float | None, float | None]
):
    assert canary._get_functional_limits(properties) == limits


@pytest.mark.parametrize(
    ("properties", "description"),
    [
        ({"plant.area2.level": {"Description": "Tank level"}}, "Tank level"),
        ({"Plant.Area2.Level": None}, ""),
        ({"Plant.Area2.Level": "Tank level"}, ""),
        ({}, ""),
        (None, ""),
    ],
)
def test_get_metadata_properties(server: MockCanary, properties: Any, description: str):
    server.properties_reply = {
        "statusCode": "Good",
        "errors": [],
        "properties": properties,
    }
    metadata = make_source(server).get_metadata(selector("Plant.Area2.Level"))
    assert metadata.get_field(fields.Description) == description


def test_get_metadata_invalid_properties(server: MockCanary):
    server.properties_reply = {
        "statusCode": "Good",
        "errors": [],
        "properties": ["Plant.Area2.Level"],
    }
    with pytest.raises(canary.CanaryError, match="invalid properties"):
        make_source(server).get_metadata(selector("Plant.Area2.Level"))


@pytest.mark.parametrize(
    ("status", "description"),
    [("Errors", ""), ("ClientConnectionUnavailable", None)],
)
def test_get_metadata_properties_status(
    server: MockCanary, status: str, description: str | None
):
    server.failing_properties = {"Plant.Area2.Level"}
    server.properties_status = status
    source = make_source(server)
    if description is None:
        with pytest.raises(canary.CanaryStatusError, match=status):
            source.get_metadata(selector("Plant.Area2.Level"))
        return
    metadata = source.get_metadata(selector("Plant.Area2.Level"))
    assert metadata.get_field(fields.Description) == description


def test_get_metadata_unknown_tag(server: MockCanary):
    metadata = make_source(server).get_metadata(selector("Plant.Area9.Unknown"))

    assert metadata.series == selector("Plant.Area9.Unknown")
    assert metadata.get_field(fields.Description) == ""
    assert metadata.get_field(fields.Unit) == ""


def test_get_metadata_without_series_name(server: MockCanary):
    with pytest.raises(DataNotFoundException, match="series name"):
        make_source(server).get_metadata(SeriesSelector("Canary", {"tag": "x"}))


@pytest.mark.parametrize(
    ("properties", "value"),
    [
        ({"Units": "bar"}, "bar"),
        ({"Units": " bar "}, "bar"),
        ({"Units": " ", "Engineering Units": "m"}, "m"),
        ({"Engineering Units": "m"}, "m"),
        ({"Units": 5}, "5"),
        ({"Units": 1.5}, "1.5"),
        ({"Units": True, "Engineering Units": "m"}, "m"),
        ({"Units": None}, None),
        ({}, None),
    ],
)
def test_get_property(properties: dict[str, Any], value: str | None):
    assert canary._get_property(properties, ["Units", "Engineering Units"]) == value


def test_get_data(server: MockCanary):
    end = START + timedelta(hours=1)
    table = make_source(server).get_data(
        selector("Plant.Area1.Temperature"), START, end
    )

    assert table.column_names == ["ts", "value", "quality"]
    assert table.schema.field("ts").type == pa.timestamp("us", "UTC")
    assert table["ts"].to_pylist() == [
        START + timedelta(seconds=seconds) for seconds in range(0, 3600, 10)
    ]
    assert table["value"].to_pylist() == [
        value_at(START_SECONDS + seconds, 10) for seconds in range(0, 3600, 10)
    ]
    assert set(table["quality"].to_pylist()) == {192}
    assert quality.get_mapping(table) == canary.QUALITY_MAPPING

    assert server.bodies("getTagData2") == [
        {
            "tags": ["Plant.Area1.Temperature"],
            "startTime": "2026-12-01T00:00:00.000000Z",
            "endTime": "2026-12-01T01:00:00.000000Z",
            "includeQuality": True,
            "includeBounds": False,
            "maxSize": 100000,
        }
    ]


def test_get_data_pages(server: MockCanary):
    table = make_source(server).get_data(
        selector("Plant.Area1.Temperature"), START, START + timedelta(days=1)
    )

    assert len(table) == 8640
    assert table["ts"].to_pylist()[-1] == START + timedelta(days=1, seconds=-10)
    bodies = server.bodies("getTagData2")
    assert [body.get("continuation") for body in bodies] == [
        None,
        *[[str(index * 1000)] for index in range(1, 9)],
    ]


def test_get_data_quality(server: MockCanary):
    table = make_source(server).get_data(
        selector("Plant.Area2.Level"), START, START + timedelta(hours=2)
    )

    minutes = [*range(100), *range(110, 120)]
    rows = {
        (row["ts"] - START) // timedelta(minutes=1): (row["value"], row["quality"])
        for row in table.to_pylist()
    }
    assert sorted(rows) == sorted([*minutes, 100])
    assert rows[0] == (value_at(START_SECONDS, 60), 192)
    assert rows[50] == (0.0, 0)
    assert rows[100] == (None, -32768)
    simplified = dict(
        zip(
            table["ts"].to_pylist(),
            quality.simplify(table)["quality"].to_pylist(),
            strict=True,
        )
    )
    assert simplified[START] == quality.Quality.GOOD.value
    assert simplified[START + timedelta(minutes=50)] == quality.Quality.BAD.value
    assert simplified[START + timedelta(minutes=100)] == quality.Quality.BAD.value


@pytest.mark.parametrize(
    ("code", "good"),
    [
        (0x00C0, True),
        (0x00FF, True),
        (0x40C0, True),
        (0x20C0, True),
        (0x10C0, True),
        (0x7FFF, True),
        (0x0000, False),
        (0x0040, False),
        (0x00BF, False),
        (0x0100, False),
        (0x4040, False),
        (0x8000, False),
        (0x80C0, False),
        (0xE000, False),
        (0xFFFF, False),
    ],
)
def test_quality_mapping(code: int, good: bool):
    parser = canary._PointParser(START, START + timedelta(seconds=1))
    point = parser.parse({"t": to_canary_time(START), "v": 1.0, "q": code})
    assert point is not None
    table = quality.set_mapping(
        pa.table({"quality": pa.array([point.quality], pa.int16())}),
        canary.QUALITY_MAPPING,
    )
    expected = quality.Quality.GOOD if good else quality.Quality.BAD
    assert quality.simplify(table)["quality"].to_pylist() == [expected.value]


def test_get_data_booleans(server: MockCanary):
    table = make_source(server).get_data(
        selector("Plant.Area1.Pump.Running"), START, START + timedelta(hours=4)
    )
    assert table["value"].to_pylist() == [1.0, 0.0, 1.0, 0.0]


def test_get_data_numeric_strings(server: MockCanary):
    table = make_source(server).get_data(
        selector("Plant.Area1.Setpoint"), START, START + timedelta(hours=2)
    )
    hour = START_SECONDS // 3600
    assert table["value"].to_pylist() == [hour % 97 + 0.5, (hour + 1) % 97 + 0.5]


def test_get_data_strings(server: MockCanary, caplog: pytest.LogCaptureFixture):
    table = make_source(server).get_data(
        selector("Plant.Area1.Batch.Name"), START, START + timedelta(hours=2)
    )
    assert len(table) == 0
    assert (
        'Skipped 4 values of Canary tag "Plant.Area1.Batch.Name" that are not numeric'
        in caplog.text
    )


def test_get_data_invalid_values(server: MockCanary, caplog: pytest.LogCaptureFixture):
    table = make_source(server).get_data(
        selector("Plant.Area2.Odd"), START, START + timedelta(minutes=1)
    )

    assert [
        (
            (row["ts"] - START).total_seconds(),
            row["value"],
            row["quality"],
        )
        for row in table.to_pylist()
    ] == [
        (0, 1.0, 192),
        (6, 6.0, None),
        (7, 7.0, None),
        (8, 8.0, None),
        (9, 9.0, None),
        (10, 10.0, None),
        (11, None, -32768),
    ]
    assert "Skipped 4 values" in caplog.text
    assert "without a valid timestamp" in caplog.text
    assert "Skipped 1 values" in caplog.text
    assert "Returned 3 qualities" in caplog.text


def test_get_data_no_data(server: MockCanary):
    table = make_source(server).get_data(
        selector("Plant.Area2.Empty"), START, START + timedelta(days=1)
    )
    assert len(table) == 0
    assert table.schema.types == [
        pa.timestamp("us", "UTC"),
        pa.float64(),
        pa.int16(),
    ]


@pytest.mark.parametrize(
    ("data", "values"),
    [
        (None, []),
        ({}, []),
        ({"Plant.Area1.Temperature": None}, []),
        ({"Plant.Area1.Temperature": []}, []),
        ({"Other.Tag": None}, []),
        ({"plant.area1.temperature": [[to_canary_time(START), 1.5, 192]]}, [1.5]),
    ],
)
def test_get_data_tag_entry(server: MockCanary, data: Any, values: list[float]):
    server.data_replies["Plant.Area1.Temperature"] = {
        "statusCode": "Good",
        "errors": [],
        "data": data,
        "continuation": None,
    }
    table = make_source(server).get_data(
        selector("Plant.Area1.Temperature"), START, START + timedelta(days=1)
    )
    assert table["value"].to_pylist() == values


@pytest.mark.parametrize(
    "data",
    [
        ["Plant.Area1.Temperature"],
        {"Plant.Area1.Temperature": "1.5"},
        {"Plant.Area1.Temperature": {"t": to_canary_time(START), "v": 1.5}},
    ],
)
def test_get_data_invalid_data(server: MockCanary, data: Any):
    server.data_replies["Plant.Area1.Temperature"] = {
        "statusCode": "Good",
        "errors": [],
        "data": data,
        "continuation": None,
    }
    with pytest.raises(canary.CanaryError, match="invalid data"):
        make_source(server).get_data(
            selector("Plant.Area1.Temperature"), START, START + timedelta(days=1)
        )


@pytest.mark.parametrize("cycle", [1, 2])
def test_get_data_repeated_continuation(server: MockCanary, cycle: int):
    server.continuation_cycle = cycle
    with pytest.raises(canary.CanaryError, match="continuation twice"):
        make_source(server).get_data(
            selector("Plant.Area1.Temperature"), START, START + timedelta(days=1)
        )
    assert len(server.bodies("getTagData2")) == cycle + 1


def test_get_data_unknown_tag(server: MockCanary):
    with pytest.raises(canary.CanaryStatusError, match="does not exist"):
        make_source(server).get_data(
            selector("Plant.Area9.Unknown"), START, START + timedelta(days=1)
        )


def test_get_data_server_error(server: MockCanary):
    with pytest.raises(canary.CanaryError, match="500"):
        make_source(server).get_data(
            selector("Plant.Area2.Flaky"), START, START + timedelta(days=1)
        )


@pytest.mark.parametrize("end", [START, START - timedelta(hours=1)])
def test_get_data_empty_range(server: MockCanary, end: datetime):
    table = make_source(server).get_data(
        selector("Plant.Area1.Temperature"), START, end
    )
    assert len(table) == 0
    assert server.requests == []


def test_get_data_naive_dates_are_utc(server: MockCanary):
    table = make_source(server).get_data(
        selector("Plant.Area1.Temperature"),
        START.replace(tzinfo=None),
        START.replace(tzinfo=None) + timedelta(minutes=1),
    )
    assert table["ts"].to_pylist()[0] == START
    assert server.bodies("getTagData2")[0]["startTime"] == (
        "2026-12-01T00:00:00.000000Z"
    )


def test_get_data_without_series_name(server: MockCanary):
    with pytest.raises(DataNotFoundException, match="series name"):
        make_source(server).get_data(
            SeriesSelector("Canary", {"tag": "x"}), START, START + timedelta(days=1)
        )


def test_kukur_source_splits_queries(server: MockCanary):
    source = make_kukur_source(server, data_query_interval_seconds=3600)
    table = source.get_data(
        selector("Plant.Area1.Temperature"), START, START + timedelta(days=1)
    )

    timestamps = table["ts"].to_pylist()
    assert len(timestamps) == 8640
    assert len(set(timestamps)) == 8640
    assert len(server.bodies("getTagData2")) == 24
    assert quality.get_mapping(table) == canary.QUALITY_MAPPING


def test_kukur_source_quality_mapping(server: MockCanary):
    config = {"type": "canary", "url": server.url, "api_token": TOKEN}
    source = SourceFactory(
        {
            "source": {"Canary": config | {"quality_mapping": "canary"}},
            "quality_mapping": {"canary": {"GOOD": [192]}},
        }
    ).get_source("Canary")
    table = source.get_data(
        selector("Plant.Area2.Level"), START, START + timedelta(hours=1)
    )
    assert quality.get_mapping(table) == {"GOOD": [192]}


def test_kukur_source_display_quality_mapping(server: MockCanary):
    config = {"type": "canary", "url": server.url, "api_token": TOKEN}
    source = SourceFactory(
        {
            "source": {"Canary": config | {"quality_mapping": "canary"}},
            "quality_mapping": {"canary": {"display": {"Modified": [16576]}}},
        }
    ).get_source("Canary")
    table = source.get_data(
        selector("Plant.Area2.Level"), START, START + timedelta(hours=1)
    )
    assert quality.get_mapping(table) == canary.QUALITY_MAPPING | {
        "display": {"Modified": [16576]}
    }
    assert quality.simplify(table)["quality"].to_pylist()[0] == (
        quality.Quality.GOOD.value
    )


def test_kukur_source_retries_server_errors(server: MockCanary):
    source = make_kukur_source(server, query_retry_count=1, query_retry_delay=0)
    with pytest.raises(canary.CanaryError, match="500"):
        source.get_data(selector("Plant.Area2.Flaky"), START, START + timedelta(days=1))
    assert len(server.bodies("getTagData2")) == 2


def test_get_plot_data_short_range_returns_raw_data(server: MockCanary):
    source = make_source(server)
    end = START + timedelta(days=1)
    table = source.get_plot_data(selector("Plant.Area1.Temperature"), START, end, 10)

    assert all("aggregateName" not in body for body in server.bodies("getTagData2"))
    assert table == source.get_data(selector("Plant.Area1.Temperature"), START, end)


def test_get_plot_data(server: MockCanary):
    end = START + timedelta(days=2)
    table = make_kukur_source(server).get_plot_data(
        selector("Plant.Area1.Temperature"), START, end, 48
    )

    raw = {
        START + timedelta(seconds=seconds): value_at(START_SECONDS + seconds, 10)
        for seconds in range(0, 2 * 86400, 10)
    }
    expected = set()
    for hour in range(48):
        hour_start = START + timedelta(hours=hour)
        points = [
            (ts, value)
            for ts, value in raw.items()
            if hour_start <= ts < hour_start + timedelta(hours=1)
        ]
        expected.add(min(points, key=lambda point: point[1])[0])
        expected.add(max(points, key=lambda point: point[1])[0])
    assert table["ts"].to_pylist() == sorted(expected)
    assert table["value"].to_pylist() == [raw[ts] for ts in sorted(expected)]
    assert set(table["quality"].to_pylist()) == {192}
    assert quality.get_mapping(table) == canary.QUALITY_MAPPING

    bodies = server.bodies("getTagData2")
    assert [body["aggregateName"] for body in bodies] == [MINIMUM, MAXIMUM]
    assert bodies[0] == {
        "tags": ["Plant.Area1.Temperature"],
        "startTime": "2026-12-01T00:00:00.000000Z",
        "endTime": "2026-12-03T00:00:00.000000Z",
        "includeQuality": True,
        "includeBounds": False,
        "maxSize": 100000,
        "aggregateName": MINIMUM,
        "aggregateInterval": "01:00:00",
    }


def test_get_plot_data_removes_duplicates(server: MockCanary):
    end = START + timedelta(days=2)
    table = make_source(server).get_plot_data(
        selector("Plant.Area1.Flow"), START, end, 48
    )

    assert table["ts"].to_pylist() == [
        START + timedelta(hours=hour) for hour in range(48)
    ]


def test_get_plot_data_skips_intervals_without_data(server: MockCanary):
    end = START + timedelta(days=2)
    table = make_source(server).get_plot_data(
        selector("Plant.Area2.Level"), START, end, 576
    )

    assert len(table) > 0
    assert None not in table["value"].to_pylist()
    assert set(table["quality"].to_pylist()) == {192}
    timestamps = table["ts"].to_pylist()
    assert timestamps == sorted(set(timestamps))


def test_get_plot_data_in_chunks(server: MockCanary):
    end = START + timedelta(days=365)
    table = make_source(server).get_plot_data(
        selector("Plant.Area1.Flow"), START, end, 200
    )

    bodies = server.bodies("getTagData2")
    assert len(bodies) == 26
    assert {body["aggregateInterval"] for body in bodies} == {"1.19:48:00"}
    assert [body["aggregateName"] for body in bodies] == [MINIMUM, MAXIMUM] * 13
    chunks = [
        (
            datetime.fromisoformat(body["startTime"]),
            datetime.fromisoformat(body["endTime"]),
        )
        for body in bodies[::2]
    ]
    assert chunks[0][0] == START
    assert chunks[-1][1] == end
    for (_, chunk_end), (next_start, _) in itertools.pairwise(chunks):
        assert chunk_end == next_start
    for chunk_start, chunk_end in chunks[:-1]:
        assert chunk_end - chunk_start == timedelta(seconds=157680 * 16)
    timestamps = table["ts"].to_pylist()
    assert timestamps == sorted(set(timestamps))
    assert None not in table["value"].to_pylist()


@pytest.mark.parametrize(("hours", "aggregates"), [(1, False), (2, True)])
def test_plot_raw_max_seconds(server: MockCanary, hours: int, aggregates: bool):
    make_source(server, plot_raw_max_seconds=3600).get_plot_data(
        selector("Plant.Area1.Flow"), START, START + timedelta(hours=hours), 2
    )
    assert all(
        ("aggregateName" in body) == aggregates for body in server.bodies("getTagData2")
    )


@pytest.mark.parametrize(
    ("tag", "rows"), [("Plant.Area2.NoLicense", 48), ("Plant.Area1.Batch.Name", 0)]
)
def test_get_plot_data_falls_back_to_raw_data(
    server: MockCanary, caplog: pytest.LogCaptureFixture, tag: str, rows: int
):
    caplog.set_level(logging.INFO)
    end = START + timedelta(days=2)
    table = make_source(server).get_plot_data(selector(tag), START, end, 48)

    assert len(table) == rows
    assert [body.get("aggregateName") for body in server.bodies("getTagData2")] == [
        MINIMUM,
        None,
    ]
    assert f'Plotting raw values of Canary tag "{tag}"' in caplog.text


@pytest.mark.parametrize(
    "status", ["BadUserToken", "ClientConnectionUnavailable", "Unexpected"]
)
def test_get_plot_data_status_error(server: MockCanary, status: str):
    server.aggregate_status = status
    source = make_kukur_source(server, query_retry_count=1, query_retry_delay=0)
    with pytest.raises(canary.CanaryStatusError, match=status):
        source.get_plot_data(
            selector("Plant.Area1.Temperature"), START, START + timedelta(days=2), 48
        )
    assert [body.get("aggregateName") for body in server.bodies("getTagData2")] == [
        MINIMUM,
        MINIMUM,
    ]


def test_get_plot_data_server_error(server: MockCanary):
    with pytest.raises(canary.CanaryError, match="500"):
        make_source(server).get_plot_data(
            selector("Plant.Area2.Flaky"), START, START + timedelta(days=2), 48
        )
    assert len(server.bodies("getTagData2")) == 1


@pytest.mark.parametrize(
    ("seconds", "timespan"),
    [
        (1, "00:00:01"),
        (59, "00:00:59"),
        (3600, "01:00:00"),
        (86399, "23:59:59"),
        (86400, "1.00:00:00"),
        (157680, "1.19:48:00"),
        (31 * 86400, "31.00:00:00"),
    ],
)
def test_to_timespan(seconds: int, timespan: str):
    assert canary._to_timespan(seconds) == timespan


@pytest.mark.parametrize(
    ("continuation", "is_last_page"),
    [
        (None, True),
        ("", True),
        ([], True),
        ([None, ""], True),
        ("next", False),
        (["next"], False),
        (["", "next"], False),
        ({"next": 1}, False),
    ],
)
def test_is_last_page(continuation: Any, is_last_page: bool):
    assert canary._is_last_page(continuation) == is_last_page


def test_proxy(server: MockCanary, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9")
    source = make_source(
        server, url="http://canary.example.org:55235", proxy=server.url
    )
    source.get_metadata(selector("Plant.Area1.Temperature"))

    (request,) = server.requests
    assert request["proxied"]
    assert request["host"] == "canary.example.org:55235"


def make_certificate(directory: Path) -> tuple[Path, Path]:
    x509 = pytest.importorskip("cryptography.x509")
    from cryptography.hazmat.primitives import hashes, serialization  # noqa: PLC0415
    from cryptography.hazmat.primitives.asymmetric import ec  # noqa: PLC0415
    from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID  # noqa: PLC0415

    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Canary Views")])
    now = datetime.now(tz=UTC)
    certificate = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(days=1))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(
            x509.SubjectAlternativeName(
                [x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]
            ),
            critical=False,
        )
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=True,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=True,
                crl_sign=False,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
        .add_extension(
            x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False
        )
        .add_extension(
            x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False
        )
        .add_extension(
            x509.AuthorityKeyIdentifier.from_issuer_public_key(key.public_key()),
            critical=False,
        )
        .sign(key, hashes.SHA256())
    )
    certificate_path = directory / "canary.pem"
    certificate_path.write_bytes(certificate.public_bytes(serialization.Encoding.PEM))
    key_path = directory / "canary.key"
    key_path.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    return certificate_path, key_path


@pytest.fixture
def tls_server(tmp_path: Path) -> Generator[tuple[MockCanary, Path], None, None]:
    certificate_path, key_path = make_certificate(tmp_path)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(certificate_path, key_path)
    mock = MockCanary(context)
    mock.start()
    yield mock, certificate_path
    mock.stop()


def test_tls_certificate_is_verified(tls_server: tuple[MockCanary, Path]):
    server, _ = tls_server
    with pytest.raises(requests.exceptions.SSLError):
        make_source(server).get_metadata(selector("Plant.Area1.Temperature"))


def test_tls_ca_certificate(
    tls_server: tuple[MockCanary, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
):
    server, certificate_path = tls_server
    (tmp_path / "other").mkdir()
    other_certificate_path, _ = make_certificate(tmp_path / "other")
    monkeypatch.setenv("REQUESTS_CA_BUNDLE", str(other_certificate_path))
    metadata = make_source(server, ca_certificate=str(certificate_path)).get_metadata(
        selector("Plant.Area1.Temperature")
    )
    assert metadata.get_field(fields.Description) == "Reactor temperature"


@pytest.mark.filterwarnings("ignore::urllib3.exceptions.InsecureRequestWarning")
def test_tls_without_verification(tls_server: tuple[MockCanary, Path]):
    server, _ = tls_server
    metadata = make_source(server, verify_ssl=False).get_metadata(
        selector("Plant.Area1.Temperature")
    )
    assert metadata.get_field(fields.Description) == "Reactor temperature"
