"""Unit tests for the series set simulator source."""

# SPDX-FileCopyrightText: 2026 Timeseer.AI
# SPDX-License-Identifier: Apache-2.0

from datetime import UTC, datetime, timedelta
from pathlib import Path

import numpy as np
import pyarrow as pa
import yaml
from pytest import raises

from kukur import Metadata, SeriesSearch
from kukur.exceptions import InvalidSourceException
from kukur.metadata import fields
from kukur.source.series_set_simulator import from_config
from kukur.source.series_set_simulator.series_set_simulator import (
    SeriesSetSimulatorSource,
)

START_DATE = datetime(2026, 9, 1, tzinfo=UTC)
END_DATE = START_DATE + timedelta(days=30)


def _make_source(tmp_path: Path, **overrides) -> SeriesSetSimulatorSource:
    config = {
        "seed": 42,
        "seriesSets": 3,
        "seriesPerSet": 4,
        "samplingInterval": {"intervalSecondsMin": 10, "intervalSecondsMax": 300},
        "controlAttribute": "active",
    }
    config.update(overrides)
    path = tmp_path / "simulator.yml"
    path.write_text(yaml.safe_dump(config), encoding="utf-8")
    return from_config({"path": str(path)})


def _series(source: SeriesSetSimulatorSource) -> list[Metadata]:
    return list(source.search(SeriesSearch("simulator")))


def _intervals(table: pa.Table) -> np.ndarray:
    return np.diff(table["ts"].cast(pa.int64()).to_numpy()) / 1e6


def test_search_yields_one_control_series_per_set(tmp_path: Path):
    series = _series(_make_source(tmp_path))
    assert len(series) == 3 * (4 + 1)
    elements = {metadata.series.tags["plant"] for metadata in series}
    assert elements == {"Plant 1", "Plant 2", "Plant 3"}
    for element in elements:
        attributes = [
            metadata.series.tags["series name"]
            for metadata in series
            if metadata.series.tags["plant"] == element
        ]
        assert attributes == [
            "active",
            "Sensor 1",
            "Sensor 2",
            "Sensor 3",
            "Sensor 4",
        ]
    for metadata in series:
        assert metadata.series.field == "value"


def test_every_series_has_a_web_id_like_pi_af(tmp_path: Path):
    series = _series(_make_source(tmp_path))
    web_ids = [metadata.series.tags["__id__"] for metadata in series]
    assert len(set(web_ids)) == len(series)
    assert all(len(web_id) == 161 for web_id in web_ids)
    assert web_ids == [
        metadata.series.tags["__id__"] for metadata in _series(_make_source(tmp_path))
    ]


def test_control_attribute_defaults_to_active(tmp_path: Path):
    config_path = tmp_path / "simulator.yml"
    config_path.write_text(
        yaml.safe_dump(
            {
                "seriesSets": 1,
                "seriesPerSet": 1,
                "samplingInterval": {
                    "intervalSecondsMin": 60,
                    "intervalSecondsMax": 60,
                },
            }
        ),
        encoding="utf-8",
    )
    series = _series(from_config({"path": str(config_path)}))
    assert [metadata.series.tags["series name"] for metadata in series] == [
        "active",
        "Sensor 1",
    ]


def test_same_configuration_generates_same_data(tmp_path: Path):
    first = _make_source(tmp_path)
    second = _make_source(tmp_path)
    for metadata in _series(first):
        assert first.get_data(metadata.series, START_DATE, END_DATE).equals(
            second.get_data(metadata.series, START_DATE, END_DATE)
        )


def test_seed_changes_data(tmp_path: Path):
    first = _make_source(tmp_path)
    selector = _series(first)[1].series
    data = first.get_data(selector, START_DATE, END_DATE)
    other = _make_source(tmp_path, seed=43).get_data(selector, START_DATE, END_DATE)
    assert not data.equals(other)


def test_split_queries_concatenate_to_full_query(tmp_path: Path):
    source = _make_source(tmp_path)
    midnight = START_DATE + timedelta(days=3)
    noon = START_DATE + timedelta(days=5, hours=12, seconds=7)
    for metadata in _series(source):
        full = source.get_data(metadata.series, START_DATE, END_DATE)
        parts = pa.concat_tables(
            [
                source.get_data(metadata.series, START_DATE, midnight),
                source.get_data(metadata.series, midnight, noon),
                source.get_data(metadata.series, noon, END_DATE),
            ]
        )
        assert parts.equals(full)


def test_data_is_within_the_half_open_window(tmp_path: Path):
    source = _make_source(tmp_path)
    selector = _series(source)[0].series
    data = source.get_data(selector, START_DATE, END_DATE)
    timestamps = data["ts"].to_pylist()
    assert timestamps[0] >= START_DATE
    assert timestamps[-1] < END_DATE
    assert np.all(_intervals(data) > 0)


NO_GAPS = {"perDay": 0, "elementOutages": {"perDay": 0}}


def test_median_interval_within_sampling_interval(tmp_path: Path):
    source = _make_source(tmp_path, gaps=NO_GAPS)
    for metadata in _series(source):
        median = np.median(
            _intervals(source.get_data(metadata.series, START_DATE, END_DATE))
        )
        assert 10 <= median <= 300


def test_regular_sampling_without_gaps(tmp_path: Path):
    source = _make_source(tmp_path, gaps=NO_GAPS)
    for metadata in _series(source):
        intervals = _intervals(source.get_data(metadata.series, START_DATE, END_DATE))
        assert intervals.max() - intervals.min() <= 2e-6


def _gap_statistics(source: SeriesSetSimulatorSource) -> tuple[int, float]:
    count = 0
    duration = 0.0
    for metadata in _series(source):
        intervals = _intervals(source.get_data(metadata.series, START_DATE, END_DATE))
        gaps = intervals[intervals > 2 * np.median(intervals)]
        count += len(gaps)
        duration += gaps.sum()
    return count, duration


def test_gaps_grow_with_their_rate_and_length(tmp_path: Path):
    low_count, low_duration = _gap_statistics(
        _make_source(tmp_path, gaps={"perDay": 0.3, "elementOutages": {"perDay": 0}})
    )
    high_count, high_duration = _gap_statistics(
        _make_source(
            tmp_path,
            gaps={
                "perDay": 1,
                "length": {"medianMinutes": 120},
                "elementOutages": {"perDay": 0},
            },
        )
    )
    assert 0 < low_count < high_count
    assert low_duration < high_duration


def test_gaps_by_default(tmp_path: Path):
    count, _ = _gap_statistics(_make_source(tmp_path))
    assert count > 0


def test_severity_is_ignored(tmp_path: Path):
    source = _make_source(tmp_path)
    old = _make_source(tmp_path, severity=0.8)
    for metadata in _series(source):
        assert old.get_data(metadata.series, START_DATE, END_DATE).equals(
            source.get_data(metadata.series, START_DATE, END_DATE)
        )


def test_control_series_has_two_levels(tmp_path: Path):
    source = _make_source(tmp_path, gaps=NO_GAPS)
    selector = _series(source)[0].series
    values = source.get_data(selector, START_DATE, END_DATE)["value"].to_numpy()
    low = np.abs(values) < 10
    high = np.abs(values - 50) < 10
    assert np.all(low | high)
    assert low.any()
    assert high.any()


def test_value_series_use_every_function(tmp_path: Path):
    source = _make_source(tmp_path, seriesSets=5, seriesPerSet=10)
    descriptions = [
        metadata.get_field(fields.Description)
        for metadata in _series(source)
        if metadata.series.tags["series name"] != "active"
    ]
    functions = {
        description.rsplit("(", 1)[1].rstrip(")") for description in descriptions
    }
    assert functions == {"white noise", "drift", "sine"}


def test_minimum_interval_above_maximum_is_invalid(tmp_path: Path):
    with raises(InvalidSourceException):
        _make_source(
            tmp_path,
            samplingInterval={"intervalSecondsMin": 60, "intervalSecondsMax": 10},
        )


GAP_MODEL = {
    "perDay": 0.5,
    "seriesSkew": 0.5,
    "length": {"medianMinutes": 120, "spread": 1.5, "maxDays": 3},
    "elementOutages": {
        "perDay": 0.2,
        "seriesShare": 0.5,
        "length": {"medianMinutes": 600, "spread": 1, "maxDays": 4},
    },
}
RECORDING = {"resolution": 0.05, "maxIntervalSeconds": 600}


def _make_modelled_source(tmp_path: Path, **overrides) -> SeriesSetSimulatorSource:
    config = {"gaps": GAP_MODEL, "recording": RECORDING}
    config.update(overrides)
    return _make_source(
        tmp_path, **{key: value for key, value in config.items() if value is not None}
    )


def _gaps_longer_than(table: pa.Table, seconds: float) -> list[tuple[int, int]]:
    timestamps = table["ts"].cast(pa.int64()).to_numpy()
    long = np.nonzero(np.diff(timestamps) > seconds * 1e6)[0]
    return [(int(timestamps[i]), int(timestamps[i + 1])) for i in long]


def test_split_queries_concatenate_with_gap_and_recording_models(tmp_path: Path):
    source = _make_modelled_source(tmp_path)
    cuts = [
        START_DATE,
        START_DATE + timedelta(days=2, hours=5, seconds=3),
        START_DATE + timedelta(days=9),
        START_DATE + timedelta(days=17, minutes=41),
        END_DATE,
    ]
    for metadata in _series(source):
        full = source.get_data(metadata.series, START_DATE, END_DATE)
        parts = pa.concat_tables(
            [
                source.get_data(metadata.series, start, end)
                for start, end in zip(cuts, cuts[1:], strict=False)
            ]
        )
        assert parts.equals(full)


def test_gaps_that_start_before_a_query_reach_into_it(tmp_path: Path):
    source = _make_modelled_source(
        tmp_path,
        gaps={
            "perDay": 0.2,
            "length": {"medianMinutes": 4320, "spread": 0, "maxDays": 5},
        },
    )
    for metadata in _series(source):
        full = source.get_data(metadata.series, START_DATE, END_DATE)
        for gap_start, gap_end in _gaps_longer_than(full, 86400):
            inside = datetime.fromtimestamp((gap_start + gap_end) / 2e6, tz=UTC)
            later = source.get_data(metadata.series, inside, END_DATE)
            assert later["ts"].cast(pa.int64())[0].as_py() == gap_end


def test_gap_lengths_follow_the_median_and_cap(tmp_path: Path):
    source = _make_modelled_source(
        tmp_path,
        gaps={
            "perDay": 0.05,
            "length": {"medianMinutes": 4320, "spread": 0, "maxDays": 2},
            "elementOutages": {"perDay": 0},
        },
        recording=None,
    )
    lengths = [
        end - start
        for metadata in _series(source)
        for start, end in _gaps_longer_than(
            source.get_data(metadata.series, START_DATE, END_DATE), 3600
        )
    ]
    assert len(lengths) > 5
    assert min(lengths) >= 2 * 86400e6
    assert np.median(lengths) <= 2 * 86400e6 + 2 * 300e6


def test_element_outages_remove_data_of_one_set_at_once(tmp_path: Path):
    source = _make_modelled_source(
        tmp_path,
        gaps={
            "perDay": 0,
            "length": {"medianMinutes": 60},
            "elementOutages": {
                "perDay": 0.2,
                "seriesShare": 1,
                "length": {"medianMinutes": 600, "spread": 0},
            },
        },
        recording=None,
    )
    outages_per_set: dict[str, list[tuple[int, int]]] = {}
    for metadata in _series(source):
        gaps = _gaps_longer_than(
            source.get_data(metadata.series, START_DATE, END_DATE), 3600
        )
        assert gaps
        reference = outages_per_set.setdefault(metadata.series.tags["plant"], gaps)
        for start, end in gaps:
            assert any(
                start < other_end and end > other_start
                for other_start, other_end in reference
            )
    first, second, *_ = outages_per_set.values()
    assert first != second


def test_series_skew_spreads_gaps_unevenly(tmp_path: Path):
    def counts(skew: float) -> np.ndarray:
        model = {
            "perDay": 1,
            "seriesSkew": skew,
            "length": {"medianMinutes": 60, "spread": 0},
            "elementOutages": {"perDay": 0},
        }
        source = _make_modelled_source(
            tmp_path, seriesSets=5, seriesPerSet=10, gaps=model, recording=None
        )
        return np.array(
            [
                len(
                    _gaps_longer_than(
                        source.get_data(metadata.series, START_DATE, END_DATE), 1800
                    )
                )
                for metadata in _series(source)
            ]
        )

    even = counts(1000)
    skewed = counts(0.3)
    assert np.std(skewed) > 2 * np.std(even)


def test_recording_keeps_samples_when_the_value_moves_or_one_is_due(tmp_path: Path):
    plain = _make_source(tmp_path, gaps=NO_GAPS)
    sparse = _make_source(
        tmp_path,
        gaps=NO_GAPS,
        recording={"resolution": 1000, "maxIntervalSeconds": 600},
    )
    for metadata in _series(plain):
        every = plain.get_data(metadata.series, START_DATE, END_DATE)
        recorded = sparse.get_data(metadata.series, START_DATE, END_DATE)
        assert len(recorded) < len(every)
        assert set(recorded["ts"].to_pylist()) <= set(every["ts"].to_pylist())
        assert _intervals(recorded).max() <= 600 + 300


def test_fine_recording_resolution_keeps_noisy_samples(tmp_path: Path):
    plain = _make_source(tmp_path, gaps=NO_GAPS)
    fine = _make_source(
        tmp_path,
        gaps=NO_GAPS,
        recording={"resolution": 1e-9, "maxIntervalSeconds": 600},
    )
    for metadata in _series(plain):
        assert fine.get_data(metadata.series, START_DATE, END_DATE).equals(
            plain.get_data(metadata.series, START_DATE, END_DATE)
        )


def test_out_of_range_gap_model_is_invalid(tmp_path: Path):
    for gaps in (
        {**GAP_MODEL, "perDay": -1},
        {**GAP_MODEL, "seriesSkew": 0},
        {**GAP_MODEL, "length": {"medianMinutes": 0}},
        {**GAP_MODEL, "elementOutages": {"perDay": 1, "seriesShare": 1.5}},
    ):
        with raises(InvalidSourceException):
            _make_modelled_source(tmp_path, gaps=gaps)


def test_out_of_range_recording_is_invalid(tmp_path: Path):
    with raises(InvalidSourceException):
        _make_modelled_source(
            tmp_path, recording={"resolution": 0, "maxIntervalSeconds": 600}
        )
