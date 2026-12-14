"""Shared pytest fixtures."""

# SPDX-FileCopyrightText: 2026 Timeseer.AI
# SPDX-License-Identifier: Apache-2.0

import os
from collections.abc import Generator
from pathlib import PurePath, PureWindowsPath
from unittest.mock import patch

import pytest


@pytest.fixture
def windows_paths(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make PurePath behave as it does on Windows.

    pathlib selects the flavour of PurePath using os.name at instantiation time.
    """
    monkeypatch.setattr(os, "name", "nt")
    assert isinstance(PurePath("a"), PureWindowsPath)


@pytest.fixture
def throttle_sleeps() -> Generator[list[float], None, None]:
    """Record the backoff sleeps of PI Web API requests instead of sleeping, without jitter."""
    sleeps: list[float] = []
    with (
        patch(
            "kukur.source.piwebapi_af.pi_asset_framework.time.sleep",
            side_effect=sleeps.append,
        ),
        patch(
            "kukur.source.piwebapi_af.pi_asset_framework.random.uniform",
            return_value=1.0,
        ),
    ):
        yield sleeps
