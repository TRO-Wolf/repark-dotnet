"""Test options and shared Classic Spark fixtures."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
from classic import classic

if TYPE_CHECKING:
    from classic import ClassicFixture


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption("--spark-artifacts", type=Path)
    parser.addoption("--spark-master", default="local[2]")


@pytest.fixture(scope="session")
def evidence(pytestconfig: pytest.Config, tmp_path_factory: pytest.TempPathFactory) -> Path:
    path: Path = pytestconfig.getoption("--spark-artifacts") or tmp_path_factory.mktemp("spark")
    path.mkdir(parents=True, exist_ok=True)
    return path.resolve()


@pytest.fixture(scope="module")
def spark(evidence: Path, request: pytest.FixtureRequest) -> Iterator[ClassicFixture]:
    with classic(evidence, request.module.__name__.removeprefix("test_")) as (session, directory, settings):
        yield session, directory, settings
