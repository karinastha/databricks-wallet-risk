"""Shared pytest fixtures: one local Spark session and one generated dataset per test run."""
import os
import sys

import pytest

SRC = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
for p in (SRC, os.path.dirname(__file__)):
    if p not in sys.path:
        sys.path.insert(0, p)


@pytest.fixture(scope="session")
def spark():
    from local_lakehouse import spark_session
    s = spark_session()
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="session")
def data_dir(tmp_path_factory):
    from data_generator.generate import generate
    out = tmp_path_factory.mktemp("wallet360_data")
    generate(str(out), seed=42)
    return str(out)
