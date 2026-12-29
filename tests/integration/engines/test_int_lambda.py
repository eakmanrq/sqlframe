from __future__ import annotations

import pytest
from pyspark.sql import SparkSession as PySparkSession

from tests.lambda_cases import CASES, Functions, assert_rows, rows

pytest_plugins = ["tests.integration.fixtures"]


@pytest.mark.parametrize("build, expected", CASES)
def test_lookups(get_engine_session_and_spark, build, expected):
    session = get_engine_session_and_spark()
    df = build(session, Functions(session))
    if isinstance(session, PySparkSession):
        assert rows(df.collect()) == expected
    else:
        assert_rows(session, df, expected)
