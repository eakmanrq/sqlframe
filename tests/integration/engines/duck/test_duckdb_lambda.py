import pytest

from sqlframe.duckdb import DuckDBSession
from tests.lambda_cases import CASES, Functions, assert_rows

pytest_plugins = ["tests.integration.fixtures"]


@pytest.mark.parametrize("build, expected", CASES)
def test_lambda_parameter_names(request, duckdb_session: DuckDBSession, build, expected):
    df = build(duckdb_session, Functions(duckdb_session, request))
    assert_rows(duckdb_session, df, expected)
