"""DuckDB support for map_entries / map_from_entries."""

import pytest

from sqlframe.base.types import Row
from sqlframe.duckdb import DuckDBSession
from sqlframe.duckdb import functions as F

pytest_plugins = ["tests.common_fixtures"]
pytestmark = [pytest.mark.duckdb]


def test_functions_are_exposed():
    assert callable(F.map_entries)
    assert callable(F.map_from_entries)


def test_map_entries_int_keys(duckdb_session: DuckDBSession):
    """Regression: a list of structs with scalar key/value fields must not be read as a legacy map."""
    df = duckdb_session.sql("SELECT map(1, 'a', 2, 'b') AS data")
    assert df.select(F.map_entries("data").alias("e")).first()[0] == [
        Row(key=1, value="a"),
        Row(key=2, value="b"),
    ]


def test_map_entries_string_keys(duckdb_session: DuckDBSession):
    df = duckdb_session.sql("SELECT map('a', 1, 'b', 2) AS data")
    assert df.select(F.map_entries("data").alias("e")).first()[0] == [
        Row(key="a", value=1),
        Row(key="b", value=2),
    ]


def test_struct_with_key_value_fields_is_row(duckdb_session: DuckDBSession):
    df = duckdb_session.sql("SELECT struct(1 AS key, 'a' AS value) AS s")
    row = df.first()
    assert row is not None
    assert row[0] == Row(key=1, value="a")


def test_map_from_entries_int_keys(duckdb_session: DuckDBSession):
    df = duckdb_session.sql("SELECT array(struct(1, 'a'), struct(2, 'b')) AS data")
    assert df.select(F.map_from_entries("data").alias("m")).first()[0] == {1: "a", 2: "b"}


@pytest.mark.xfail(
    reason="pre-existing: DuckDB returns MAP and STRUCT both as dict; _try_get_map treats "
    "string-keyed maps as structs -> Row instead of dict (also affects create_map)",
    strict=True,
)
def test_map_from_entries_string_keys(duckdb_session: DuckDBSession):
    df = duckdb_session.sql(
        "SELECT array(struct('a' AS k, 1 AS v), struct('b' AS k, 2 AS v)) AS data"
    )
    assert df.select(F.map_from_entries("data").alias("m")).first()[0] == {"a": 1, "b": 2}
