import duckdb
import pytest
from sqlglot import exp, parse_one
from sqlglot.dialects import DuckDB

from sqlframe.duckdb import DuckDBSession
from sqlframe.duckdb import functions as F


@pytest.mark.parametrize(
    "version, expected",
    [
        ("1.2.0", "SELECT LIST_TRANSFORM([1, 2, 3], x -> x * 2)"),
        ("2.0.0", "SELECT LIST_TRANSFORM([1, 2, 3], LAMBDA x : x * 2)"),
    ],
)
def test_lambda_syntax_matches_duckdb_version(monkeypatch, version, expected):
    monkeypatch.setattr(duckdb, "__version__", version)
    session = DuckDBSession.builder.getOrCreate()
    expression = parse_one("SELECT TRANSFORM(ARRAY(1, 2, 3), x -> x * 2)", read="spark")

    assert session._to_sql(expression, quote_identifiers=False) == expected


def test_sql_uses_custom_duckdb_dialect():
    class CustomDuckDB(DuckDB):
        class Generator(DuckDB.Generator):
            TRANSFORMS = {
                **DuckDB.Generator.TRANSFORMS,
                exp.Upper: lambda self, e: self.func("CUSTOM_UPPER", e.this),
            }

    session = DuckDBSession()
    df = session.createDataFrame([("x",)], ["a"]).select(F.upper("a"))

    assert "CUSTOM_UPPER(" in df.sql(dialect=CustomDuckDB())
    assert "CUSTOM_UPPER(" not in df.sql(dialect="duckdb")

    # Lambda syntax depends on the installed DuckDB, including for custom dialects.
    arrays = session.createDataFrame([([1, None, 1],)], "a array<int>")
    for dialect in (CustomDuckDB(), DuckDB(version=duckdb.__version__)):
        sql = arrays.select(F.array_distinct("a")).sql(dialect=dialect)
        assert session._conn.execute(sql).fetchall() == [([1, None],)]
