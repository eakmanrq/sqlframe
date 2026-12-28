import pytest

from sqlframe.duckdb import DuckDBSession
from sqlframe.duckdb import functions as F


@pytest.fixture
def session():
    return DuckDBSession()


@pytest.mark.parametrize(
    "dialect", ["spark", "postgres", "clickhouse", "trino", "bigquery", "snowflake", "redshift"]
)
def test_array_contains_exports_without_lambda(session, dialect):
    df = session.createDataFrame([(1, [1, 2]), (2, [3])], ["id", "items"])
    result = df.filter(F.array_contains("items", 2)).select("id")

    sql = result.sql(dialect=dialect)
    assert "->" not in sql
    assert "LAMBDA" not in sql.upper()
    assert sql == df.filter(F.expr("array_contains(items, 2)")).select("id").sql(dialect=dialect)


def test_array_contains_explain(session, capsys):
    df = session.createDataFrame([(1, [1, 2]), (2, [3])], ["id", "items"])
    result = df.filter(F.array_contains("items", 2)).select("id")

    result.explain()
    assert capsys.readouterr().out
    assert session._conn.execute(result.sql(dialect="duckdb")).fetchall() == [(1,)]


def test_array_contains_skips_binding_for_columns_and_literals(session):
    df = session.createDataFrame([([1, None], 2)], ["items", "needle"])
    result = df.select(
        F.array_contains("items", 1).alias("hit"),
        F.array_contains("items", F.col("needle")).alias("miss"),
        F.array_contains(F.lit([1]), F.col("needle")).alias("absent"),
    )

    sql = result.sql(dialect="duckdb")
    assert "LIST_TRANSFORM" not in sql.upper()
    assert session._conn.execute(sql).fetchall() == [(True, None, False)]


def test_array_contains_evaluates_inlined_column_once(session):
    session._conn.execute("CREATE SEQUENCE s START 1")
    df = session.range(1).withColumn("needle", F.expr("nextval('s')"))
    result = df.select(F.array_contains(F.lit([1]), F.col("needle")))

    sql = result.sql(dialect="duckdb")
    assert session._conn.execute(sql).fetchall() == [(True,)]
    assert session._conn.execute("SELECT currval('s')").fetchall() == [(1,)]
