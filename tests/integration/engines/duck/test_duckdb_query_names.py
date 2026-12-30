"""
Queries, temporary views and tables that use the same names for different things.
"""

import typing as t

import pytest

from sqlframe.duckdb import DuckDBSession

pytest_plugins = ["tests.common_fixtures"]


def rows(session: DuckDBSession, df) -> t.List[t.Tuple]:
    """Collect a DataFrame, and check that its exported DuckDB SQL returns the same rows."""
    result = [tuple(row) for row in df.collect()]
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == result, sql
    return result


@pytest.mark.parametrize(
    "src, dep",
    [("src", "dep"), ("a", "b")],  # `a` and `b` are also the names of the columns
)
def test_queries_with_the_same_cte_names(duckdb_session: DuckDBSession, src, dep):
    query = (
        f"WITH {src} AS (SELECT %d AS a), {dep} AS (SELECT {src}.a * 10 AS a FROM {src})"
        f" SELECT {src}.a, {dep}.a AS b FROM {src} CROSS JOIN {dep}"
    )
    first, second = duckdb_session.sql(query % 1), duckdb_session.sql(query % 2)
    first.createOrReplaceTempView("v")
    second.createOrReplaceTempView("w")

    for sources in ("v CROSS JOIN w", "w CROSS JOIN v"):
        df = duckdb_session.sql(f"SELECT v.a AS a, v.b AS b, w.a AS c, w.b AS d FROM {sources}")
        assert rows(duckdb_session, df) == [(1, 10, 2, 20)]
    for union in (first.union(second), second.union(first)):
        assert rows(duckdb_session, union.orderBy("a")) == [(1, 10), (2, 20)]


def test_queries_with_a_cte_named_like_their_table(duckdb_session: DuckDBSession):
    duckdb_session._conn.execute("CREATE TABLE t AS SELECT 1 AS a")
    query = "WITH t AS (SELECT t.a + %d AS a FROM t) SELECT t.a FROM t"
    first, second = duckdb_session.sql(query % 1), duckdb_session.sql(query % 2)
    first.createOrReplaceTempView("v")
    second.createOrReplaceTempView("w")

    for union in (first.union(second), second.union(first)):
        assert rows(duckdb_session, union.orderBy("a")) == [(2,), (3,)]
    for sources in ("v, w, t", "t, w, v"):
        df = duckdb_session.sql(f"SELECT v.a AS v, w.a AS w, t.a AS t FROM {sources}")
        assert rows(duckdb_session, df) == [(2, 3, 1)]
    # The name of the CTE can still be used
    assert rows(duckdb_session, first.where("t.a = 2").select("t.a")) == [(2,)]


def test_hint_with_the_name_of_a_cte(duckdb_session: DuckDBSession):
    duckdb_session._conn.execute("CREATE TABLE t AS SELECT 1 AS a")
    query = (
        "WITH c AS (SELECT t.a FROM t) SELECT /*+ BROADCAST(c) */ c.a FROM t JOIN c ON c.a = t.a"
    )
    sql = duckdb_session.sql(query).sql(dialect="spark")
    assert "BROADCAST(`t_2`)" in sql and "JOIN `t` AS `t_2`" in sql


def test_union_of_queries_with_a_field_named_like_a_cte(duckdb_session: DuckDBSession):
    query = "WITH a AS (SELECT STRUCT(%d AS a) AS s) SELECT a.s.a FROM a"
    first, second = duckdb_session.sql(query % 1), duckdb_session.sql(query % 2)

    for union in (first.union(second), second.union(first)):
        assert rows(duckdb_session, union.orderBy("a")) == [(1,), (2,)]


def test_query_with_the_cte_names_of_a_view(duckdb_session: DuckDBSession):
    query = "WITH src AS (SELECT %d AS a) SELECT src.a FROM src"
    duckdb_session.sql(query % 2).createOrReplaceTempView("v")
    duckdb_session.sql(query % 7).createOrReplaceTempView("w")

    df = duckdb_session.sql(
        "WITH src AS (SELECT 1 AS a), own AS (SELECT src.a + v.a AS a FROM src, v)"
        " SELECT v.a AS v, w.a AS w, src.a AS src, own.a FROM v, w, src, own"
    )

    assert rows(duckdb_session, df) == [(2, 7, 1, 3)]
    # The names of the query itself can still be used
    assert rows(duckdb_session, df.select("own.a")) == [(3,)]


def test_query_with_a_cte_named_like_a_view(duckdb_session: DuckDBSession):
    duckdb_session.sql("SELECT 1 AS a").createOrReplaceTempView("src")

    # A CTE hides the view from what comes after it, but not from itself or the CTEs before it
    df = duckdb_session.sql(
        "WITH dep AS (SELECT src.a FROM src), src AS (SELECT 2 AS a)"
        " SELECT dep.a AS dep, src.a AS src FROM dep CROSS JOIN src"
    )
    same_name = duckdb_session.sql(
        "WITH src AS (SELECT src.a + 10 AS a FROM src) SELECT a FROM src"
    )

    assert rows(duckdb_session, df) == [(1, 2)]
    assert rows(duckdb_session, same_name) == [(11,)]

    # The table that an INSERT writes to is neither of them
    duckdb_session._conn.execute("CREATE TABLE src (a INT)")
    insert = "WITH src AS (SELECT 2 AS a) INSERT INTO src SELECT src.a FROM src"
    duckdb_session.sql(insert).collect()
    assert duckdb_session._conn.execute("SELECT a FROM src").fetchall() == [(2,)]


@pytest.mark.parametrize("with_", ["WITH", "WITH RECURSIVE"])
def test_queries_that_read_a_replaced_view(duckdb_session: DuckDBSession, with_):
    for value, name in enumerate(("first", "second")):
        duckdb_session.sql(f"SELECT {value} AS a").createOrReplaceTempView("v")
        query = duckdb_session.sql(f"{with_} src AS (SELECT v.a FROM v) SELECT src.a FROM src")
        query.createOrReplaceTempView(name)

    for sources in ("first CROSS JOIN second", "second CROSS JOIN first"):
        df = duckdb_session.sql(f"SELECT first.a AS a, second.a AS b FROM {sources}")
        assert rows(duckdb_session, df) == [(0, 1)]


def test_views_share_equal_ctes(duckdb_session: DuckDBSession):
    query = "WITH src AS (SELECT 41 AS a) SELECT src.a FROM src"
    duckdb_session.sql(query).createOrReplaceTempView("v")
    duckdb_session.sql(query + " WHERE src.a = 41").createOrReplaceTempView("w")

    views = duckdb_session.sql("SELECT v.a AS v, w.a AS w FROM v CROSS JOIN w")
    own = duckdb_session.sql(query.replace("src.a FROM src", "src.a, v.a AS b FROM src, v"))

    for df in (views, own):
        assert rows(duckdb_session, df) == [(41, 41)]
        assert df.sql(optimize=False).count("41 AS") == 1
