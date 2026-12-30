"""
Queries that a DuckDB session reads into a DataFrame and exports again.
"""

import duckdb
import pytest
import sqlglot
from packaging.version import Version
from sqlglot import parse_one
from sqlglot.errors import OptimizeError

from sqlframe.duckdb import DuckDBSession

SQLGLOT_VERSION = Version(sqlglot.__version__)  # type: ignore


@pytest.fixture
def session():
    return DuckDBSession()


@pytest.mark.parametrize(
    "query, expected",
    [
        ("SELECT * EXCLUDE (y), 7 AS w FROM b", (3, 7)),
        ("SELECT 7 AS w, * EXCLUDE (y) FROM b", (7, 3)),
        ("SELECT b.*, 7 AS w, c.* FROM b CROSS JOIN (SELECT 1 AS n) AS c", (5, 3, 7, 1)),
    ],
)
def test_columns_next_to_a_star_in_an_unqualified_query(session, query, expected):
    query = f"WITH b AS (SELECT 5 AS y, 3 AS z) {query}"

    df = session.sql(query, dialect="duckdb", qualify=False)

    assert df.collect() == [expected]
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [expected]
    # Later steps still know the columns that have a name
    assert df.withColumnRenamed("w", "v").select("v").collect() == [(7,)]


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize(
    "query, expected",
    [("SELECT *, 7 AS w FROM o", (8, 5, 7)), ("SELECT 7 AS w, o.* FROM o", (7, 8, 5))],
)
def test_columns_next_to_the_star_of_an_unknown_table(session, query, expected, qualify):
    session._conn.execute("CREATE TABLE o AS SELECT 8 AS x, 5 AS y")

    df = session.sql(query, qualify=qualify)

    assert df.collect() == [expected]
    # Newer versions of SQLGlot can't optimize this
    for optimize in {False, SQLGLOT_VERSION < Version("30.21")}:
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [expected]


ROWS = "SELECT g, x, y FROM (VALUES (1, 7, 9), (2, 9, 7)) AS r(g, x, y)"
PIVOT = "PIVOT (SUM(x) FOR y IN (7 AS a, 9 AS b))"


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("source", ["cte", "view"])
@pytest.mark.parametrize(
    "query, expected",
    [
        (f"SELECT src.g, b FROM src {PIVOT} WHERE src.g = 1", [(1, 7)]),
        (f"SELECT 0 - g AS g, b FROM src {PIVOT} ORDER BY src.g", [(-1, 7), (-2, None)]),
        (f"SELECT g FROM src {PIVOT} WHERE EXISTS (SELECT 1 FROM o WHERE w = src.g)", [(2,)]),
        # SQLGlot can't optimize an aggregate over a pivot, unless it is in a CTE of its own
        (
            "SELECT src.g, (WITH c AS (SELECT MAX(b) AS b "
            f"FROM src {PIVOT} WHERE src.g = 1) SELECT b FROM c) AS m FROM src AS src ORDER BY 1",
            [(1, 7), (2, 7)],
        ),
    ],
)
def test_columns_next_to_a_pivot_in_spark_sql(session, query, expected, source, qualify):
    if source == "view" and SQLGLOT_VERSION < Version("30.24"):
        pytest.skip("SQLGlot can't find the CTE of a pivoted view")
    if source == "view":
        session.sql(ROWS).createOrReplaceTempView("src")
        session.sql("SELECT 2 AS w").createOrReplaceTempView("o")
    else:
        query = f"WITH src AS ({ROWS}), o AS (SELECT 2 AS w) {query}"

    df = session.sql(query, qualify=qualify)

    assert df.collect() == expected
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == expected
        spark = parse_one(df.sql(dialect="spark", optimize=optimize), read="spark")
        assert session._conn.execute(spark.sql(dialect="duckdb")).fetchall() == expected


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("source", ["cte", "view"])
@pytest.mark.parametrize("outer", ["src AS src"])
@pytest.mark.parametrize(
    "dialect, condition",
    [
        # The pivot uses up the column `x`, so only the outer table still has it
        ("spark", "src.x = 7"),
        ("duckdb", "src.x = 7"),
        # DuckDB can't find a pivoted table by its name
        ("duckdb", "src.g = 1"),
    ],
)
def test_outer_table_with_the_name_of_a_pivoted_table(
    session, dialect, condition, outer, source, qualify
):
    query = (
        f"SELECT src.g FROM {outer} WHERE EXISTS (WITH c AS (SELECT b FROM src {PIVOT} "
        f"WHERE b = 7 AND {condition}) SELECT 1 FROM c)"
    )
    if source == "view" and SQLGLOT_VERSION < Version("30.24"):
        pytest.skip("SQLGlot can't find the CTE of a pivoted view")
    if source == "view" and qualify and SQLGLOT_VERSION >= Version("30.7"):
        pytest.skip("SQLGlot takes the name of the outer table for the pivot")
    if source == "cte" and not qualify and dialect == "spark":
        pytest.skip("SQLFrame renames this column together with the CTE of the pivoted table")
    if source == "view":
        session.sql(ROWS).createOrReplaceTempView("src")
    else:
        query = f"WITH src AS ({ROWS}) {query}"

    df = session.sql(query, dialect=dialect, qualify=qualify)

    # Older versions of SQLGlot can't optimize the first query. Without that, newer versions of
    # DuckDB can't run the other ones
    sql = df.sql(dialect="duckdb", optimize=dialect == "duckdb")
    assert session._conn.execute(sql).fetchall() == [(1,)]


@pytest.mark.parametrize("columns", ["g, x, y", "*"])
def test_outer_table_with_other_columns_than_the_pivoted_table(session, columns):
    session._conn.execute(f"CREATE TABLE t AS {ROWS}")

    df = session.sql(
        f"WITH src AS (SELECT {columns} FROM t), o AS (SELECT g AS w FROM t) SELECT src.w FROM o AS src "
        f"WHERE EXISTS (SELECT 1 FROM src AS src {PIVOT} WHERE b = 7 AND src.w = 2)",
        qualify=False,
    )

    assert df.collect() == [(2,)]


def test_pivoted_table_with_unknown_columns(session):
    session._conn.execute(f"CREATE TABLE t AS {ROWS}")
    query = (
        "WITH src AS (SELECT * FROM t), o AS (SELECT g + 4 AS g, g AS w FROM t) SELECT src.g "
        f"FROM o AS src WHERE EXISTS (SELECT 1 FROM src {PIVOT} WHERE b = 7 AND src."
    )

    assert session.sql(f"{query}g = 1)", qualify=False).collect() == [(5,), (6,)]

    # SQLFrame can't know that this column isn't in `t`. An error is better than the wrong rows
    with pytest.raises(duckdb.Error):
        session.sql(f"{query}w = 2)", qualify=False).collect()


@pytest.mark.parametrize("qualify", [True, False])
def test_columns_next_to_an_unpivot_in_spark_sql(session, qualify):
    if qualify and SQLGLOT_VERSION < Version("30.24"):
        pytest.skip("SQLGlot can't qualify an UNPIVOT in a subquery")
    session.sql(ROWS).createOrReplaceTempView("src")
    unpivot = "src UNPIVOT (v FOR n IN (x, y))"

    query = f"SELECT g, (SELECT MAX(v) FROM {unpivot} WHERE src.g = 1 AND n = 'x') AS m FROM src"
    assert session.sql(query, qualify=qualify).collect() == [(1, 7), (2, 7)]

    # Like Spark, this doesn't take the column of the outer table
    query = f"SELECT g FROM src AS src WHERE EXISTS (SELECT 1 FROM {unpivot} WHERE src.x = 7)"
    with pytest.raises((duckdb.Error, OptimizeError)):
        session.sql(query, qualify=qualify).collect()
