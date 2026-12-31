"""
Queries that a DuckDB session reads into a DataFrame and exports again.
"""

import datetime
from decimal import Decimal

import duckdb
import pytest
import sqlglot
from packaging.version import Version
from sqlglot import exp, parse_one
from sqlglot.errors import OptimizeError

from sqlframe.base.exceptions import UnsupportedOperationError
from sqlframe.base.types import Row
from sqlframe.duckdb import DuckDBSession, Window
from sqlframe.duckdb import functions as F

SQLGLOT_VERSION = Version(sqlglot.__version__)  # type: ignore
# DuckDB has a new syntax for lambdas since 1.3
DUCKDB_DIALECT = f"duckdb, version={duckdb.__version__}"


@pytest.fixture
def session():
    return DuckDBSession()


@pytest.fixture
def duckdb_output_session():
    return DuckDBSession.builder.config("sqlframe.output.dialect", "duckdb").getOrCreate()


@pytest.mark.parametrize("source", ["cte", "view"])
@pytest.mark.parametrize(
    "query, expected",
    [
        ("SELECT * EXCLUDE (y), 7 AS w FROM b", (3, 7)),
        ("SELECT 7 AS w, * EXCLUDE (y) FROM b", (7, 3)),
        ("SELECT * EXCLUDE (s), a.s.z AS w FROM a", (8, 7)),
        ("SELECT a.s.z AS w, * EXCLUDE (s) FROM a", (7, 8)),
        ("SELECT b.*, 7 AS w, c.* FROM b CROSS JOIN (SELECT 1 AS n) AS c", (5, 3, 7, 1)),
        (
            "SELECT n.*, 7 AS w FROM (SELECT * FROM b AS p PIVOT (SUM(z) FOR y IN (5 AS n))) AS n",
            (3, 7),
        ),
    ],
)
def test_columns_next_to_a_star_in_an_unqualified_query(session, query, expected, source):
    tables = {"a": "SELECT 8 AS x, {'z': 7} AS s", "b": "SELECT 5 AS y, 3 AS z"}
    if source == "view":
        for name, table in tables.items():
            session.sql(table, dialect="duckdb").createOrReplaceTempView(name)
    else:
        query = f"WITH a AS ({tables['a']}), b AS ({tables['b']}) {query}"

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
        (
            "SELECT src.g, (WITH c AS (SELECT MAX(b) AS b "
            f"FROM src {PIVOT} WHERE src.g = 1) SELECT b FROM c) AS m FROM src ORDER BY 1",
            [(1, 7), (2, 7)],
        ),
        (
            f"SELECT src.g, (SELECT MAX(b) FROM src {PIVOT} WHERE src.g = 1) AS m "
            "FROM src ORDER BY 1",
            [(1, 7), (2, 7)],
        ),
        (
            f"SELECT src.g FROM src AS src WHERE src.g IN (SELECT p.g FROM src AS p {PIVOT} "
            "WHERE p.g > 0 AND src.x = 7)",
            [(1,)],
        ),
        (
            f"SELECT src.g FROM src WHERE EXISTS (SELECT 1 FROM src {PIVOT} WHERE src.x = 7 "
            "AND EXISTS (SELECT 1 FROM o WHERE w = src.g))",
            [(1,)],
        ),
        # SQLGlot turns the outer subquery into a join, but not the one with the pivot
        (
            "SELECT src.g FROM src AS src WHERE src.g IN (SELECT src.g FROM src WHERE src.g IN "
            f"(SELECT src.g FROM src {PIVOT} WHERE src.g > 0 AND src.x > 0)) ORDER BY 1",
            [(1,), (2,)],
        ),
        (
            f"SELECT w FROM o WHERE w IN (SELECT (SELECT COUNT(*) FROM src {PIVOT} "
            "WHERE src.g > 0 AND src.x > 0) FROM src)",
            [(2,)],
        ),
        (
            f"SELECT src.g FROM src WHERE EXISTS (SELECT 1 FROM (SELECT src.g + 5 AS n FROM src "
            f"{PIVOT} WHERE src.g = 1) AS d WHERE d.n = 6 AND src.x = 7)",
            [(1,)],
        ),
        (
            f"SELECT src.g FROM src WHERE EXISTS (SELECT 1 FROM src {PIVOT} WHERE src.g = 1 "
            f"AND src.x = 7 UNION ALL SELECT 1 FROM src {PIVOT} WHERE src.g = 1 AND src.x = 8)",
            [(1,)],
        ),
    ],
)
def test_columns_next_to_a_pivot_in_spark_sql(session, query, expected, source, qualify):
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
@pytest.mark.parametrize(
    "dialect, source", [("spark", "cte"), ("spark", "view"), ("duckdb", "cte")]
)
@pytest.mark.parametrize(
    "condition, spark_rows, duckdb_rows",
    [
        # The pivot uses up the column `x`, so only the outer table still has it
        ("src.g > 0 AND src.x = 7", [(1,)], [(1,)]),
        ("src.g > 0 AND src.x = 9", [(2,)], [(2,)]),
        ("src.g < 0 AND src.x = 7", [], []),
        ("(src.g IS NULL OR src.g IS NOT NULL) AND src.x = 7", [(1,)], [(1,)]),
        ("src.g = src.x - 6", [(1,)], [(1,)]),
        ("src.g > src.g", [], []),
        # `src.g` is a column of the pivot in Spark, but one of the outer table in DuckDB
        ("src.g = 1", [(1,), (2,)], [(1,)]),
        ("src.g = 2 AND src.x = 7", [(1,)], []),
    ],
)
def test_filter_next_to_a_pivot_in_a_subquery(
    session, condition, spark_rows, duckdb_rows, dialect, source, qualify
):
    if source == "view" and SQLGLOT_VERSION < Version("30.24"):
        pytest.skip("SQLGlot can't find the CTE of a pivoted view")
    expected = spark_rows if dialect == "spark" else duckdb_rows
    query = f"SELECT src.g FROM src WHERE EXISTS (SELECT 1 FROM src {PIVOT} WHERE {condition})"
    if source == "view":
        session.sql(ROWS).createOrReplaceTempView("src")
    else:
        query = f"WITH src AS ({ROWS}) {query}"

    df = session.sql(query, dialect=dialect, qualify=qualify)

    assert df.columns == ["g"]
    assert sorted(df.collect()) == expected
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert sorted(session._conn.execute(sql).fetchall()) == expected


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize(
    "rows",
    [
        "SELECT * FROM VALUES (1, 7, 9), (2, 9, 7) AS r(g, x, y)",
        "SELECT r.* FROM (SELECT * FROM t) AS r CROSS JOIN (SELECT 6 AS k) AS n",
        "SELECT * FROM t AS r(g, x, y)",
        "SELECT * FROM physical",
    ],
)
@pytest.mark.parametrize(
    "condition, expected", [("src.g = 2 AND src.x = 8", [(3,)]), ("src.g = 1", [(3,), (4,)])]
)
def test_filter_next_to_a_pivot_with_another_outer_table(
    session, condition, expected, rows, qualify
):
    if rows.endswith("physical"):
        if SQLGLOT_VERSION >= Version("30.10"):
            pytest.skip("SQLGlot needs to know the columns of the physical table")
        session._conn.execute(f"CREATE OR REPLACE TABLE physical AS {ROWS}")
    query = (
        f"WITH t AS ({ROWS}), o AS (SELECT 3 AS g, 8 AS x UNION ALL SELECT 4, 9), "
        f"src AS ({rows}) SELECT src.g FROM o AS src WHERE EXISTS "
        f"(SELECT 1 FROM src {PIVOT} WHERE {condition}) ORDER BY 1"
    )

    df = session.sql(query, qualify=qualify)

    assert df.collect() == expected
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == expected


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("source", ["cte", "view"])
@pytest.mark.parametrize(
    "subquery",
    [
        f"WITH c AS (SELECT b FROM src {PIVOT} WHERE src.g > 0 AND src.x = 7) SELECT 1 FROM c",
        f"WITH c AS (SELECT src.g FROM src {PIVOT} WHERE src.g > 1) "
        "SELECT 1 FROM c WHERE c.g = 2 AND src.x = 7",
    ],
)
def test_filter_next_to_a_pivot_in_a_cte_of_a_subquery(session, subquery, source, qualify):
    if source == "view" and SQLGLOT_VERSION < Version("30.24"):
        pytest.skip("SQLGlot can't find the CTE of a pivoted view")
    query = f"SELECT src.g FROM src WHERE EXISTS ({subquery})"
    if source == "view":
        session.sql(ROWS).createOrReplaceTempView("src")
    else:
        query = f"WITH src AS ({ROWS}) {query}"

    df = session.sql(query, qualify=qualify)

    assert df.collect() == [(1,)]
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [(1,)]


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("name", ["src", "i"])
@pytest.mark.parametrize("condition", ["{name}.g > 0", "b = 7"])
@pytest.mark.parametrize(
    "query, expected",
    [
        ("SELECT t.g FROM ({subquery}) AS t", [(5,)]),
        ("SELECT src.g FROM src WHERE src.g + 4 IN ({subquery})", [(1,)]),
        (
            "SELECT src.g FROM src WHERE 6 IN (WITH c AS ({subquery}) SELECT c.g + 1 FROM c)",
            [(1,), (2,)],
        ),
    ],
)
def test_pivoted_cte_of_a_subquery(session, query, expected, condition, name, qualify):
    subquery = (
        f"WITH {name} AS (SELECT 5 AS g, 7 AS x, 9 AS y) "
        f"SELECT {name}.g FROM {name} {PIVOT} WHERE {condition.format(name=name)}"
    )
    query = f"WITH src AS ({ROWS}) {query.format(subquery=subquery)}"

    df = session.sql(query, qualify=qualify)

    assert sorted(df.collect()) == expected
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert sorted(session._conn.execute(sql).fetchall()) == expected


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize(
    "query, expected",
    [
        (f"SELECT src.g, b FROM src {PIVOT} ORDER BY src.g", [(1, 7), (2, None)]),
        (f"SELECT p.g, p.b FROM src {PIVOT} AS p ORDER BY p.g", [(1, 7), (2, None)]),
        (
            f"SELECT src.g, o.b FROM (SELECT b FROM v {PIVOT}) AS o CROSS JOIN src ORDER BY src.g",
            [(1, 7), (2, 7)],
        ),
        (
            f"SELECT src.g FROM src WHERE EXISTS (SELECT 1 FROM v {PIVOT} WHERE v.g = 3 AND src.x = 7)",
            [(1,)],
        ),
    ],
)
def test_pivoted_cte_with_the_name_of_a_view(session, query, expected, qualify):
    for name in ("src", "v"):
        session.sql("SELECT 3 AS g, 7 AS x, 9 AS y").createOrReplaceTempView(name)

    df = session.sql(f"WITH src AS ({ROWS}) {query}", qualify=qualify)

    assert df.collect() == expected
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == expected


def test_subquery_that_reads_a_cte_with_a_pivot_becomes_a_join(session):
    query = (
        f"WITH src AS ({ROWS}), p AS (SELECT * FROM src {PIVOT}) "
        "SELECT src.g FROM src WHERE EXISTS (SELECT 1 FROM p WHERE p.g = src.g AND p.a > 0)"
    )

    df = session.sql(query)

    assert df.collect() == [(2,)]
    sql = df.sql(dialect="duckdb", optimize=True)
    assert "LEFT JOIN" in sql and "EXISTS" not in sql
    assert session._conn.execute(sql).fetchall() == [(2,)]


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("source", ["cte", "view"])
@pytest.mark.parametrize("outer", ["src", "src AS src"])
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
    if source == "view" and qualify and SQLGLOT_VERSION >= Version("30.7"):
        pytest.skip("SQLGlot takes the name of the outer table for the pivot")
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


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("dialect", ["spark", "duckdb"])
@pytest.mark.parametrize("source", ["cte", "view"])
@pytest.mark.parametrize(
    "alias, value, key, expected",
    [
        ("", "x", "y", (None, 7)),
        ("AS p", "x", "y", (None, 7)),
        ("AS p(y, x)", "x", "y", (9, None)),
        ("AS p(k, v)", "v", "k", (9, None)),
        # The alias can also be the name of the CTE or view
        ("AS src(y, x)", "x", "y", (9, None)),
        ("AS src(k, v)", "v", "k", (9, None)),
    ],
)
def test_alias_of_a_pivoted_table(session, alias, value, key, expected, source, dialect, qualify):
    name = "p" if alias.startswith("AS p") else "src"
    if source == "view":
        session.sql("SELECT 7 AS x, 9 AS y").createOrReplaceTempView("src")
        table = f"SELECT * FROM src {alias}"
    elif name == "p" and qualify and SQLGLOT_VERSION < Version("30.24"):
        pytest.skip("SQLGlot can't qualify a pivoted CTE with another name")
    else:
        table = f"WITH src AS (SELECT 7 AS x, 9 AS y) SELECT * FROM src {alias}"

    column = value if qualify else f"{name}.{value}"
    pivot = session.sql(
        f"{table} PIVOT (SUM({column}) FOR {key} IN (7, 9))", dialect=dialect, qualify=qualify
    )
    assert pivot.collect() == [expected]
    for optimize in (True, False):
        sql = pivot.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [expected]
        spark = parse_one(pivot.sql(dialect="spark", optimize=optimize), read="spark")
        assert session._conn.execute(spark.sql(dialect="duckdb")).fetchall() == [expected]
        # DuckDB SQL leaves out the table of the value, but Spark SQL has to have that table
        names = {node.alias_or_name for node in spark.find_all(exp.Table, exp.Subquery)}
        assert {node.this.table for node in spark.find_all(exp.Sum)} <= {"", *names}

    # SQLGlot can't optimize this in every version
    unpivot = session.sql(
        f"{table} UNPIVOT (v FOR n IN ({value}, {key}))", dialect=dialect, qualify=qualify
    )
    values = {key: 7, value: 9} if "(" in alias else {"x": 7, "y": 9}
    assert dict(unpivot.collect()) == values
    sql = unpivot.sql(dialect="duckdb", optimize=False)
    assert dict(session._conn.execute(sql).fetchall()) == values


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("source", ["cte", "view"])
@pytest.mark.parametrize(
    "table",
    [
        "src PIVOT (SUM(x) FOR y IN (9 AS n)) AS p",
        "src AS src(y, x) PIVOT (SUM(y) FOR x IN (9 AS n)) AS p",
        "(SELECT * FROM src PIVOT (SUM(x) FOR y IN (9 AS n))) AS p",
    ],
)
def test_pivoted_table_that_is_read_twice(session, table, source, qualify):
    query = f"SELECT p.n, src.y FROM {table} CROSS JOIN src"
    if source == "view":
        session.sql("SELECT 7 AS x, 9 AS y").createOrReplaceTempView("src")
    else:
        query = f"WITH src AS (SELECT 7 AS x, 9 AS y) {query}"

    df = session.sql(query, dialect="duckdb", qualify=qualify)

    assert df.collect() == [(7, 9)]
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [(7, 9)]


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("source", ["cte", "view"])
@pytest.mark.parametrize(
    "alias, expected", [("", 2), ("AS p", 2), ("AS p(g, y, x)", 1), ("AS src(g, y, x)", 1)]
)
def test_pivoted_table_that_an_inner_query_reads(session, alias, expected, source, qualify):
    query = (
        f"SELECT g FROM src {alias} PIVOT (SUM(x) FOR y IN (7 AS n)) "
        "WHERE n = 9 AND EXISTS (SELECT 1 FROM src WHERE g = 1 AND x = 7)"
    )
    if source == "view":
        session.sql(ROWS).createOrReplaceTempView("src")
    elif alias.startswith("AS p") and qualify and SQLGLOT_VERSION < Version("30.24"):
        pytest.skip("SQLGlot can't qualify a pivoted CTE with another name")
    else:
        query = f"WITH src AS ({ROWS}) {query}"

    df = session.sql(query, qualify=qualify)

    assert df.collect() == [(expected,)]
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [(expected,)]


@pytest.mark.parametrize("source", ["cte", "view"])
@pytest.mark.parametrize("alias", ["p", "p(g, y, x)"])
@pytest.mark.parametrize(
    "query",
    [
        "SELECT g FROM {table} WHERE EXISTS (SELECT 1 FROM src WHERE g > p.g)",
        "SELECT src.g FROM src WHERE EXISTS (SELECT 1 FROM {table} WHERE p.g > src.g)",
    ],
)
def test_name_of_a_pivoted_table_in_another_query(session, query, alias, source):
    query = query.format(table=f"src AS {alias} PIVOT (SUM(x) FOR y IN (7 AS n))")
    if source == "view":
        session.sql(ROWS).createOrReplaceTempView("src")
    else:
        query = f"WITH src AS ({ROWS}) {query}"

    df = session.sql(query, dialect="duckdb", qualify=False)

    # DuckDB can't find `p` after the pivot. With the name of the other table, it returns no rows
    with pytest.raises((KeyError, OptimizeError, duckdb.Error)):
        session._conn.execute(df.sql(dialect="duckdb"))


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("source", ["cte", "view"])
@pytest.mark.parametrize(
    "query, expected",
    [
        ("SELECT {name}.g, b FROM {table} WHERE {name}.g = 1", (1, 7)),
        (
            "SELECT g, b FROM {table} WHERE EXISTS (SELECT 1 FROM src AS i WHERE i.g > {name}.g)",
            (1, 7),
        ),
    ],
)
@pytest.mark.parametrize("alias", ["p", "p(g, x, y)", "src(g, x, y)"])
def test_columns_next_to_a_pivot_with_an_alias(session, alias, query, expected, source, qualify):
    query = query.format(table=f"src AS {alias} {PIVOT}", name=alias.split("(")[0])
    if source == "view":
        session.sql(ROWS).createOrReplaceTempView("src")
    elif alias.startswith("p") and qualify and SQLGLOT_VERSION < Version("30.24"):
        pytest.skip("SQLGlot can't qualify a pivoted CTE with another name")
    else:
        query = f"WITH src AS ({ROWS}) {query}"

    df = session.sql(query, qualify=qualify)

    assert df.collect() == [expected]
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [expected]
        spark = parse_one(df.sql(dialect="spark", optimize=optimize), read="spark")
        assert session._conn.execute(spark.sql(dialect="duckdb")).fetchall() == [expected]


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("source", ["cte", "view"])
@pytest.mark.parametrize("name", ["src", "p"])
def test_outer_table_with_the_alias_of_a_pivoted_table(session, name, source, qualify):
    if source == "view" and qualify and SQLGLOT_VERSION >= Version("30.7"):
        pytest.skip("SQLGlot takes the name of the outer table for the pivot")
    # Only the outer table still has the column `x`
    query = (
        f"SELECT {name}.g FROM src AS {name} WHERE EXISTS (WITH c AS (SELECT a FROM src "
        f"AS {name}(g, y, x) {PIVOT} WHERE COALESCE(a, 0) + g = 10 AND {name}.x = 7) SELECT 1 FROM c)"
    )
    if source == "view":
        session.sql(ROWS).createOrReplaceTempView("src")
    else:
        query = f"WITH src AS ({ROWS}) {query}"

    df = session.sql(query, dialect="duckdb", qualify=qualify)

    assert session._conn.execute(df.sql(dialect="duckdb")).fetchall() == [(1,)]


@pytest.mark.parametrize("alias", ["p(y, x)", "src(y, x)"])
def test_pivoted_table_in_a_database_with_the_name_of_a_cte(session, alias):
    session._conn.execute("CREATE TABLE src AS SELECT 7 AS x, 9 AS y")

    df = session.sql(
        "WITH src AS (SELECT 1 AS x, 7 AS y) "
        f"SELECT n FROM main.src AS {alias} PIVOT (SUM(x) FOR y IN (7 AS n, 9 AS m))",
        qualify=False,
    )

    assert df.collect() == [(9,)]
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [(9,)]


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("source", ["cte", "view"])
@pytest.mark.parametrize(
    "query",
    [
        "SELECT * FROM o CROSS JOIN src AS p PIVOT (SUM(x) FOR y IN (9 AS n))",
        "SELECT * FROM src AS p PIVOT (SUM(x) FOR y IN (9 AS n)) AS q CROSS JOIN o",
        "SELECT * REPLACE (1 AS n) FROM src AS p PIVOT (SUM(x) FOR y IN (9 AS n))",
        "SELECT * FROM src AS p PIVOT (SUM(x) FOR y IN (9 AS n) GROUP BY y)",
        "SELECT * FROM src AS p PIVOT (SUM(x) FOR y IN (-9, 9))",
        "SELECT * FROM src AS p PIVOT (SUM(x) FOR (x, y) IN ((7, 9)))",
    ],
)
def test_star_that_sqlglot_cannot_expand(session, query, source, qualify):
    if SQLGLOT_VERSION >= Version("30.24") or (source == "cte" and qualify):
        pytest.skip("SQLGlot finds every pivoted CTE, or none")
    sql = f"WITH src AS (SELECT 7 AS x, 9 AS y, 1 AS z), o AS (SELECT 5 AS w) {query}"
    if source == "view":
        session.sql("SELECT 7 AS x, 9 AS y, 1 AS z").createOrReplaceTempView("src")
        session.sql("SELECT 5 AS w").createOrReplaceTempView("o")

    df = session.sql(sql if source == "cte" else query, dialect="duckdb", qualify=qualify)

    if not qualify:
        assert df.collect() == session._conn.execute(sql).fetchall()
    # The alternative to this error would be the wrong columns
    with pytest.raises((KeyError, OptimizeError, duckdb.Error)):
        session._conn.execute(df.sql(dialect="duckdb"))


def test_star_next_to_a_pivot_with_the_name_of_its_cte(session):
    df = session.sql(
        "WITH src AS (SELECT 7 AS x, 9 AS y, 1 AS z), o AS (SELECT 5 AS w) "
        "SELECT * FROM o CROSS JOIN src PIVOT (SUM(x) FOR y IN (9 AS n)) AS src",
        qualify=False,
    )

    assert df.collect() == [(5, 1, 7)]
    # The alternative to this error would be the wrong columns
    with pytest.raises((KeyError, duckdb.Error)):
        session._conn.execute(df.sql(dialect="duckdb"))


@pytest.mark.parametrize("source", ["cte", "view"])
@pytest.mark.parametrize("name", ["src", "p"])
def test_star_of_a_pivot_next_to_another_table(session, name, source):
    query = (
        f"SELECT z.* FROM o CROSS JOIN src AS {name}(c, k, v) PIVOT (SUM(v) FOR k IN (7 AS n)) AS z"
    )
    if source == "view":
        session.sql("SELECT 1 AS g, 7 AS x, 9 AS y").createOrReplaceTempView("src")
        session.sql("SELECT 5 AS w").createOrReplaceTempView("o")
    else:
        query = f"WITH src AS (SELECT 1 AS g, 7 AS x, 9 AS y), o AS (SELECT 5 AS w) {query}"

    df = session.sql(query, qualify=False)

    assert df.collect() == [(5, 1, 9)]
    if source == "cte" and name == "src" and SQLGLOT_VERSION < Version("30.7"):
        assert session._conn.execute(df.sql(dialect="duckdb")).fetchall() == [(5, 1, 9)]
        return
    # SQLGlot expands this star, but doesn't know that the pivot also has the column of `o`
    with pytest.raises((OptimizeError, duckdb.Error)):
        session._conn.execute(df.sql(dialect="duckdb"))


@pytest.mark.parametrize("source", ["cte", "view"])
@pytest.mark.parametrize(
    "name, columns, expected",
    [("src", "", (None, 7)), ("src", "(y, x)", (9, None)), ("p", "(y, x)", (9, None))],
)
def test_star_of_a_pivoted_table(session, name, columns, expected, source):
    if SQLGLOT_VERSION < Version("30.24") and (name == "p" or source == "view"):
        pytest.skip("SQLGlot can't find a pivoted CTE with another name")
    query = f"SELECT {name}.* FROM src AS {name}{columns} PIVOT (SUM(x) FOR y IN (7, 9))"
    if source == "view":
        session.sql("SELECT 7 AS x, 9 AS y").createOrReplaceTempView("src")
    else:
        query = f"WITH src AS (SELECT 7 AS x, 9 AS y) {query}"

    df = session.sql(query, qualify=False)

    # Only the optimized SQL works: DuckDB can't find this table after the pivot
    assert session._conn.execute(df.sql(dialect="duckdb")).fetchall() == [expected]


@pytest.mark.parametrize("qualify", [True, False])
def test_star_of_an_unknown_table_next_to_a_pivot(session, qualify):
    session._conn.execute("CREATE TABLE o AS SELECT 5 AS y")
    session.sql("SELECT 7 AS x, 9 AS z").createOrReplaceTempView("a")
    query = "SELECT p.n, o.* FROM a AS q PIVOT (SUM(x) FOR z IN (9 AS n)) AS p CROSS JOIN o"

    df = session.sql(query, qualify=qualify)

    assert df.collect() == [(7, 5)]
    # Newer versions of SQLGlot can't optimize this
    for optimize in {False, SQLGLOT_VERSION < Version("30.21")}:
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [(7, 5)]


# The group 1 has no rows for 7, and only a NULL for 9
COUNTED = """
    SELECT g, CAST(x AS INT) AS x, y FROM (VALUES (1, NULL, 9), (2, 5, 7), (2, NULL, 7)) AS t(g, x, y)
"""


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("alias", ["", "AS p"])
@pytest.mark.parametrize("source", ["cte", "view"])
@pytest.mark.parametrize(
    "aggregations, columns, expected",
    [
        ("COUNT(x)", "g a b", {(1, None, 0), (2, 1, None)}),
        ("COUNT(DISTINCT x)", "g a b", {(1, None, 0), (2, 1, None)}),
        ("COUNT_IF(x > 1)", "g a b", {(1, None, 0), (2, 1, None)}),
        ("CAST(COUNT(x) AS INT)", "g a b", {(1, None, 0), (2, 1, None)}),
        ("COUNT(*)", "g x a b", {(1, None, None, 1), (2, 5, 1, None), (2, None, 1, None)}),
        ("COUNT(1)", "g x a b", {(1, None, None, 1), (2, 5, 1, None), (2, None, 1, None)}),
        (
            "COUNT(x) AS c, SUM(x) AS s",
            "g a_c a_s b_c b_s",
            {(1, None, None, 0, None), (2, 1, 5, None, None)},
        ),
        (
            "COUNT(x), SUM(x)",
            "g a_count(x) a_sum(x) b_count(x) b_sum(x)",
            {(1, None, None, 0, None), (2, 1, 5, None, None)},
        ),
        (
            "COUNT(*), MAX(x)",
            "g a_count(1) a_max(x) b_count(1) b_max(x)",
            {(1, None, None, 1, None), (2, 2, 5, None, None)},
        ),
    ],
)
def test_count_in_a_pivot_in_spark_sql(
    session, aggregations, columns, expected, source, alias, qualify
):
    if alias and source == "cte" and qualify and SQLGLOT_VERSION < Version("30.24"):
        pytest.skip("SQLGlot can't qualify a pivoted CTE with another name")
    query = f"SELECT * FROM src {alias} PIVOT ({aggregations} FOR y IN (7 AS a, 9 AS b))"
    if source == "view":
        session.sql(COUNTED).createOrReplaceTempView("src")
    else:
        query = f"WITH src AS ({COUNTED}) {query}"

    df = session.sql(query, qualify=qualify)

    # Spark only counts the rows that exist, so it has NULL where a group has no rows for a value
    rows = df.collect()
    assert set(rows) == expected
    assert rows[0].__fields__ == columns.split()
    for optimize in (True, False):
        result = session._conn.execute(df.sql(dialect="duckdb", optimize=optimize))
        assert set(result.fetchall()) == expected
        assert [column[0] for column in result.description] == columns.split()
        spark_sql = parse_one(df.sql(dialect="spark", optimize=optimize), read="spark")
        assert spark_sql.find(exp.Count, exp.CountIf) is not None


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("source", ["cte", "view"])
@pytest.mark.parametrize(
    "rows_sql, aggregations, columns, expected",
    [
        (
            "SELECT 'red' AS x, 9 AS y",
            "COUNT(x) AS n, MAX(x) AS m",
            "a_n a_m b_n b_m",
            {(0, None, 1, "red")},
        ),
        (
            "SELECT DATE '2024-01-01' AS x, 9 AS y",
            "COUNT(x) AS n, MAX(x) AS m",
            "a_n a_m b_n b_m",
            {(0, None, 1, datetime.date(2024, 1, 1))},
        ),
        (
            "SELECT 42 AS x, 9 AS y",
            "CAST(COUNT(x) AS STRING)",
            "a b",
            {("0", "1")},
        ),
        (
            "SELECT 'red' AS x, 9 AS y",
            "COUNT(x)",
            "a b",
            {(None, 1)},
        ),
        (
            "SELECT 42 AS x, 9 AS y",
            "COUNT(x) AS n, MAX(x) AS m",
            "a_n a_m b_n b_m",
            {(None, None, 1, 42)},
        ),
        (
            "SELECT NULL AS x, 9 AS y",
            "COUNT(x) AS n, MAX(x) AS m",
            "a_n a_m b_n b_m",
            {(0, None, 0, None)},
        ),
        (
            "SELECT 'red' AS x, 9 AS y",
            "COUNT(*), MAX(x)",
            "a_count(1) a_max(x) b_count(1) b_max(x)",
            {(0, None, 1, "red")},
        ),
        (
            "SELECT g, CAST(x AS STRING) AS x, y FROM (VALUES (1, NULL, 9), (2, 'red', 7)) AS t(g, x, y)",
            "COUNT(x) AS n, MAX(x) AS m",
            "g a_n a_m b_n b_m",
            {(1, 0, None, 0, None), (2, 1, "red", 0, None)},
        ),
        (
            "SELECT g, CAST(x AS DATE) AS x, y FROM (VALUES (1, NULL, 9), (2, DATE '2024-01-01', 7)) AS t(g, x, y)",
            "COUNT(x) AS n, MAX(x) AS m",
            "g a_n a_m b_n b_m",
            {(1, 0, None, 0, None), (2, 1, datetime.date(2024, 1, 1), 0, None)},
        ),
        (
            "SELECT g, CAST(x AS INT) AS x, y FROM (VALUES (1, NULL, 9), (2, 42, 7)) AS t(g, x, y)",
            "COUNT(x) AS n, MAX(x) AS m",
            "g a_n a_m b_n b_m",
            {(1, None, None, 0, None), (2, 1, 42, None, None)},
        ),
        (
            "SELECT g, CAST(x AS INT) AS x, y FROM (VALUES (1, NULL, 9), (2, 42, 7)) AS t(g, x, y)",
            "CAST(COUNT(x) AS STRING)",
            "g a b",
            {(1, "0", "0"), (2, "1", "0")},
        ),
        (
            "SELECT TRUE AS x, 9 AS y",
            "COUNT(x) AS n, MAX(x) AS m",
            "a_n a_m b_n b_m",
            {(None, None, 1, True)},
        ),
    ],
)
def test_count_in_a_pivot_depends_on_aggregate_types_in_spark_sql(
    session, rows_sql, aggregations, columns, expected, source, qualify
):
    query = f"SELECT * FROM src PIVOT ({aggregations} FOR y IN (7 AS a, 9 AS b))"
    if source == "view":
        session.sql(rows_sql).createOrReplaceTempView("src")
    else:
        query = f"WITH src AS ({rows_sql}) {query}"

    df = session.sql(query, qualify=qualify)

    rows = df.collect()
    assert set(rows) == expected
    assert rows[0].__fields__ == columns.split()
    for optimize in (True, False):
        result = session._conn.execute(df.sql(dialect="duckdb", optimize=optimize))
        assert set(result.fetchall()) == expected
        assert [column[0] for column in result.description] == columns.split()
        spark_sql = parse_one(df.sql(dialect="spark", optimize=optimize), read="spark")
        assert spark_sql.find(exp.Count) is not None
        assert spark_sql.find(exp.Sum) is None


@pytest.mark.parametrize(
    "rows_sql, aggregations, columns, expected",
    [
        (
            "SELECT 'red' AS x, 9 AS y",
            "COUNT(x) AS n, MAX(x) AS m",
            "a_n a_m b_n b_m",
            {(0, None, 1, "red")},
        ),
        (
            "SELECT DATE '2024-01-01' AS x, 9 AS y",
            "COUNT(x) AS n, MAX(x) AS m",
            "a_n a_m b_n b_m",
            {(0, None, 1, datetime.date(2024, 1, 1))},
        ),
        (
            "SELECT 42 AS x, 9 AS y",
            "COUNT(x) AS n, MAX(x) AS m",
            "a_n a_m b_n b_m",
            {(None, None, 1, 42)},
        ),
    ],
)
def test_count_in_a_pivot_on_a_physical_table_in_spark_sql(
    session, rows_sql, aggregations, columns, expected
):
    session._conn.execute(f"CREATE TABLE src AS {parse_one(rows_sql, read='spark').sql('duckdb')}")
    session.catalog.add_table("src", session.catalog.get_columns("src"))
    query = f"SELECT * FROM src PIVOT ({aggregations} FOR y IN (7 AS a, 9 AS b))"

    df = session.sql(query, qualify=False)

    rows = df.collect()
    assert set(rows) == expected
    assert rows[0].__fields__ == columns.split()
    for optimize in (True, False):
        result = session._conn.execute(df.sql(dialect="duckdb", optimize=optimize))
        assert set(result.fetchall()) == expected
        assert [column[0] for column in result.description] == columns.split()
        spark_sql = parse_one(df.sql(dialect="spark", optimize=optimize), read="spark")
        assert spark_sql.find(exp.Count) is not None
        assert spark_sql.find(exp.Sum) is None


@pytest.mark.parametrize("alias", ["", "AS p"])
@pytest.mark.parametrize(
    "aggregations",
    [
        "COUNT(x)",
        "COUNT(*)",
        "COUNT(DISTINCT x)",
        "COUNT_IF(x > 1)",
        "COUNT(x) AS n, MAX(x) AS m",
        "CAST(COUNT(x) AS VARCHAR)",
    ],
)
def test_count_in_a_pivot_in_duckdb_sql(session, aggregations, alias):
    query = f"""
        WITH src AS ({COUNTED})
        SELECT * FROM src {alias} PIVOT ({aggregations} FOR y IN (7 AS a, 9 AS b))
    """
    expected = set(session._conn.execute(query).fetchall())

    df = session.sql(query, dialect="duckdb", qualify=False)

    assert set(df.collect()) == expected
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert set(session._conn.execute(sql).fetchall()) == expected


@pytest.mark.skipif(SQLGLOT_VERSION >= Version("30.24"), reason="SQLGlot can find the pivoted CTE")
@pytest.mark.parametrize(
    "aggregation", ["COALESCE(SUM(x), 0)", "APPROX_COUNT_DISTINCT(x)", "GREATEST(COUNT(x), 0)"]
)
def test_sql_for_a_pivot_with_other_values_in_spark(session, aggregation):
    query = f"WITH src AS ({COUNTED}) SELECT * FROM src AS p PIVOT ({aggregation} FOR y IN (7, 9))"

    df = session.sql(query, qualify=False)

    # DuckDB returns 0 instead of NULL here. An error is better than the wrong rows
    with pytest.raises(OptimizeError):
        df.sql(dialect="duckdb")


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("source", ["cte", "view"])
@pytest.mark.parametrize(
    "function, expected",
    [
        # The parameter can have the name of a column, a table, a value of the pivot or a new one
        ("transform({items}, g -> g.x + 1)", [5, 7]),
        ("transform({items}, p -> p.g + 1)", [2, 3]),
        ("transform({items}, src -> src.g + 1)", [2, 3]),
        ("transform({items}, a -> a.x + 1)", [5, 7]),
        ("transform({items}, z -> z.x + 1)", [5, 7]),
        ("transform({items}, g -> g.g + p.g.x)", [13, 14]),
        ("transform({items}, g -> struct(g.x AS g).g)", [4, 6]),
        ("transform(array({items}), g -> transform(g, g -> g.x + 1)[1])", [7]),
        ("transform(array({items}), g -> filter(g, z -> z.x > g[0].x)[0].x)", [6]),
        ("filter(transform({items}, g -> g.x), g -> g > 4)", [6]),
    ],
)
def test_lambda_next_to_a_pivot_in_spark_sql(session, function, expected, source, qualify):
    if source == "cte" and qualify and SQLGLOT_VERSION < Version("30.24"):
        pytest.skip("SQLGlot can't qualify a pivoted CTE with another name")
    table = "SELECT STRUCT(12 AS x) AS g, 7 AS x, 9 AS y"
    items = "array(struct(4 AS x, 1 AS g), struct(6 AS x, 2 AS g))"
    query = f"SELECT p.g.x AS k, {function.format(items=items)} AS l FROM src AS p {PIVOT}"
    if source == "view":
        session.sql(table).createOrReplaceTempView("src")
    else:
        query = f"WITH src AS ({table}) {query}"

    df = session.sql(query, qualify=qualify)

    assert df.collect() == [(12, expected)]
    for optimize in (True, False):
        sql = df.sql(dialect=DUCKDB_DIALECT, optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [(12, expected)]


def test_lambda_next_to_a_pivot_in_duckdb_sql(session):
    query = f"""
        WITH src AS (SELECT {{'x': 12}} AS g, 7 AS x, 9 AS y)
        SELECT list_transform([{{'x': 4}}, {{'x': 6}}], g -> g.x + 1) AS l FROM src {PIVOT}
    """

    df = session.sql(query, dialect="duckdb")

    # DuckDB takes `g.x` for a field of the column
    assert df.collect() == [([13, 13],)]
    for optimize in (True, False):
        sql = df.sql(dialect=DUCKDB_DIALECT, optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [([13, 13],)]


@pytest.mark.parametrize("value, key", [("x", "y"), ("src.x", "src.y")])
def test_names_next_to_a_pivot_with_the_name_of_its_view(session, value, key):
    session.sql("SELECT 7 AS x, 9 AS y, 1 AS z").createOrReplaceTempView("src")
    session.sql("SELECT 5 AS w").createOrReplaceTempView("o")
    pivot = f"PIVOT (SUM({value}) FOR {key} IN (9 AS n)) AS src"

    df = session.sql(f"SELECT src.z, src.n FROM o CROSS JOIN src {pivot}", qualify=False)

    assert df.collect() == [(1, 7)]
    # SQLGlot can't optimize the names in the pivot in every version
    for optimize in {False, value == "x"}:
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [(1, 7)]
    # DuckDB SQL leaves out the table of the value, but Spark SQL has to have that table
    spark = parse_one(df.sql(dialect="spark", optimize=False), read="spark")
    assert {node.this.table for node in spark.find_all(exp.Sum)} <= {
        "",
        *(table.name for table in spark.find_all(exp.Table)),
    }


@pytest.mark.parametrize("dialect", ["spark", "duckdb"])
@pytest.mark.parametrize("alias", ["src", "src(g, x, y)"])
def test_outer_table_with_the_name_of_a_pivoted_view(session, alias, dialect):
    session.sql(ROWS).createOrReplaceTempView("src")

    df = session.sql(
        f"SELECT src.g FROM src AS {alias} WHERE EXISTS "
        "(SELECT 1 FROM src PIVOT (SUM(x) FOR y IN (7 AS n)) WHERE n = 9 AND src.x = 7)",
        dialect=dialect,
        qualify=False,
    )

    assert df.collect() == [(1,)]
    # SQLGlot can't optimize this
    sql = df.sql(dialect="duckdb", optimize=False)
    assert session._conn.execute(sql).fetchall() == [(1,)]


def test_star_of_a_pivoted_view_in_an_unqualified_query(session):
    session.sql("SELECT 7 AS x, 1 AS z").createOrReplaceTempView("a")

    df = session.sql("SELECT a.* FROM a PIVOT (SUM(x) FOR z IN (1 AS n))", qualify=False)

    # Spark and DuckDB don't agree on the columns of this star
    with pytest.raises(duckdb.BinderException):
        df.collect()
    with pytest.raises(OptimizeError):
        df.sql()


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize(
    "dialect, struct", [("spark", "STRUCT(7 AS z, 7 AS a)"), ("duckdb", "{'z': 7, 'a': 7}")]
)
@pytest.mark.parametrize(
    "query",
    [
        "SELECT a.s.z AS y FROM a",
        "SELECT a.s.z AS y FROM a AS a",
        "SELECT b.s.z AS y FROM a AS b",
        "SELECT s.z AS y FROM a",
        "SELECT a.s.a AS y FROM a",
        "SELECT a.s.z AS y FROM a WHERE a.s.z = 7 ORDER BY a.s.z",
        "SELECT (SELECT MAX(b.x) FROM b WHERE b.x = a.s.z) AS y FROM a",
        "SELECT a.s.z AS y FROM a CROSS JOIN b WHERE b.x = a.s.z",
    ],
)
def test_field_of_a_structure_in_a_cte(session, query, dialect, struct, qualify):
    ctes = f"WITH a AS (SELECT {struct} AS s), b AS (SELECT 7 AS x)"

    df = session.sql(f"{ctes} {query}", dialect=dialect, qualify=qualify)

    assert df.collect() == [(7,)]
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [(7,)]


@pytest.mark.parametrize(
    "source, columns, query",
    [
        # A field of the column `a`
        ("view", "{'x': 7, 'a': {'x': 1}} AS a", "SELECT a.x AS y FROM a"),
        ("view", "1 AS z", "SELECT (SELECT MAX(a.z) FROM o) AS y FROM a"),
        ("cte", "1 AS z", "SELECT (SELECT MAX(a.z) FROM o) AS y FROM a"),
        # A column of a table in the database `a`
        ("view", "{'s': 1} AS t", "SELECT a.t.s AS y FROM a.t CROSS JOIN a"),
        ("cte", "{'s': 1} AS t", "SELECT a.t.s AS y FROM a.t CROSS JOIN a"),
        # A column of the CTE or view
        ("view", "{'x': 7, 'a': {'x': 1}} AS a", "SELECT a.a.x AS y FROM a"),
        ("view", "{'r': {'x': 7}} AS t", "SELECT a.t.r.x AS y FROM a WHERE a.t.r.x = 7"),
        ("view", "7 AS c", "SELECT a.c AS y FROM a CROSS JOIN o"),
        ("cte", "7 AS c", "SELECT a.c AS y FROM a CROSS JOIN o"),
    ],
)
def test_names_of_an_unqualified_query(session, source, columns, query):
    session._conn.execute("CREATE TABLE o AS SELECT {'z': 7, 'c': 1} AS a")
    session.table("o")  # SQLGlot has to know its columns
    session._conn.execute("CREATE SCHEMA a")
    session._conn.execute("CREATE TABLE a.t AS SELECT 7 AS s")
    if source == "view":
        session.sql(f"SELECT {columns}", dialect="duckdb").createOrReplaceTempView("a")
    else:
        query = f"WITH a AS (SELECT {columns}) {query}"

    df = session.sql(query, dialect="duckdb", qualify=False)

    assert df.collect() == [(7,)]
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [(7,)]


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("dialect", ["spark", "duckdb"])
@pytest.mark.parametrize(
    "query",
    [
        "SELECT (SELECT MAX(src.y) FROM src) AS y FROM (SELECT 7 AS y) AS src",
        "SELECT src.y FROM (SELECT 7 AS y) AS src WHERE 7 IN (SELECT src.x * src.y FROM src)",
    ],
)
def test_column_that_only_an_outer_table_with_the_name_of_a_view_has(
    session, query, dialect, qualify
):
    session.sql("SELECT 1 AS x").createOrReplaceTempView("src")

    df = session.sql(query, dialect=dialect, qualify=qualify)

    assert df.collect() == [(7,)]
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [(7,)]


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("dialect", ["spark", "duckdb"])
@pytest.mark.parametrize(
    "query, expected",
    [
        ("SELECT a.s FROM a WHERE EXISTS (SELECT 1 FROM d.a WHERE a.s = 1)", [(1,)]),
        ("SELECT a.s FROM a WHERE EXISTS (SELECT 1 FROM d.a WHERE a.s = 1 AND k = 1)", []),
        ("SELECT (SELECT a.s + a.k FROM d.a) AS n FROM a", [(15,)]),
        ("SELECT a.s FROM a WHERE EXISTS (SELECT 1 FROM d.a WHERE a.t.x = 5)", [(1,)]),
        (
            "SELECT a.s FROM a WHERE EXISTS (SELECT 1 FROM (SELECT 1 AS n) AS o "
            "WHERE EXISTS (SELECT 1 FROM d.a WHERE a.s < a.k))",
            [(1,)],
        ),
        ("SELECT a.a FROM d.b AS a WHERE EXISTS (SELECT 1 FROM a WHERE a.a > a.s)", [(7,)]),
        ("SELECT a.a FROM d.b AS a WHERE EXISTS (SELECT 1 FROM a WHERE a.a = 1)", []),
        (
            "WITH c AS (SELECT 5 AS x) SELECT c.x FROM c "
            "WHERE EXISTS (WITH c AS (SELECT 1 AS y) SELECT 1 FROM c WHERE c.x > c.y)",
            [(5,)],
        ),
        (
            "WITH c AS (SELECT 1 AS g, 7 AS x, 9 AS y) SELECT p.x FROM c AS p WHERE EXISTS "
            "(SELECT 1 FROM c AS p PIVOT (SUM(x) AS n FOR y IN (9 AS b)) WHERE p.x = 7)",
            [(7,)],
        ),
        # SQLFrame doesn't know the columns of the inner table
        (
            "WITH b AS (SELECT 5 AS x) SELECT b.x FROM b WHERE 12 IN (SELECT b.a + b.x FROM d.b)",
            [(5,)],
        ),
        ("SELECT b.s FROM a AS b WHERE EXISTS (SELECT 1 FROM d.b WHERE b.t.x = 5)", [(1,)]),
        (
            "SELECT a.s FROM a WHERE EXISTS (SELECT 1 FROM (SELECT * FROM d.b) AS a "
            "WHERE a.t.x = 5)",
            [(1,)],
        ),
        # Columns of the inner table with the name of an outer table
        ("SELECT a.s FROM a WHERE EXISTS (SELECT 1 FROM a.a WHERE a.a.k = 1)", []),
        ("SELECT a.s FROM a WHERE 7 IN (SELECT a FROM (SELECT 7 AS a) AS a)", [(1,)]),
        ("WITH t AS (SELECT s, t FROM a) SELECT t.s FROM t WHERE 5 IN (SELECT t.x FROM t)", [(1,)]),
        # Two tables with the same name in one query
        ("SELECT a.a.k AS n FROM d.b AS a CROSS JOIN a.a", [(14,)]),
        ("SELECT a.s FROM a CROSS JOIN d.a", [(1,)]),
        (
            "SELECT a.s FROM a CROSS JOIN d.a WHERE 7 IN (SELECT a.a FROM (SELECT * FROM d.b) AS a)",
            [(1,)],
        ),
    ],
)
def test_column_that_only_an_outer_table_with_the_same_name_has(
    session, query, expected, dialect, qualify
):
    for schema in ("a", "d"):
        session._conn.execute(f"CREATE SCHEMA {schema}")
        session._conn.execute(f"CREATE TABLE {schema}.a AS SELECT 14 AS k")
    session._conn.execute("CREATE TABLE d.b AS SELECT 7 AS a")
    session.sql("SELECT 1 AS s, STRUCT(5 AS x) AS t").createOrReplaceTempView("a")

    df = session.sql(query, dialect=dialect, qualify=qualify)

    assert df.collect() == expected
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == expected


@pytest.mark.parametrize(
    "query",
    [
        "SELECT t.x FROM t WHERE t.x = (SELECT MAX(t.x) FROM t)",
        "WITH c AS (SELECT * FROM t) SELECT c.x FROM c WHERE c.x = (SELECT MAX(c.x) FROM c)",
        "SELECT t.x FROM t WHERE t.x = (SELECT MAX(t.s.x) FROM t)",
        "WITH c AS (SELECT t.x, t.s, t.x AS c FROM t) "
        "SELECT c.x FROM c WHERE c.x = (SELECT MAX(c.s.x) FROM c)",
        # Another table, but it has the column
        "SELECT t.x FROM t WHERE t.x = (SELECT MAX(t.x) FROM (SELECT 7 AS x) AS t)",
        # Another table, but the subquery can't read it
        "SELECT o.x FROM (SELECT t.x FROM t WHERE t.x = (SELECT MAX(t.x) FROM t)) AS o "
        "CROSS JOIN (SELECT 1 AS y) AS t",
    ],
)
def test_optimize_a_subquery_with_a_table_name_of_its_outer_query(session, query):
    session._conn.execute("CREATE TABLE t AS SELECT 7 AS x, {'x': 7} AS s")
    if "*" in query:
        # SQLGlot can't optimize it otherwise
        session.table("t")

    df = session.sql(query, qualify=False)

    # The optimizer turns the subquery into a join
    assert "= (" in df.sql(dialect="duckdb", optimize=False)
    assert "= (" not in df.sql(dialect="duckdb")
    assert session._conn.execute(df.sql(dialect="duckdb")).fetchall() == [(7,)]


@pytest.mark.parametrize("source", ["cte", "view"])
@pytest.mark.parametrize(
    "query, expected",
    [
        ("SELECT a.y FROM a, t AS a", (8,)),
        ("SELECT a.x, a.y FROM a, (SELECT 8 AS y) AS a", (7, 8)),
        ("SELECT a.x FROM a WHERE EXISTS (SELECT 1 FROM t AS a, a WHERE a.y = 8)", (7,)),
    ],
)
def test_tables_with_the_same_alias(session, query, expected, source):
    session._conn.execute("CREATE TABLE t AS SELECT 8 AS y")
    if source == "view":
        session.sql("SELECT 7 AS x").createOrReplaceTempView("a")
    else:
        query = f"WITH a AS (SELECT 7 AS x) {query}"

    df = session.sql(query, dialect="duckdb", qualify=False)

    assert df.collect() == [expected]
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [expected]


@pytest.mark.parametrize(
    "query",
    [
        "SELECT x, y FROM (SELECT 7 AS x), (SELECT 8 AS y)",
        "SELECT a.x, a.y FROM (SELECT 7 AS x, 8 AS y) AS a, main.t, d.t",
    ],
)
def test_optimize_tables_without_an_alias(session, query):
    session._conn.execute("CREATE TABLE t AS SELECT 1 AS k")
    session._conn.execute("CREATE SCHEMA d")
    session._conn.execute("CREATE TABLE d.t AS SELECT 1 AS k")

    df = session.sql(query, dialect="duckdb", qualify=False)

    assert df.sql(dialect="duckdb").count("SELECT") < df.sql(optimize=False).count("SELECT")
    assert session._conn.execute(df.sql(dialect="duckdb")).fetchall() == [(7, 8)]


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize(
    "query, expected",
    [
        ("SELECT src.s.x AS y FROM src WHERE EXISTS (SELECT 1 FROM b WHERE src.s.z = b.k)", 8),
        ("SELECT src.s.x AS y FROM src WHERE 7 IN (SELECT src.s.z FROM b)", 8),
        ("SELECT (SELECT MAX(src.s.z) FROM b) AS y FROM src", 7),
        ("SELECT (SELECT MAX((SELECT MAX(src.s.z) FROM b)) FROM b) AS y FROM src", 7),
        ("SELECT (SELECT MAX((SELECT MAX(src.w) FROM b)) FROM b) AS y FROM src", 9),
        ("SELECT (SELECT MAX(n.r) FROM (SELECT src.w AS r FROM b) AS n) AS y FROM src", 9),
        ("SELECT src.w AS y FROM src WHERE 9 IN (SELECT b.k FROM b UNION SELECT src.w FROM b)", 9),
        ("SELECT src.w AS y FROM src WHERE 7 IN (SELECT src.s.z FROM main.b, d.b LIMIT 1)", 9),
    ],
)
def test_outer_cte_next_to_a_table_with_unknown_columns(session, query, expected, qualify):
    if qualify and "src.s" in query and Version("30.10") <= SQLGLOT_VERSION < Version("30.22"):
        pytest.skip("SQLGlot takes this for a field of the other table when it reads the query")
    session._conn.execute("CREATE TABLE b AS SELECT 7 AS k")
    session._conn.execute("CREATE SCHEMA d")
    session._conn.execute("CREATE TABLE d.b AS SELECT 7 AS k")
    query = f"WITH src AS (SELECT {{'x': 8, 'z': 7}} AS s, 9 AS w) {query}"

    df = session.sql(query, dialect="duckdb", qualify=qualify)

    assert df.collect() == [(expected,)]
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [(expected,)]


@pytest.mark.parametrize(
    "query, expected",
    [
        ("SELECT (SELECT MAX(o.o.x) FROM b) AS y FROM o", 7),
        ("SELECT o.x AS y FROM o WHERE 7 IN (SELECT n.x FROM (SELECT o.x FROM c) AS n)", 9),
        ("SELECT o.x AS y FROM o WHERE 7 IN (SELECT n.x FROM (SELECT o.x FROM c, b) AS n)", 9),
        ("SELECT o.x AS y FROM o WHERE EXISTS (SELECT 1 FROM b WHERE 7 IN (SELECT o.x FROM c))", 9),
    ],
)
def test_structure_with_the_name_of_a_cte(session, query, expected):
    session._conn.execute("CREATE TABLE b AS SELECT 1 AS k")
    ctes = "o AS (SELECT {'x': 7} AS o, 9 AS x), c AS (SELECT {'x': 7} AS o)"

    df = session.sql(f"WITH {ctes} {query}", dialect="duckdb", qualify=False)

    assert df.collect() == [(expected,)]
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [(expected,)]


@pytest.mark.parametrize(
    "query, version",
    [
        (
            "WITH o AS (SELECT 9 AS x) "
            "SELECT n.x + o.x AS y FROM (SELECT o.x FROM b WHERE o.x > 1) AS n CROSS JOIN o",
            "30.22",
        ),
        (
            "WITH c AS (SELECT 16 AS x) SELECT o.x FROM c AS o WHERE EXISTS "
            "(SELECT 1 FROM b WHERE o.x = 7 UNION ALL SELECT 1 FROM b WHERE o.x = 7)",
            "30.22",
        ),
        (
            "WITH o AS (SELECT 9 AS w) "
            "SELECT o.w + (SELECT MAX(n.x) FROM (SELECT o.x FROM b) AS n) AS x FROM o",
            "30.22",
        ),
        (
            "WITH c AS (SELECT * FROM b) "
            "SELECT c.o.x + 9 AS x FROM c WHERE EXISTS (SELECT 1 FROM b WHERE c.o.x = b.o.x)",
            "30.21",
        ),
        (
            "WITH o AS (SELECT 16 AS x) SELECT o.x FROM o WHERE EXISTS "
            "(SELECT 1 FROM b WHERE EXISTS (SELECT 1 FROM b WHERE o IS NOT NULL))",
            "30.10",
        ),
    ],
)
def test_unknown_column_with_the_name_of_another_table(session, query, version):
    session._conn.execute("CREATE TABLE b AS SELECT {'x': 7} AS o")

    df = session.sql(query, qualify=False)

    assert df.collect() == [(16,)]
    # From this version on, SQLGlot takes it for a column of the other table or raises an error
    for optimize in {False, SQLGLOT_VERSION < Version(version)}:
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [(16,)]


@pytest.mark.parametrize("is_nested", [False, True])
@pytest.mark.parametrize(
    "query, qualify",
    [
        ("SELECT c.x FROM c WHERE EXISTS (SELECT 1 FROM d WHERE d.c + 6 = c.s.z)", False),
        ("SELECT m[1] AS x FROM c WHERE EXISTS (SELECT 1 FROM d WHERE d.c + 6 = c.s.z)", False),
        *(
            (
                "SELECT c.x FROM c WHERE EXISTS "
                "(SELECT 1 FROM d WHERE EXISTS (SELECT 1 FROM d AS e WHERE e.c + 15 = c.x))",
                qualify,
            )
            for qualify in (True, False)
        ),
    ],
)
def test_outer_cte_next_to_a_column_with_its_name(session, query, qualify, is_nested):
    if query.count("EXISTS") == 2 and Version(duckdb.__version__) < Version("2"):
        pytest.skip("DuckDB can only find a field of the column")
    ctes = "c AS (SELECT 16 AS x, STRUCT(7 AS z) AS s, MAP(1, 16) AS m), d AS (SELECT 1 AS c)"
    query = f"WITH {ctes} {query}"
    if is_nested:
        query = f"SELECT n.x FROM ({query}) AS n"

    df = session.sql(query, qualify=qualify)

    assert df.collect() == [(16,)]
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [(16,)]


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize(
    "query",
    [
        "SELECT c.x FROM c WHERE 7 IN (SELECT c.s.z FROM b)",
        "SELECT (SELECT MAX((SELECT MAX(c.x) FROM b)) FROM b) AS x FROM c",
        "SELECT c.x FROM c WHERE 7 IN (SELECT c.s.z FROM main.b, a.b LIMIT 1)",
        "SELECT c.x FROM c WHERE EXISTS (SELECT 1 FROM d WHERE d.c + 6 = c.s.z)",
    ],
)
def test_outer_cte_of_a_nested_query_in_duckdb_sql(session, query, qualify):
    session._conn.execute("CREATE TABLE b AS SELECT 7 AS k")
    session._conn.execute("CREATE SCHEMA a")
    session._conn.execute("CREATE TABLE a.b AS SELECT 7 AS k")
    ctes = "c AS (SELECT 16 AS x, {'z': 7} AS s), d AS (SELECT 1 AS c)"

    df = session.sql(
        f"SELECT n.x FROM (WITH {ctes} {query}) AS n", dialect="duckdb", qualify=qualify
    )

    assert df.collect() == [(16,)]
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [(16,)]


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("is_nested", [True, False])
def test_structure_with_the_name_of_an_outer_cte(session, is_nested, qualify):
    query = (
        "WITH o AS (SELECT 5 AS x), c AS (SELECT {'x': {'z': 7}} AS o) "
        "SELECT (SELECT MAX(o.x.z) FROM c) AS y FROM o"
    )
    if is_nested:
        query = f"SELECT n.y FROM ({query}) AS n"

    df = session.sql(query, dialect="duckdb", qualify=qualify)

    assert df.collect() == [(7,)]
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [(7,)]


@pytest.mark.parametrize("qualify", [True, False])
def test_optimize_a_filter_on_a_column_with_the_name_of_an_outer_cte(session, qualify):
    df = session.sql(
        "WITH c AS (SELECT 7 AS id), o AS (SELECT 7 AS c) "
        "SELECT c.id FROM c WHERE EXISTS (SELECT 1 FROM o WHERE o.c = c.id)",
        qualify=qualify,
    )

    assert df.collect() == [(7,)]
    assert "EXISTS" in df.sql(dialect="duckdb", optimize=False)
    assert "EXISTS" not in df.sql(dialect="duckdb")
    assert session._conn.execute(df.sql(dialect="duckdb")).fetchall() == [(7,)]


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("dialect", ["spark", "duckdb"])
@pytest.mark.parametrize(
    "query, expected",
    [
        ("SELECT * FROM a.t", (7, 8)),
        ("SELECT t.* FROM a.t", (7, 8)),
        ("SELECT o.* FROM a.t AS o CROSS JOIN t", (7, 8)),
        ("SELECT y FROM a.t", (8,)),
        ("SELECT t.y FROM a.t", (8,)),
        ("SELECT y FROM t.t", (4,)),
        ("SELECT o.y, t.x FROM a.t AS o CROSS JOIN t", (8, 1)),
        ("SELECT s.t.x AS y FROM s CROSS JOIN a.t AS o", (5,)),
        ("SELECT s.t.x AS y FROM s CROSS JOIN a.t", (5,)),
        ("SELECT s.o.x AS y FROM s CROSS JOIN a.t AS o", (5,)),
        ("SELECT s.o.x AS y FROM s CROSS JOIN s.t AS o", (5,)),
        ("SELECT s.p.t.x AS y FROM s CROSS JOIN a.t", (5,)),
        ("SELECT s.a.t.x AS y FROM s CROSS JOIN a.t", (5,)),
        # The columns of the subquery aren't those of the outer query
        ("SELECT x FROM t WHERE x NOT IN (SELECT x FROM a.t)", (1,)),
        ("SELECT o.x FROM t AS o WHERE o.x NOT IN (SELECT x FROM a.t)", (1,)),
        ("SELECT o.x FROM t AS o WHERE o.x < (SELECT MAX(x) FROM a.t)", (1,)),
        ("SELECT o.x FROM a.t AS o WHERE o.x NOT IN (SELECT x FROM r)", (7,)),
        ("SELECT o.x FROM a.t AS o WHERE o.x NOT IN (SELECT x FROM a.r)", (7,)),
    ],
)
def test_columns_of_a_table_in_a_database_with_the_name_of_a_view(
    session, query, expected, dialect, qualify
):
    for schema in ("a", "s", "t"):
        session._conn.execute(f"CREATE SCHEMA {schema}")
    session._conn.execute("CREATE TABLE a.t AS SELECT 7 AS x, 8 AS y")
    session._conn.execute("CREATE TABLE s.t AS SELECT 7 AS x")
    session._conn.execute("CREATE TABLE t.t AS SELECT 3 AS x, 4 AS y")
    session._conn.execute("CREATE TABLE a.r AS SELECT 5 AS x")
    session._conn.execute("CREATE TABLE r AS SELECT 5 AS x")
    fields = "{'x': 5} AS t, {'x': 5} AS o, {'t': {'x': 5}} AS p, {'t': {'x': 5}} AS a"
    session._conn.execute(f"CREATE TABLE s AS SELECT {fields}")
    session.sql("SELECT 1 AS x").createOrReplaceTempView("t")

    df = session.sql(query, dialect=dialect, qualify=qualify)

    assert df.collect() == [expected]
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [expected]


def test_temporary_table_next_to_a_table_with_the_name_of_a_view(session):
    session._conn.execute("CREATE SCHEMA a")
    session._conn.execute("CREATE TABLE a.t AS SELECT 7 AS x")
    session._conn.execute("CREATE TEMP TABLE r AS SELECT 5 AS x")
    session.sql("SELECT 1 AS y").createOrReplaceTempView("t")
    query = "SELECT o.x FROM a.t AS o WHERE x NOT IN (SELECT x FROM r)"

    # The catalog doesn't know the columns of `r`, which must not become those of `o`
    with pytest.raises(OptimizeError, match="resolve"):
        session.sql(query)
    assert session.sql(query, qualify=False).collect() == [(7,)]


def test_map_next_to_a_table_in_a_database_with_the_name_of_a_view(session):
    session._conn.execute("CREATE SCHEMA a")
    session._conn.execute("CREATE TABLE a.t AS SELECT 7 AS x")
    session._conn.execute("CREATE TABLE s AS SELECT MAP {0: 5, 1: 6} AS m")
    session.table("s")  # SQLFrame has to know that this is a map
    session.sql("SELECT array(8, 9) AS m").createOrReplaceTempView("t")

    df = session.sql("SELECT m[0] AS y FROM a.t AS o CROSS JOIN s", qualify=False)

    assert df.collect() == [(5,)]
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [(5,)]


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("dialect", ["spark", "duckdb"])
@pytest.mark.parametrize("source", ["view", "cte", "database"])
@pytest.mark.parametrize(
    "query, expected",
    [
        ("SELECT d.t.x AS n FROM d.t WHERE EXISTS (SELECT 1 FROM t WHERE t.x = d.t.x)", [(1,)]),
        ("SELECT d.t.x AS n FROM d.t WHERE NOT EXISTS (SELECT 1 FROM t WHERE t.x = d.t.x)", [(3,)]),
        ("SELECT d.t.x AS n FROM d.t WHERE d.t.x NOT IN (SELECT t.x FROM t)", [(3,)]),
        (
            "SELECT d.t.x AS n FROM d.t WHERE EXISTS (SELECT 1 FROM (SELECT 5 AS y) AS o "
            "WHERE EXISTS (SELECT 1 FROM t WHERE t.x = d.t.x))",
            [(1,)],
        ),
        (
            "SELECT (SELECT MAX(t.y) FROM t WHERE t.x = d.t.x) AS n FROM d.t ORDER BY d.t.x",
            [(5,), (None,)],
        ),
        (
            "SELECT u.x AS n FROM d.t JOIN d.t AS u ON u.x = d.t.x "
            "WHERE EXISTS (SELECT 1 FROM t WHERE t.x = d.t.x)",
            [(1,)],
        ),
    ],
)
def test_outer_table_with_the_name_of_another_table(
    session, query, expected, source, dialect, qualify
):
    for schema in ("d", "e"):
        session._conn.execute(f"CREATE SCHEMA {schema}")
    session._conn.execute("CREATE TABLE d.t AS SELECT * FROM (VALUES (1), (3)) AS v(x)")
    rows = "SELECT v.x, v.y FROM (VALUES (1, 5), (2, 6)) AS v(x, y)"
    if source == "view":
        session.sql(rows).createOrReplaceTempView("t")
    elif source == "cte":
        query = f"WITH t AS ({rows}) {query}"
    else:
        session._conn.execute(f"CREATE TABLE e.t AS {rows}")
        query = query.replace("FROM t ", "FROM e.t ").replace("FROM t)", "FROM e.t)")

    df = session.sql(query, dialect=dialect, qualify=qualify)

    assert df.collect() == expected
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == expected


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("dialect", ["spark", "duckdb"])
@pytest.mark.parametrize(
    "query, expected",
    [
        # The table comes first
        ("SELECT d.r.t.x AS n FROM d.r CROSS JOIN d.o AS d", 5),
        ("SELECT (SELECT MAX(d.r.t.x) FROM d.r) AS n FROM d.o AS d", 5),
        ("SELECT (SELECT MAX(d.r.t.x) FROM d.r) AS n FROM d.o AS d CROSS JOIN t", 5),
        ("SELECT (SELECT MAX(d.r.t.x) FROM d.t) AS n FROM d.r", 5),
        ("WITH d AS (SELECT t FROM r) SELECT (SELECT MAX(d.t.x) FROM d.t) AS n FROM d", 2),
        # The query itself comes before its outer query
        ("SELECT (SELECT MAX(d.t.x) FROM r AS d) AS n FROM d.t", 7),
        ("WITH d AS (SELECT t FROM r) SELECT (SELECT MAX(d.t.x) FROM d) AS n FROM d.t", 7),
        ("SELECT (SELECT MAX(d.r.t.x) FROM d.o AS d) AS n FROM d.r", 9),
        # A table with an alias doesn't have its full name
        ("SELECT (SELECT MAX(d.t.x) FROM d.t AS t) AS n FROM r AS d", 7),
        # Inner table has unknown columns with the same base name as outer full-named table
        ("SELECT (SELECT MAX(d.d.t.x) FROM e.d) AS n FROM d.d", 5),
        # Inner non-struct column falls back to outer full-named table
        (
            "WITH d AS (SELECT 1 AS r) SELECT d.r.t.x AS n FROM d.r WHERE EXISTS (SELECT 1 FROM d WHERE d.r.t.x = 5)",
            5,
        ),
        # Inner column with the name of an outer table in a field access
        ("SELECT r.t.x AS n FROM r WHERE EXISTS (SELECT 1 FROM t WHERE r.t.x = 7)", 7),
        # The table `t` isn't meant
        ("SELECT r.t.x AS n FROM r CROSS JOIN t", 7),
        ("SELECT (SELECT MAX(r.t.x) FROM r) AS n FROM t", 7),
        ("SELECT (SELECT MAX(r.q.t.z) FROM r) AS n FROM t", 8),
    ],
)
def test_field_with_the_names_of_a_table(session, query, expected, dialect, qualify):
    session._conn.execute("CREATE SCHEMA d")
    session._conn.execute("CREATE SCHEMA e")
    session._conn.execute("CREATE TABLE d.t AS SELECT 2 AS x")
    session._conn.execute("CREATE TABLE d.r AS SELECT {'x': 5} AS t")
    session._conn.execute("CREATE TABLE d.d AS SELECT {'x': 5} AS t")
    session._conn.execute("CREATE TABLE e.d AS SELECT 3 AS y")
    session._conn.execute("CREATE TABLE d.o AS SELECT {'t': {'x': 9}} AS r")
    session._conn.execute("CREATE TABLE r AS SELECT {'x': 7} AS t, {'t': {'z': 8}} AS q")
    session.sql("SELECT 1 AS x, 4 AS r").createOrReplaceTempView("t")

    df = session.sql(query, dialect=dialect, qualify=qualify)

    assert df.collect() == [(expected,)]
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [(expected,)]


def test_outer_table_in_a_database_with_the_name_of_a_view(session):
    session._conn.execute("CREATE SCHEMA a")
    session._conn.execute("CREATE TABLE a.t AS SELECT 7 AS s")
    session.sql("SELECT 1 AS t").createOrReplaceTempView("a")
    query = "SELECT s FROM a.t WHERE EXISTS (SELECT 1 FROM a WHERE a.t.s = 7)"

    # SQLGlot can't optimize this
    assert session.sql(query, qualify=False).collect() == [(7,)]


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("dialect", ["spark", "duckdb"])
def test_exists_reading_a_later_cte_is_not_pushed_into_an_earlier_view(session, dialect, qualify):
    session._conn.execute("CREATE TABLE a AS SELECT 1 AS k")
    session.table("a")
    session.sql("SELECT 14 AS x").createOrReplaceTempView("s")
    query = (
        "WITH c AS (SELECT DISTINCT k FROM a) "
        "SELECT s.x AS z FROM s AS s WHERE EXISTS (SELECT 1 FROM c WHERE s.x > 0)"
    )

    df = session.sql(query, dialect=dialect, qualify=qualify)

    assert df.collect() == [(14,)]
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [(14,)]


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("dialect", ["spark", "duckdb"])
@pytest.mark.parametrize(
    "query, expected",
    [
        ("SELECT a.x AS y FROM {subquery} CROSS JOIN a", (1,)),
        ("SELECT a.x AS y, n.x AS z FROM a CROSS JOIN {subquery}", (1, 2)),
        ("SELECT a.x AS y, (SELECT MAX(n.x) FROM {subquery}) AS z FROM a", (1, 2)),
        (
            "WITH a AS (SELECT 3 AS x) SELECT a.x AS y, n.x AS z FROM a CROSS JOIN {subquery}",
            (3, 2),
        ),
        ("WITH b AS (SELECT n.x FROM {subquery}) SELECT a.x AS y, b.x AS z FROM a, b", (1, 2)),
        (
            "SELECT n.x AS y, m.x AS z FROM {subquery} "
            "CROSS JOIN (WITH a AS (SELECT 3 AS x) SELECT a.x FROM a) AS m",
            (2, 3),
        ),
    ],
)
def test_subquery_with_a_cte_of_the_same_name(session, query, expected, dialect, qualify):
    session.sql("SELECT 1 AS x").createOrReplaceTempView("a")
    query = query.format(subquery="(WITH a AS (SELECT 2 AS x) SELECT a.x FROM a) AS n")

    df = session.sql(query, dialect=dialect, qualify=qualify)

    assert df.collect() == [expected]
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [expected]


@pytest.mark.parametrize("dialect", ["duckdb", "mysql", "snowflake"])
def test_name_of_a_cte_after_a_nested_query(session, dialect):
    query = (
        "WITH Src AS (SELECT 1 AS x) "
        "SELECT n.x FROM (WITH dep AS (SELECT src.x FROM src) SELECT dep.x FROM dep) AS n"
    )

    df = session.sql(query, dialect=dialect, qualify=False)

    assert df.select("src.x").collect() == [(1,)]


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("source", ["src AS (SELECT 12 AS g)", "src(g) AS (SELECT 12)", "view"])
@pytest.mark.parametrize(
    "query, expected",
    [
        ("SELECT transform({items}, src -> src.g + 1) AS l FROM src", ([5, 7],)),
        ("SELECT g, transform({items}, src -> src.g + 1) AS l FROM src", (12, [5, 7])),
        ("SELECT src.g, transform({items}, src -> src.g + g) AS l FROM src", (12, [16, 18])),
        (
            "SELECT transform(array({items}), z -> transform(z, src -> src.g + 1)) AS l FROM src",
            ([[5, 7]],),
        ),
        (
            "SELECT transform({items}, src -> transform(array(1), z -> src.g + z)) AS l FROM src",
            ([[5], [7]],),
        ),
        (
            "SELECT g, transform(array({items}), src -> transform(src, src -> src.g + 1)) AS l FROM src",
            (12, [[5, 7]]),
        ),
    ],
)
def test_lambda_with_the_name_of_a_table(session, query, expected, source, qualify):
    query = query.format(items="array(struct(4 AS g), struct(6 AS g))")
    if source == "view":
        session.sql("SELECT 12 AS g").createOrReplaceTempView("src")
    else:
        query = f"WITH {source} {query}"

    df = session.sql(query, qualify=qualify)

    assert df.collect() == [expected]
    for optimize in (True, False):
        sql = df.sql(dialect=DUCKDB_DIALECT, optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [expected]


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("source", ["cte", "view"])
@pytest.mark.parametrize(
    "query, expected",
    [
        ("SELECT list_transform(src.items, src -> src.g + 1) AS l FROM src", ([13, 13],)),
        ("SELECT g, list_transform(items, src -> src.g + 1) AS l FROM src", (12, [13, 13])),
        ("SELECT list_transform(o.items, o -> o.g + 1) AS l FROM src AS o", ([13, 13],)),
        (
            "SELECT list_transform(d.items, d -> d.g + 1) AS l FROM (SELECT * FROM src) AS d",
            ([13, 13],),
        ),
        (
            "SELECT list_transform([items], z -> list_transform(z, src -> src.g + 1)) AS l FROM src",
            ([[13, 13]],),
        ),
        ("SELECT list_transform(src.items, src -> src.z + 1) AS l FROM src", ([5, 7],)),
    ],
)
def test_lambda_with_the_name_of_a_table_in_duckdb_sql(session, query, expected, source, qualify):
    # DuckDB looks for a column of the table first
    table = "SELECT 12 AS g, [{'g': 4, 'z': 4}, {'g': 6, 'z': 6}] AS items"
    if source == "view":
        session.sql(table, dialect="duckdb").createOrReplaceTempView("src")
    else:
        query = f"WITH src AS ({table}) {query}"

    df = session.sql(query, dialect="duckdb", qualify=qualify)

    assert df.collect() == [expected]
    for optimize in (True, False):
        sql = df.sql(dialect=DUCKDB_DIALECT, optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [expected]


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize(
    "query",
    [
        "SELECT transform(items, src -> src.g + 1) AS l FROM src",
        "SELECT transform(src.items, src -> src.g + 1) AS l FROM src",
        "WITH a AS (SELECT g, items FROM src) SELECT transform(items, a -> a.g + 1) AS l FROM a",
    ],
)
def test_lambda_with_the_name_of_a_table_in_trino_sql(session, query, qualify):
    table = "SELECT 12 AS g, [{'g': 4}, {'g': 6}] AS items"
    session.sql(table, dialect="duckdb").createOrReplaceTempView("src")

    df = session.sql(query, dialect="trino", qualify=qualify)

    assert df.collect() == [([5, 7],)]
    for optimize in (True, False):
        sql = df.sql(dialect=DUCKDB_DIALECT, optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [([5, 7],)]


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("source", ["cte", "view"])
def test_lambda_next_to_a_field_of_a_structure(session, source, qualify):
    table = "SELECT STRUCT(7 AS z) AS s"
    items = "array(struct(struct(4 AS z) AS s))"
    query = f"SELECT a.s.z AS z, transform({items}, a -> a.s.z + 1) AS l FROM a WHERE a.s.z = 7"
    if source == "view":
        session.sql(table).createOrReplaceTempView("a")
    else:
        query = f"WITH a AS ({table}) {query}"

    df = session.sql(query, qualify=qualify)

    assert df.collect() == [(7, [5])]
    for optimize in (True, False):
        sql = df.sql(dialect=DUCKDB_DIALECT, optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [(7, [5])]


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("source", ["cte", "view"])
@pytest.mark.parametrize("alias", ["", " AS src(g, x, y)"])
def test_grouping_column_of_an_unpivoted_table(session, alias, source, qualify):
    query = f"SELECT src.g, n, v FROM src{alias} UNPIVOT (v FOR n IN (x, y)) ORDER BY g, n"
    if source == "view":
        session.sql(ROWS).createOrReplaceTempView("src")
    else:
        query = f"WITH src AS ({ROWS}) {query}"
    expected = [(1, "x", 7), (1, "y", 9), (2, "x", 9), (2, "y", 7)]

    df = session.sql(query, qualify=qualify)

    assert df.collect() == expected
    # SQLGlot can't optimize an UNPIVOT that `qualify` or the query gives a name
    for optimize in {False, not (qualify or alias)}:
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == expected


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("dialect", ["spark", "duckdb"])
@pytest.mark.parametrize("source", ["cte", "view"])
@pytest.mark.parametrize(
    "table, condition, expected",
    [
        ("SELECT 4 AS x", "EXISTS (WITH src AS (SELECT 7 AS x) SELECT src.x FROM src)", [(4,)]),
        (
            "SELECT 4 AS x",
            "EXISTS (WITH src AS (SELECT 7 AS x) SELECT src.x FROM src WHERE src.x = 7)",
            [(4,)],
        ),
        (
            "SELECT 4 AS x",
            "EXISTS (WITH src AS (SELECT 7 AS x) SELECT src.x FROM src WHERE src.x = 4)",
            [],
        ),
        (
            "SELECT 4 AS x",
            "EXISTS (WITH src AS (SELECT 7 AS x WHERE FALSE) SELECT src.x FROM src)",
            [],
        ),
        (
            "SELECT 4 AS x WHERE FALSE",
            "EXISTS (WITH src AS (SELECT 7 AS x) SELECT src.x FROM src)",
            [],
        ),
        (
            "SELECT 4 AS x",
            "src.x + 3 IN (WITH src AS (SELECT 7 AS x) SELECT src.x FROM src)",
            [(4,)],
        ),
        ("SELECT 4 AS x", "EXISTS (SELECT 1 FROM (SELECT 7 AS x) AS src WHERE src.x = 7)", [(4,)]),
        (
            "SELECT src.x FROM (SELECT 4 AS x) AS src",
            "EXISTS (SELECT 1 FROM (SELECT 7 AS x) AS src WHERE src.x = 7)",
            [(4,)],
        ),
        (
            "SELECT 4 AS x",
            "(src.x < 0 AND src.x > 9) OR EXISTS (SELECT 1 FROM (SELECT 7 AS x) AS src "
            "WHERE src.x = 7)",
            [(4,)],
        ),
        (
            "SELECT 4 AS x",
            # SQLGlot doesn't normalize a condition as long as this one
            f"({' AND '.join(f'src.x <> {n}' for n in range(10, 22))} "
            "AND src.x + 3 IN (WITH src AS (SELECT 7 AS x) SELECT src.x FROM src)) "
            f"OR ({' AND '.join(f'src.x <> {n}' for n in range(30, 42))} AND src.x > 5)",
            [(4,)],
        ),
    ],
)
def test_subquery_with_the_name_of_an_outer_table(
    session, table, condition, expected, source, dialect, qualify
):
    query = f"SELECT src.x FROM src WHERE {condition}"
    if source == "view":
        session.sql(table).createOrReplaceTempView("src")
    else:
        query = f"WITH src AS ({table}) {query}"

    df = session.sql(query, dialect=dialect, qualify=qualify)

    assert df.collect() == expected
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == expected


def test_filters_next_to_a_subquery_with_the_name_of_an_outer_table(session):
    rows = "SELECT DISTINCT r.x FROM VALUES (4), (5), (6) AS r(x)"
    query = (
        f"WITH src AS ({rows}) SELECT src.x FROM src WHERE src.x > 4 "
        f"AND EXISTS (SELECT 1 FROM ({rows}) AS src WHERE src.x < 5)"
    )

    df = session.sql(query)

    assert sorted(df.collect()) == [(5,), (6,)]
    sql = df.sql(dialect="duckdb", optimize=True, pretty=False)
    # SQLGlot still moves each filter into the query that it filters
    assert '"r"."x" > 4' in sql and '"r"."x" < 5' in sql
    assert sorted(session._conn.execute(sql).fetchall()) == [(5,), (6,)]


@pytest.mark.parametrize("dialect", ["spark", "duckdb"])
@pytest.mark.parametrize("clause", ["CROSS JOIN {} WHERE", "JOIN {} ON"])
@pytest.mark.parametrize("columns", ["a.n", "a.n, b.x"])
@pytest.mark.parametrize(
    "source, x",
    [
        ("b", 4),
        ("(SELECT b.x + 1 AS x FROM b) AS b", 5),
        ("(SELECT b.x FROM (SELECT b.x + 1 AS x FROM b) AS b) AS b", 5),
    ],
)
def test_subquery_with_the_name_of_a_joined_table(session, source, x, columns, clause, dialect):
    session._conn.execute("CREATE TABLE a AS SELECT 1 AS n")
    session._conn.execute("CREATE TABLE b AS SELECT 4 AS x, 5 AS y")
    session.table("a")  # Adds its columns to the schema
    session.table("b")
    query = (
        f"SELECT {columns} FROM a {clause.format(source)} "
        "EXISTS (SELECT 1 FROM b WHERE b.x = 4 AND b.y = 5)"
    )
    expected = [(1, x) if "b.x" in columns else (1,)]

    df = session.sql(query, dialect=dialect)

    assert df.collect() == expected
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == expected


@pytest.mark.skipif(SQLGLOT_VERSION < Version("30.38"), reason="SQLGlot joins the subquery")
@pytest.mark.parametrize("source", ["cte", "table"])
def test_filter_on_a_joined_table_next_to_a_subquery_that_reads_it(session, source):
    tables = {
        "a": "SELECT 1 AS k, 4 AS x UNION ALL SELECT 2, 5",
        "b": "SELECT 1 AS k, 7 AS y UNION ALL SELECT 2, 9",
    }
    query = (
        "SELECT a.x FROM a JOIN b ON a.k = b.k "
        "WHERE b.y >= (SELECT DISTINCT b.y FROM b WHERE b.k = 2)"
    )
    if source == "cte":
        query = f"WITH {', '.join(f'{name} AS ({sql})' for name, sql in tables.items())} {query}"
    else:
        for name, sql in tables.items():
            session._conn.execute(f"CREATE TABLE {name} AS {sql}")
            session.table(name)  # Adds its columns to the schema

    df = session.sql(query)

    assert df.collect() == [(5,)]
    sql = df.sql(dialect="duckdb", optimize=True, pretty=False)
    # SQLGlot still moves the filter into the join
    assert 'AND "b"."y" >= (SELECT DISTINCT' in sql
    assert session._conn.execute(sql).fetchall() == [(5,)]


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize(
    "dialect, subquery",
    [
        ("spark", f"SELECT 1 AS n FROM src {PIVOT} WHERE src.x = 7"),
        ("duckdb", f"SELECT 1 AS n FROM src {PIVOT} WHERE src.x = 7"),
        ("spark", f"WITH c AS (SELECT 1 AS n FROM src {PIVOT} WHERE src.x = 7) SELECT 1 FROM c"),
    ],
)
def test_filter_on_an_outer_table_next_to_a_pivot(session, dialect, subquery, qualify):
    query = f"WITH src AS ({ROWS}) SELECT src.g FROM src WHERE EXISTS ({subquery})"

    df = session.sql(query, dialect=dialect, qualify=qualify)

    assert df.collect() == [(1,)]
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [(1,)]


# SQLGlot can't qualify `src.x` next to a pivot of a view
@pytest.mark.parametrize("source, qualify", [("cte", True), ("cte", False), ("view", False)])
@pytest.mark.parametrize(
    "dialect, outer, condition, expected",
    [
        # The pivot uses `x`, so this is the one of the outer table
        ("spark", "o AS src", "src.x = 9", [(4,)]),
        ("duckdb", "o AS src", "src.x = 9", [(4,)]),
        # In DuckDB, the name of a pivoted table can only be the one of an outer table
        ("duckdb", "o AS src", "src.g > 3", [(4,)]),
        ("duckdb", "(SELECT * FROM o) AS src", "src.g > 3", [(4,)]),
        ("duckdb", "o AS src JOIN o AS p ON p.g = src.g", "src.g > 3 AND src.x = 9", [(4,)]),
    ],
)
def test_filter_on_another_outer_table_next_to_a_pivot(
    session, dialect, outer, condition, expected, source, qualify
):
    ctes = "WITH o AS (SELECT 3 AS g, 8 AS x UNION ALL SELECT 4, 9)"
    if source == "view":
        session.sql(ROWS).createOrReplaceTempView("src")
    else:
        ctes += f", src AS ({ROWS})"
    query = (
        f"{ctes} SELECT src.g FROM {outer} WHERE EXISTS "
        f"(SELECT 1 FROM src {PIVOT} WHERE {condition})"
    )

    df = session.sql(query, dialect=dialect, qualify=qualify)

    assert df.collect() == expected
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == expected


@pytest.mark.parametrize("source, qualify", [("cte", True), ("cte", False), ("view", False)])
def test_filter_on_an_outer_table_in_a_nested_subquery(session, source, qualify):
    query = (
        f"SELECT o.n FROM (SELECT 1 AS n UNION ALL SELECT 2) AS o WHERE o.n IN (SELECT "
        f"MAX((SELECT COUNT(*) FROM src {PIVOT} WHERE src.g > 0 AND src.x > 0)) FROM src)"
    )
    if source == "view":
        session.sql(ROWS).createOrReplaceTempView("src")
    else:
        query = f"WITH src AS ({ROWS}) {query}"

    df = session.sql(query, dialect="duckdb", qualify=qualify)

    assert df.collect() == [(2,)]
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [(2,)]


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize(
    "query, expected",
    [
        (
            "SELECT a.y FROM a WHERE EXISTS (WITH c AS (SELECT a.x + b.x AS z FROM b) "
            "SELECT c.z FROM c WHERE c.z > 8)",
            [(5,)],
        ),
        (
            "SELECT a.y FROM a WHERE EXISTS (SELECT c.z FROM (SELECT DISTINCT a.x + b.x AS z "
            "FROM b) AS c WHERE c.z > 8)",
            [(5,)],
        ),
        (
            "SELECT (SELECT MAX(c.z) FROM (SELECT b.x AS z) AS c) AS y "
            "FROM (SELECT a.x + 20 AS x FROM b CROSS JOIN a) AS b ORDER BY 1",
            [(22,), (24,)],
        ),
    ],
)
def test_outer_table_in_a_nested_query(session, query, expected, qualify):
    query = f"WITH a AS (SELECT 2 AS x, 3 AS y UNION ALL SELECT 4, 5), b AS (SELECT 5 AS x) {query}"

    df = session.sql(query, qualify=qualify)

    assert df.collect() == expected
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == expected


def test_struct_field_next_to_a_pivot_in_optimized_sql(session):
    query = (
        "WITH src AS (SELECT STRUCT(12 AS x) AS g, 7 AS x, 9 AS y) "
        f"SELECT p.g.x + 1 + 1 AS k FROM src AS p {PIVOT}"
    )

    df = session.sql(query, qualify=False)

    assert df.collect() == [(14,)]
    sql = df.sql(dialect="duckdb", optimize=True, pretty=False)
    assert '"g"."x" + 2' in sql
    assert session._conn.execute(sql).fetchall() == [(14,)]


def test_outer_table_in_a_nested_query_that_sqlglot_can_merge(session):
    query = (
        "WITH a AS (SELECT 2 AS x, 3 AS y UNION ALL SELECT 4, 5), b AS (SELECT 5 AS x) SELECT a.y "
        "FROM a WHERE (SELECT MAX(c.z) FROM (SELECT a.x + b.x AS z FROM b) AS c) > 8"
    )

    df = session.sql(query)

    assert df.collect() == [(5,)]
    sql = df.sql(dialect="duckdb", optimize=True, pretty=False)
    assert 'MAX("a"."x" + "b"."x")' in sql
    assert session._conn.execute(sql).fetchall() == [(5,)]


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize(
    "outer_src, inner_expr, inner_src, expected",
    [
        (
            "SELECT STRUCT(16 AS x) AS z UNION ALL SELECT STRUCT(24 AS x) AS z",
            "z.x",
            "SELECT STRUCT(STRUCT(99 AS x) AS z) AS s",
            [(16,), (24,)],
        ),
        (
            "SELECT STRUCT(16 AS x) AS z UNION ALL SELECT STRUCT(24 AS x) AS z",
            "z.x",
            "SELECT 1 AS s",
            [(16,), (24,)],
        ),
        (
            "SELECT 16 AS w UNION ALL SELECT 24 AS w",
            "w",
            "SELECT STRUCT(99 AS w) AS s",
            [(16,), (24,)],
        ),
        (
            "SELECT STRUCT(16 AS x) AS z UNION ALL SELECT STRUCT(24 AS x) AS z",
            "s.z.x",
            "SELECT STRUCT(STRUCT(99 AS x) AS z) AS s",
            [(99,), (99,)],
        ),
    ],
)
@pytest.mark.parametrize("limit", ["", " LIMIT 1"])
def test_outer_column_not_captured_by_inner_column_named_like_outer_table(
    session, outer_src, inner_expr, inner_src, expected, limit, qualify
):
    query = (
        f"WITH s AS ({outer_src}) "
        f"SELECT (SELECT {inner_expr} FROM ({inner_src}) AS a{limit}) AS n FROM s"
    )

    df = session.sql(query, qualify=qualify)

    rows = df.collect()
    assert sorted(tuple(r) for r in rows) == expected
    assert rows[0].__fields__ == ["n"]
    for optimize in (True, False):
        result = session._conn.execute(df.sql(dialect="duckdb", optimize=optimize))
        assert sorted(result.fetchall()) == expected
        assert [column[0] for column in result.description] == ["n"]


@pytest.mark.parametrize("qualify", [True, False])
def test_outer_struct_column_with_inner_star_derived_table(session, qualify):
    session._conn.execute("CREATE SCHEMA a")
    session._conn.execute("CREATE TABLE a.s AS SELECT 18 AS s, 19 AS b")
    session._conn.execute("CREATE SCHEMA b")
    session._conn.execute("CREATE TABLE b.s AS SELECT 20 AS b, {'a': 21, 's': 22} AS z, 23 AS s")
    session.sql(
        "SELECT {'x': 1, 's': 2} AS x, 3 AS a, 4 AS s", dialect="duckdb"
    ).createOrReplaceTempView("a")
    session.sql(
        "SELECT {'s': 5, 'x': {'s': 6, 'a': 7}} AS x, 8 AS s, {'x': 9, 's': 10} AS a",
        dialect="duckdb",
    ).createOrReplaceTempView("b")
    query = (
        "WITH s AS (SELECT {'z': 11, 'x': {'z': 12, 'a': 13}} AS b, {'z': 14, 's': 15} AS s, "
        "{'x': 16, 'a': 17} AS z) "
        "SELECT (SELECT MAX(z.x) FROM (SELECT * FROM a) AS a) AS a FROM s "
        "WHERE EXISTS (SELECT 1 FROM b.s WHERE b.s.b > 0)"
    )

    df = session.sql(query, dialect="duckdb", qualify=qualify)

    rows = df.collect()
    assert [tuple(r) for r in rows] == [(16,)]
    assert rows[0].__fields__ == ["a"]
    for optimize in (True, False):
        result = session._conn.execute(df.sql(dialect="duckdb", optimize=optimize))
        assert result.fetchall() == [(16,)]
        assert [column[0] for column in result.description] == ["a"]


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("has_view", [True, False])
@pytest.mark.parametrize("where_clause, is_empty", [("", False), (" WHERE FALSE", True)])
@pytest.mark.parametrize("agg_expr, is_scalar", [("MAX(s)", False), ("MAX(s.z)", True)])
def test_whole_row_aggregate_keeps_inner_relation(
    session, agg_expr, is_scalar, where_clause, is_empty, has_view, qualify
):
    session._conn.execute("CREATE SCHEMA d")
    session._conn.execute("CREATE TABLE d.s AS SELECT 23 AS z")
    if has_view:
        session.sql("SELECT 91 AS x", dialect="duckdb").createOrReplaceTempView("s")
    query = f"SELECT (SELECT {agg_expr} FROM d.s) AS x FROM (SELECT 22 AS s) AS d{where_clause}"

    df = session.sql(query, dialect="duckdb", qualify=qualify)

    rows = df.collect()
    if is_empty:
        assert rows == []
    elif is_scalar:
        assert [tuple(r) for r in rows] == [(23,)]
        assert rows[0].__fields__ == ["x"]
    else:
        assert len(rows) == 1
        assert rows[0].__fields__ == ["x"]
        assert rows[0].x.asDict() == {"z": 23}
    for optimize in (True, False):
        result = session._conn.execute(df.sql(dialect="duckdb", optimize=optimize))
        fetched = result.fetchall()
        assert [column[0] for column in result.description] == ["x"]
        if is_empty:
            assert fetched == []
        elif is_scalar:
            assert fetched == [(23,)]
        else:
            assert fetched == [({"z": 23},)]


@pytest.mark.parametrize("qualify", [True, False])
def test_whole_row_aggregate_on_false_outer_predicate_with_same_name_view(session, qualify):
    session._conn.execute(
        "CREATE TABLE main.b AS SELECT {'x': 7, 'a': {'z': 8, 'x': 9}} AS b, 10 AS z"
    )
    session._conn.execute("CREATE SCHEMA a")
    session._conn.execute(
        "CREATE TABLE a.b AS SELECT {'x': 18, 's': 19} AS a, {'a': 20, 'z': 21} AS z, 22 AS s"
    )
    session._conn.execute("CREATE SCHEMA b")
    session._conn.execute("CREATE TABLE b.s AS SELECT 23 AS z, {'s': 24, 'x': 25} AS x, 26 AS a")
    session.sql(
        "SELECT {'a': {'z': 11, 's': 12}, 'z': 13} AS s, "
        "{'x': 14, 's': {'s': 15, 'a': 16}} AS x, 17 AS b",
        dialect="duckdb",
    ).createOrReplaceTempView("s")
    query = (
        "WITH a AS (SELECT 1 AS z, {'a': {'z': 2, 's': 3}, 's': 4} AS a, {'z': 5, 'x': 6} AS x) "
        "SELECT (SELECT MAX(s) FROM b.s) AS x FROM b.s, a.b AS b "
        "WHERE b.s.z > 27 AND EXISTS (SELECT 1 FROM s WHERE b.z.z > 0)"
    )

    df = session.sql(query, dialect="duckdb", qualify=qualify)

    assert df.collect() == []
    for optimize in (True, False):
        result = session._conn.execute(df.sql(dialect="duckdb", optimize=optimize))
        assert result.fetchall() == []
        assert [column[0] for column in result.description] == ["x"]


@pytest.mark.parametrize("qualify", [True, False])
def test_whole_row_aggregate_over_temp_view(session, qualify):
    session.sql("SELECT 23 AS z", dialect="duckdb").createOrReplaceTempView("s")
    for where_clause, expected in [("", [({"z": 23},)]), (" WHERE FALSE", [])]:
        query = f"SELECT (SELECT MAX(s) FROM s) AS x FROM (SELECT 22 AS s) AS d{where_clause}"
        df = session.sql(query, dialect="duckdb", qualify=qualify)
        rows = df.collect()
        if not expected:
            assert rows == []
        else:
            assert len(rows) == 1 and rows[0].x.asDict() == {"z": 23}
        for optimize in (True, False):
            result = session._conn.execute(df.sql(dialect="duckdb", optimize=optimize))
            assert result.fetchall() == expected


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("inner_z, outer_z", [(5, 3), (-1, 3), (5, -3), (-1, -3)])
@pytest.mark.parametrize("nested", [False, True])
def test_view_dotted_qualifier_kept_with_outer_same_name_cte(
    session, nested, inner_z, outer_z, qualify
):
    session._conn.execute("CREATE SCHEMA s")
    session._conn.execute("CREATE TABLE s.b AS SELECT 14 AS a, {'z': 15, 'x': 16} AS s")
    session._conn.execute("CREATE SCHEMA a")
    session._conn.execute("CREATE TABLE a.b AS SELECT 17 AS b, {'x': 18, 'a': 19} AS s, 20 AS a")
    session.sql(
        f"SELECT 4 AS s, {{'z': {inner_z}, 'x': {{'z': 6, 'a': 7}}}} AS a", dialect="duckdb"
    ).createOrReplaceTempView("b")
    session.sql(
        "SELECT 8 AS b, {'s': 9, 'z': {'s': 10, 'x': 11}} AS s, {'s': 12, 'a': 13} AS a",
        dialect="duckdb",
    ).createOrReplaceTempView("s")
    if nested:
        query = (
            f"SELECT o.* FROM (SELECT n.* FROM ("
            f"WITH a AS (SELECT {{'z': 1, 'a': 2}} AS a, {outer_z} AS z) "
            f"SELECT a.a.z AS a, a.z AS x FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.a.z > 0)"
            f") AS n) AS o"
        )
        expected = [(1, outer_z)] if inner_z > 0 else []
        cols = ["a", "x"]
    else:
        query = (
            f"WITH a AS (SELECT {{'z': 1}} AS a, {outer_z} AS z) "
            f"SELECT a.a.z AS n FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.a.z > 0)"
        )
        expected = [(1,)] if inner_z > 0 else []
        cols = ["n"]

    df = session.sql(query, dialect="duckdb", qualify=qualify)

    rows = df.collect()
    assert [tuple(r) for r in rows] == expected
    if expected:
        assert rows[0].__fields__ == cols
    for optimize in (True, False):
        result = session._conn.execute(df.sql(dialect="duckdb", optimize=optimize))
        assert result.fetchall() == expected
        assert [column[0] for column in result.description] == cols


@pytest.mark.parametrize("qualify", [True, False])
def test_view_sibling_column_and_dotted_qualifier_with_outer_cte(session, qualify):
    session.sql("SELECT 4 AS s, {'z': 5} AS a", dialect="duckdb").createOrReplaceTempView("b")
    query = (
        "WITH a AS (SELECT {'z': 1} AS a, 3 AS z) "
        "SELECT a.a.z AS n FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.s = 4 AND b.a.z > 0)"
    )

    df = session.sql(query, dialect="duckdb", qualify=qualify)

    assert [tuple(r) for r in df.collect()] == [(1,)]
    for optimize in (True, False):
        result = session._conn.execute(df.sql(dialect="duckdb", optimize=optimize))
        assert result.fetchall() == [(1,)]


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize(
    "aggregations, expected_row, expected_cols",
    [
        ("MAX(x)", (None, 1), ["a", "b"]),
        ("COUNT(x) AS n, MAX(x) AS m", (None, None, 1, 1), ["a_n", "a_m", "b_n", "b_m"]),
    ],
)
def test_rendering_pivot_does_not_evaluate_sequence_in_spark_sql(
    duckdb_output_session, qualify, aggregations, expected_row, expected_cols
):
    session = duckdb_output_session
    query = (
        "WITH src AS (SELECT NEXTVAL('sq') AS x, 9 AS y) "
        f"SELECT * FROM src PIVOT ({aggregations} FOR y IN (7 AS a, 9 AS b))"
    )
    conn = session._conn

    def reset_sequence():
        conn.execute("DROP SEQUENCE IF EXISTS sq")
        conn.execute("CREATE SEQUENCE sq START 1")

    def last_value():
        return conn.execute(
            "SELECT last_value FROM duckdb_sequences() WHERE sequence_name = 'sq'"
        ).fetchone()[0]

    reset_sequence()
    df = session.sql(query, qualify=qualify)
    assert last_value() is None

    # Repeated rendering across dialects and optimization modes must not advance the sequence
    for _ in range(2):
        _ = df.sql()
        spark_opt = df.sql(dialect="spark", optimize=True)
        spark_unopt = df.sql(dialect="spark", optimize=False)
        _ = df.sql(dialect="duckdb", optimize=True)
        _ = df.sql(dialect="duckdb", optimize=False)
        assert last_value() is None
        for spark_sql in (spark_opt, spark_unopt):
            parsed = parse_one(spark_sql, read="spark")
            assert "TYPEOF" not in spark_sql.upper()
            if "COUNT" in aggregations:
                assert parsed.find(exp.Count) is not None
                assert parsed.find(exp.Sum) is None

    reset_sequence()
    rows = df.collect()
    assert rows == [expected_row]
    assert rows[0].__fields__ == expected_cols
    assert last_value() == 1

    for render in (
        lambda: df.sql(),
        lambda: df.sql(dialect="duckdb", optimize=True),
        lambda: df.sql(dialect="duckdb", optimize=False),
    ):
        reset_sequence()
        sql = render()
        assert last_value() is None
        result = conn.execute(sql)
        assert result.fetchall() == [expected_row]
        assert [column[0] for column in result.description] == expected_cols
        assert last_value() == 1


def test_rendering_range_nextval_pivot_matches_direct_duckdb_calls(duckdb_output_session):
    session = duckdb_output_session
    query = (
        "WITH src AS (SELECT i AS x, 9 AS y FROM range(NEXTVAL('sq')) AS t(i)) "
        "SELECT * FROM src PIVOT (COUNT(x) FOR y IN (7 AS a, 9 AS b))"
    )
    conn = session._conn

    def reset_sequence():
        conn.execute("DROP SEQUENCE IF EXISTS sq")
        conn.execute("CREATE SEQUENCE sq START 1")

    def last_value():
        return conn.execute(
            "SELECT last_value FROM duckdb_sequences() WHERE sequence_name = 'sq'"
        ).fetchone()[0]

    reset_sequence()
    direct_rows = conn.execute(query).fetchall()
    baseline_calls = last_value()
    assert direct_rows == [(0, baseline_calls)]

    reset_sequence()
    df = session.sql(query, qualify=False)
    for _ in range(2):
        _ = df.sql()
        _ = df.sql(dialect="spark", optimize=True)
        _ = df.sql(dialect="spark", optimize=False)
        _ = df.sql(dialect="duckdb", optimize=True)
        _ = df.sql(dialect="duckdb", optimize=False)
        assert last_value() is None

    reset_sequence()
    rows = df.collect()
    assert rows == [(None, baseline_calls)]
    assert rows[0].__fields__ == ["a", "b"]
    assert last_value() == baseline_calls

    for render in (
        lambda: df.sql(),
        lambda: df.sql(dialect="duckdb", optimize=True),
        lambda: df.sql(dialect="duckdb", optimize=False),
    ):
        reset_sequence()
        sql = render()
        assert last_value() is None
        result = conn.execute(sql)
        assert result.fetchall() == [(None, baseline_calls)]
        assert [column[0] for column in result.description] == ["a", "b"]
        assert last_value() == baseline_calls


def test_pivot_count_on_unresolved_source_respects_runtime_type(duckdb_output_session):
    session = duckdb_output_session
    query = "SELECT * FROM unknown_src PIVOT (COUNT(x) AS n, MAX(x) AS m FOR y IN (7 AS a, 9 AS b))"
    # Render before unknown_src exists in DuckDB or the catalog schema
    df_unqual = session.sql(query, qualify=False)
    pre_rendered = [("unqual_unopt", df_unqual.sql(dialect="duckdb", optimize=False))]
    if SQLGLOT_VERSION < Version("30.24"):
        pre_rendered.append(("unqual_default", df_unqual.sql()))
        pre_rendered.append(("unqual_opt", df_unqual.sql(dialect="duckdb", optimize=True)))
        df_qual = session.sql(query, qualify=True)
        pre_rendered.append(("qual_default", df_qual.sql()))
        pre_rendered.append(("qual_opt", df_qual.sql(dialect="duckdb", optimize=True)))
        pre_rendered.append(("qual_unopt", df_qual.sql(dialect="duckdb", optimize=False)))

    spark_sql = df_unqual.sql(dialect="spark", optimize=False)
    assert "TYPEOF" not in spark_sql.upper()
    assert parse_one(spark_sql, read="spark").find(exp.Count) is not None

    cases = [
        ("SELECT 42 AS x, 9 AS y", [(None, None, 1, 42)]),
        ("SELECT DATE '2024-01-01' AS x, 9 AS y", [(0, None, 1, datetime.date(2024, 1, 1))]),
        ("SELECT 'red' AS x, 9 AS y", [(0, None, 1, "red")]),
        ("SELECT CAST(1.25 AS DECIMAL(10, 2)) AS x, 9 AS y", [(None, None, 1, Decimal("1.25"))]),
        ("SELECT CAST(NULL AS INT) AS x, 9 AS y", [(None, None, 0, None)]),
        ("SELECT CAST(NULL AS VARCHAR) AS x, 9 AS y", [(0, None, 0, None)]),
    ]
    for create_select, expected in cases:
        session._conn.execute(f"CREATE OR REPLACE TABLE unknown_src AS {create_select}")
        for _, sql in pre_rendered:
            result = session._conn.execute(sql)
            assert result.fetchall() == expected
            assert [column[0] for column in result.description] == ["a_n", "a_m", "b_n", "b_m"]
        rows = df_unqual.collect()
        assert rows == expected
        assert rows[0].__fields__ == ["a_n", "a_m", "b_n", "b_m"]


def test_pivot_count_on_unresolved_source_with_unresolvable_sibling_raises(session):
    query = (
        "SELECT * FROM unknown_src "
        "PIVOT (COUNT(x) AS n, MAX(unknown_udf(x)) FOR y IN (7 AS a, 9 AS b))"
    )
    df = session.sql(query, qualify=False)
    with pytest.raises(UnsupportedOperationError):
        df.sql(dialect="duckdb", optimize=False)


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize(
    "aggregations, cols, native_row, spark_row",
    [
        ("COUNT(x)", ["a", "b"], (0, 1), (None, 1)),
        (
            "COUNT(x) AS n, MAX(x) AS m",
            ["a_n", "a_m", "b_n", "b_m"],
            (0, None, 1, 42),
            (None, None, 1, 42),
        ),
    ],
)
def test_mixed_native_duckdb_and_spark_pivots_do_not_share_cte(
    duckdb_output_session, qualify, aggregations, cols, native_row, spark_row
):
    session = duckdb_output_session
    query = (
        "WITH src AS (SELECT 42 AS x, 9 AS y) "
        f"SELECT * FROM src PIVOT ({aggregations} FOR y IN (7 AS a, 9 AS b))"
    )
    native_df = session.sql(query, dialect="duckdb", qualify=qualify)
    spark_df = session.sql(query, dialect="spark", qualify=qualify)

    for combined, expected in (
        (native_df.union(spark_df), [native_row, spark_row]),
        (spark_df.union(native_df), [spark_row, native_row]),
    ):
        rows = combined.collect()
        assert rows == expected
        assert rows[0].__fields__ == cols
        for sql in (
            combined.sql(),
            combined.sql(dialect="duckdb", optimize=True),
            combined.sql(dialect="duckdb", optimize=False),
        ):
            result = session._conn.execute(sql)
            assert result.fetchall() == expected
            assert [column[0] for column in result.description] == cols

    # Identical same-dialect plans still reuse the same CTE
    native_df_2 = session.sql(query, dialect="duckdb", qualify=qualify)
    spark_df_2 = session.sql(query, dialect="spark", qualify=qualify)
    assert native_df.expression.ctes[-1].alias == native_df_2.expression.ctes[-1].alias
    assert spark_df.expression.ctes[-1].alias == spark_df_2.expression.ctes[-1].alias
    assert native_df.expression.ctes[-1].alias != spark_df.expression.ctes[-1].alias
    for pair in (native_df.union(native_df_2), spark_df.union(spark_df_2)):
        parsed = parse_one(pair.sql(dialect="duckdb", optimize=False), read="duckdb").assert_is(
            exp.Query
        )
        union_tables = [t.name for t in parsed.ctes[-1].this.find_all(exp.Table)]
        assert len(union_tables) == 2 and union_tables[0] == union_tables[1]
    mixed_parsed = parse_one(
        native_df.union(spark_df).sql(dialect="duckdb", optimize=False), read="duckdb"
    ).assert_is(exp.Query)
    mixed_tables = [t.name for t in mixed_parsed.ctes[-1].this.find_all(exp.Table)]
    assert len(mixed_tables) == 2 and mixed_tables[0] != mixed_tables[1]


@pytest.mark.parametrize(
    "aggregations, select_cols",
    [
        ("COUNT(x)", ("a", "a")),
        ("COUNT(x) AS n, MAX(x) AS m", ("a_n", "a_n")),
    ],
)
def test_mixed_native_duckdb_and_spark_pivot_temp_views_cross_join(
    duckdb_output_session, aggregations, select_cols
):
    session = duckdb_output_session
    query = (
        "WITH src AS (SELECT 42 AS x, 9 AS y) "
        f"SELECT * FROM src PIVOT ({aggregations} FOR y IN (7 AS a, 9 AS b))"
    )
    session.sql(query, dialect="duckdb").createOrReplaceTempView("nativeq")
    session.sql(query, dialect="spark").createOrReplaceTempView("sparkq")

    native_col, spark_col = select_cols
    for join_sql, expected, cols in (
        (
            f"SELECT nativeq.{native_col} AS d, sparkq.{spark_col} AS s FROM nativeq CROSS JOIN sparkq",
            [(0, None)],
            ["d", "s"],
        ),
        (
            f"SELECT sparkq.{spark_col} AS s, nativeq.{native_col} AS d FROM sparkq CROSS JOIN nativeq",
            [(None, 0)],
            ["s", "d"],
        ),
    ):
        df = session.sql(join_sql, qualify=True)
        rows = df.collect()
        assert rows == expected
        assert rows[0].__fields__ == cols
        for sql in (
            df.sql(),
            df.sql(dialect="duckdb", optimize=True),
            df.sql(dialect="duckdb", optimize=False),
        ):
            result = session._conn.execute(sql)
            assert result.fetchall() == expected
            assert [column[0] for column in result.description] == cols


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("source", ["cte", "view"])
@pytest.mark.parametrize("where_clause", ["", "WHERE a_n = 0"])
@pytest.mark.parametrize(
    "rows_sql, columns, expected",
    [
        ("SELECT 42 AS x, 9 AS y", "a_n a_m b_n b_m", {(0, None, 1, "42")}),
        ("SELECT -5 AS x, 9 AS y", "a_n a_m b_n b_m", {(0, None, 0, "-5")}),
        ("SELECT CAST(NULL AS INT) AS x, 9 AS y", "a_n a_m b_n b_m", {(0, None, 0, None)}),
        (
            "SELECT g, CAST(x AS INT) AS x, y FROM (VALUES (1, NULL, 9), (2, -5, 9), (3, 42, 9)) AS t(g, x, y)",
            "g a_n a_m b_n b_m",
            {(1, 0, None, 0, None), (2, 0, None, 0, "-5"), (3, 0, None, 1, "42")},
        ),
    ],
)
def test_mixed_count_if_pivot_with_text_max_and_filter_in_spark_sql(
    duckdb_output_session, qualify, source, where_clause, rows_sql, columns, expected
):
    session = duckdb_output_session
    if source == "cte" and qualify and SQLGLOT_VERSION < Version("30.24"):
        pytest.skip("SQLGlot can't qualify a pivoted CTE with another name")
    query = (
        "SELECT * FROM pv AS p PIVOT ("
        "COUNT_IF(x > 0) AS n, MAX(CAST(x AS STRING)) AS m "
        f"FOR y IN (7 AS a, 9 AS b)) {where_clause}"
    )
    if source == "view":
        session.sql(rows_sql).createOrReplaceTempView("pv")
    else:
        query = f"WITH pv AS ({rows_sql}) {query}"

    df = session.sql(query, qualify=qualify)

    rows = df.collect()
    assert set(rows) == expected
    assert rows[0].__fields__ == columns.split()
    for sql in (
        df.sql(),
        df.sql(dialect="duckdb", optimize=True),
        df.sql(dialect="duckdb", optimize=False),
    ):
        result = session._conn.execute(sql)
        assert set(result.fetchall()) == expected
        assert [column[0] for column in result.description] == columns.split()
    for optimize in (True, False):
        spark_sql = parse_one(df.sql(dialect="spark", optimize=optimize), read="spark")
        assert spark_sql.find(exp.CountIf) is not None
        assert spark_sql.find(exp.Case) is None


@pytest.mark.parametrize("qualify", [True, False])
def test_count_if_pivot_cast_string_numeric_and_native_duckdb(session, qualify):
    rows_sql = (
        "SELECT g, CAST(x AS INT) AS x, y "
        "FROM (VALUES (1, NULL, 9), (2, -5, 9), (3, 42, 9)) AS t(g, x, y)"
    )
    # CAST(COUNT_IF(...) AS STRING) uses Spark conditional-aggregation ('0' for missing)
    df_str = session.sql(
        f"WITH pv AS ({rows_sql}) "
        "SELECT * FROM pv PIVOT (CAST(COUNT_IF(x > 0) AS STRING) FOR y IN (7 AS a, 9 AS b))",
        qualify=qualify,
    )
    expected_str = {(1, "0", "0"), (2, "0", "0"), (3, "0", "1")}
    assert set(df_str.collect()) == expected_str
    for optimize in (True, False):
        res = session._conn.execute(df_str.sql(dialect="duckdb", optimize=optimize))
        assert set(res.fetchall()) == expected_str
        assert parse_one(df_str.sql(dialect="spark", optimize=optimize), read="spark").find(
            exp.CountIf
        )

    # Numeric-only COUNT_IF + MAX(x) stays PivotFirst (NULL for missing)
    df_num = session.sql(
        f"WITH pv AS ({rows_sql}) "
        "SELECT * FROM pv PIVOT (COUNT_IF(x > 0) AS n, MAX(x) AS m FOR y IN (7 AS a, 9 AS b))",
        qualify=qualify,
    )
    expected_num = {
        (1, None, None, 0, None),
        (2, None, None, 0, -5),
        (3, None, None, 1, 42),
    }
    assert set(df_num.collect()) == expected_num
    for optimize in (True, False):
        res = session._conn.execute(df_num.sql(dialect="duckdb", optimize=optimize))
        assert set(res.fetchall()) == expected_num

    # Native DuckDB preserves NULL for missing COUNT_IF so WHERE a_n = 0 returns no rows
    native_q = (
        "WITH pv AS (SELECT 42 AS x, 9 AS y) "
        "SELECT * FROM pv PIVOT ("
        "COUNT_IF(x > 0) AS n, MAX(CAST(x AS VARCHAR)) AS m FOR y IN (7 AS a, 9 AS b)) "
        "WHERE a_n = 0"
    )
    assert session._conn.execute(native_q).fetchall() == []
    df_native = session.sql(native_q, dialect="duckdb", qualify=qualify)
    assert df_native.collect() == []
    for optimize in (True, False):
        assert (
            session._conn.execute(df_native.sql(dialect="duckdb", optimize=optimize)).fetchall()
            == []
        )


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize(
    "b_sql, s_sql, query, expected, expected_cols",
    [
        (
            "SELECT {'s': 7} AS a, 9 AS x",
            "SELECT {'x': 11} AS b",
            "SELECT (SELECT b.x FROM s) AS v, b.a.s AS f FROM b.a, b",
            [(11, 24)],
            ["v", "f"],
        ),
        (
            "SELECT a, x FROM (VALUES ({'s': 7}, 9), ({'s': 8}, 14)) AS t(a, x)",
            "SELECT {'x': 11} AS b",
            "SELECT (SELECT b.x FROM s) AS v, b.a.s AS f FROM b.a, b",
            [(11, 24), (11, 24)],
            ["v", "f"],
        ),
        (
            "SELECT {'s': 7} AS a, 9 AS x",
            "SELECT {'x': 11} AS b",
            "SELECT (SELECT MAX(b.x) FROM s) AS v, b.a.s AS f FROM b.a, b",
            [(11, 24)],
            ["v", "f"],
        ),
        (
            "SELECT {'s': 7} AS a, 9 AS x",
            "SELECT {'x': 11} AS b",
            "SELECT (SELECT b.x FROM s LIMIT 1) AS v, b.a.s AS f FROM b.a, b",
            [(11, 24)],
            ["v", "f"],
        ),
        (
            "SELECT {'s': 7} AS a, 9 AS x",
            "SELECT {'x': 11} AS b",
            "SELECT (SELECT b.x FROM (SELECT {'x': 11} AS b) AS t) AS v, b.a.s AS f FROM b.a, b",
            [(11, 24)],
            ["v", "f"],
        ),
        (
            "SELECT {'s': 7} AS a, 9 AS x",
            "SELECT {'x': 11} AS b",
            "SELECT b.a.s AS f FROM b.a, b WHERE EXISTS (SELECT 1 FROM s WHERE b.x = 11)",
            [(24,)],
            ["f"],
        ),
        (
            "SELECT {'s': 7} AS a, 9 AS x",
            "SELECT {'x': 11} AS b",
            "SELECT b.a.s AS f FROM b.a, b WHERE EXISTS (SELECT 1 FROM s WHERE b.x = 9)",
            [],
            ["f"],
        ),
        (
            "SELECT {'s': 7} AS a, 9 AS x",
            "SELECT 10 AS w",
            "SELECT (SELECT b.x FROM s) AS v, b.a.s AS f FROM b.a, b",
            [(9, 24)],
            ["v", "f"],
        ),
        (
            "SELECT {'s': 7} AS a, 9 AS x",
            "SELECT {'x': 11} AS b",
            "SELECT (SELECT b.x FROM s) AS v, b.a.s AS f FROM b.a, b AS r",
            [(11, 24)],
            ["v", "f"],
        ),
        (
            "SELECT {'s': 7} AS a, 9 AS x",
            "SELECT {'x': 11} AS b",
            "SELECT (SELECT b.x FROM s) AS v, b.a.s AS f FROM b.a, b AS b",
            [(11, 24)],
            ["v", "f"],
        ),
    ],
)
def test_schema_qualified_table_does_not_force_view_alias_and_capture_local_struct(
    duckdb_output_session, qualify, b_sql, s_sql, query, expected, expected_cols
):
    session = duckdb_output_session
    conn = session._conn
    conn.execute("CREATE SCHEMA b")
    conn.execute("CREATE TABLE b.a AS SELECT 24 AS s")
    session.sql(s_sql, dialect="duckdb").createOrReplaceTempView("s")
    session.sql(b_sql, dialect="duckdb").createOrReplaceTempView("b")

    df = session.sql(query, dialect="duckdb", qualify=qualify)

    rows = [tuple(r) for r in df.collect()]
    assert rows == expected
    if rows:
        assert df.collect()[0].__fields__ == expected_cols
    for sql in (
        df.sql(),
        df.sql(dialect="duckdb", optimize=True),
        df.sql(dialect="duckdb", optimize=False),
    ):
        result = conn.execute(sql)
        assert result.fetchall() == expected
        assert [column[0] for column in result.description] == expected_cols


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("dialect", ["duckdb", "trino"])
def test_exact_seed_70961_schema_table_and_local_struct(duckdb_output_session, qualify, dialect):
    session = duckdb_output_session
    conn = session._conn
    conn.execute("CREATE SCHEMA IF NOT EXISTS a")
    conn.execute(
        "CREATE OR REPLACE TABLE a.a AS "
        "SELECT {'x': 15, 'z': 16} AS z, 17 AS s, {'x': 18, 's': 19} AS x"
    )
    conn.execute("CREATE SCHEMA IF NOT EXISTS b")
    conn.execute(
        "CREATE OR REPLACE TABLE b.a AS "
        "SELECT 20 AS a, {'s': 21, 'x': {'s': 22, 'a': 23}} AS z, 24 AS s"
    )
    session.sql(
        "SELECT 1 AS z, {'z': {'x': 2, 'a': 3}, 's': 4} AS s, {'s': 5, 'x': 6} AS a",
        dialect="duckdb",
    ).createOrReplaceTempView("a")
    session.sql("SELECT {'s': 7, 'x': 8} AS a, 9 AS x", dialect="duckdb").createOrReplaceTempView(
        "b"
    )
    session.sql(
        "SELECT 10 AS x, {'x': 11, 's': 12} AS b, {'a': 13, 's': 14} AS z", dialect="duckdb"
    ).createOrReplaceTempView("s")

    query = "SELECT (SELECT MAX(b.x) FROM s) AS a, b.a.s AS x FROM b.a, b"
    df = session.sql(query, dialect=dialect, qualify=qualify)

    rows = df.collect()
    assert rows == [(11, 24)]
    assert rows[0].__fields__ == ["a", "x"]
    for sql in (
        df.sql(),
        df.sql(dialect="duckdb", optimize=True),
        df.sql(dialect="duckdb", optimize=False),
    ):
        result = conn.execute(sql)
        assert result.fetchall() == [(11, 24)]
        assert [column[0] for column in result.description] == ["a", "x"]


@pytest.mark.parametrize("qualify", [False, True])
def test_view_struct_field_path_when_same_schema_table_lacks_column(duckdb_output_session, qualify):
    if qualify and SQLGLOT_VERSION < Version("30.24"):
        pytest.skip("SQLGlot 30.2 cannot resolve view struct path over shadowed physical table")
    session = duckdb_output_session
    conn = session._conn
    conn.execute("CREATE SCHEMA IF NOT EXISTS b")
    conn.execute("CREATE OR REPLACE TABLE b.a AS SELECT 19 AS x, {'s': 20, 'a': 21} AS b")
    session.sql("SELECT 1 AS z", dialect="duckdb").createOrReplaceTempView("a")
    session.sql(
        "SELECT 6 AS s, 7 AS b, {'z': 8, 's': {'x': 25, 's': 10}} AS a",
        dialect="duckdb",
    ).createOrReplaceTempView("b")

    # b.a has no column `s`, so DuckDB resolves `b.a.s.x` through view `b`'s struct column `a`.
    query = "SELECT (SELECT MAX(b.s) FROM b) AS m, b.b AS z FROM b.a, b WHERE b.a.s.x > 22"
    df = session.sql(query, dialect="spark", qualify=qualify)

    rows = df.collect()
    assert rows == [(6, 7)]
    assert rows[0].__fields__ == ["m", "z"]
    for sql in (
        df.sql(),
        df.sql(dialect="duckdb", optimize=True),
        df.sql(dialect="duckdb", optimize=False),
    ):
        result = conn.execute(sql)
        assert result.fetchall() == [(6, 7)]
        assert [column[0] for column in result.description] == ["m", "z"]


def test_physical_inner_table_struct_column_does_not_force_outer_view_alias(duckdb_output_session):
    session = duckdb_output_session
    conn = session._conn
    conn.execute("CREATE SCHEMA IF NOT EXISTS b")
    conn.execute("CREATE OR REPLACE TABLE b.b AS SELECT {'s': 16, 'z': 17} AS s, 18 AS z, 19 AS b")
    session.sql(
        "SELECT 7 AS s, 8 AS z, {'x': 9, 's': 10} AS b", dialect="duckdb"
    ).createOrReplaceTempView("s")

    # Inner b.b has struct column `s`, so MAX(s.s) is local to b.b, not an outer reference to view `s`.
    query = (
        "SELECT n.* FROM ("
        "WITH b AS (SELECT 4 AS z, {'a': 5, 'x': 6} AS a) "
        "SELECT (SELECT MAX(s.s) FROM b.b) AS b FROM s WHERE s.b.s > 20"
        ") AS n"
    )
    df = session.sql(query, dialect="duckdb", qualify=False)

    assert df.collect() == []
    res_unopt = conn.execute(df.sql(dialect="duckdb", optimize=False))
    assert res_unopt.fetchall() == []
    assert [column[0] for column in res_unopt.description] == ["b"]
    for sql in (df.sql(), df.sql(dialect="duckdb", optimize=True)):
        if SQLGLOT_VERSION < Version("30.24"):
            result = conn.execute(sql)
            assert result.fetchall() == []
            assert [column[0] for column in result.description] == ["b"]
        else:
            # SQLGlot 30.41 qualifies s.s against outer scalar s when b.b is unregistered,
            # raising a binder error instead of silently returning a spurious [(None,)] row.
            with pytest.raises(duckdb.BinderException):
                conn.execute(sql)


@pytest.mark.parametrize("registered", [False, True])
@pytest.mark.parametrize("where_clause", ["WHERE a_n = 0", ""])
@pytest.mark.parametrize(
    "setup_select, expected_filt, expected_nofilt",
    [
        ("SELECT 'red' AS x, 9 AS y, 51 AS a_m", [(0, 1, "red")], [(0, 1, "red")]),
        ("SELECT 42 AS x, 9 AS y, 'outer' AS a_m", [], [(None, 1, 42)]),
    ],
)
def test_pivot_typeof_avoids_grouping_column_collision(
    duckdb_output_session, registered, where_clause, setup_select, expected_filt, expected_nofilt
):
    session = duckdb_output_session
    conn = session._conn
    conn.execute(f"CREATE TABLE physical8 AS {setup_select}")
    if registered:
        session.catalog.add_table("physical8", session.catalog.get_columns("physical8"))
    expected = expected_filt if where_clause else expected_nofilt
    query = (
        "SELECT a_n, b_n, b_m FROM physical8 "
        f"PIVOT (COUNT(x) AS n, MAX(x) AS m FOR y IN (7 AS a, 9 AS b)) {where_clause}"
    )

    df = session.sql(query, qualify=False)
    rows = [tuple(r) for r in df.collect()]
    assert rows == expected
    if rows:
        assert df.collect()[0].__fields__ == ["a_n", "b_n", "b_m"]

    sqls = [df.sql(dialect="duckdb", optimize=False)]
    if registered or SQLGLOT_VERSION < Version("30.24"):
        sqls.extend([df.sql(), df.sql(dialect="duckdb", optimize=True)])
    for sql in sqls:
        result = conn.execute(sql)
        assert result.fetchall() == expected
        assert [column[0] for column in result.description] == ["a_n", "b_n", "b_m"]

    if SQLGLOT_VERSION < Version("30.24") and not registered:
        df_q = session.sql(query, qualify=True)
        assert [tuple(r) for r in df_q.collect()] == expected
        res_raw = conn.execute(df_q.sql(dialect="duckdb", optimize=False))
        assert res_raw.fetchall() == expected
        assert [column[0] for column in res_raw.description] == ["a_n", "b_n", "b_m"]


def test_pivot_typeof_late_binding_and_count_column_collision_no_eval(duckdb_output_session):
    session = duckdb_output_session
    conn = session._conn

    # Render before late_tbl exists; execute against colliding a_m (both type directions) and a_n
    q_am = (
        "SELECT a_n, b_n, b_m FROM late_tbl "
        "PIVOT (COUNT(x) AS n, MAX(x) AS m FOR y IN (7 AS a, 9 AS b)) WHERE a_n = 0"
    )
    df_am = session.sql(q_am, qualify=False)
    rendered_am = [df_am.sql(dialect="duckdb", optimize=False)]
    if SQLGLOT_VERSION < Version("30.24"):
        rendered_am.extend([df_am.sql(), df_am.sql(dialect="duckdb", optimize=True)])

    q_star = "SELECT * FROM late_tbl PIVOT (COUNT(x) AS n, MAX(x) AS m FOR y IN (7 AS a, 9 AS b))"
    df_star = session.sql(q_star, qualify=False)
    rendered_star = [df_star.sql(dialect="duckdb", optimize=False)]
    if SQLGLOT_VERSION < Version("30.24"):
        rendered_star.extend([df_star.sql(), df_star.sql(dialect="duckdb", optimize=True)])

    conn.execute("CREATE OR REPLACE TABLE late_tbl AS SELECT 'red' AS x, 9 AS y, 51 AS a_m")
    for sql in rendered_am:
        res = conn.execute(sql)
        assert res.fetchall() == [(0, 1, "red")]
        assert [c[0] for c in res.description] == ["a_n", "b_n", "b_m"]
    for sql in rendered_star:
        res = conn.execute(sql)
        assert res.fetchall() == [(51, 0, None, 1, "red")]
        assert [c[0] for c in res.description] == ["a_m", "a_n", "a_m_1", "b_n", "b_m"]

    conn.execute("CREATE OR REPLACE TABLE late_tbl AS SELECT 42 AS x, 9 AS y, 'outer' AS a_m")
    for sql in rendered_am:
        res = conn.execute(sql)
        assert res.fetchall() == []
        assert [c[0] for c in res.description] == ["a_n", "b_n", "b_m"]

    # Grouping key colliding with count output column a_n
    for create_sql, expected_star in (
        ("SELECT 'red' AS x, 9 AS y, 51 AS a_n", [(51, 0, None, 1, "red")]),
        ("SELECT 42 AS x, 9 AS y, 51 AS a_n", [(51, None, None, 1, 42)]),
    ):
        conn.execute(f"CREATE OR REPLACE TABLE late_tbl AS {create_sql}")
        for sql in rendered_star:
            res = conn.execute(sql)
            assert res.fetchall() == expected_star
            assert [c[0] for c in res.description] == ["a_n", "a_n_1", "a_m", "b_n", "b_m"]

    # Colliding a_m with NEXTVAL still never evaluates during rendering
    conn.execute("CREATE SEQUENCE sq_col START 1")
    df_seq = session.sql(
        "WITH src AS (SELECT NEXTVAL('sq_col') AS x, 9 AS y, 'outer' AS a_m) "
        "SELECT a_n, b_n, b_m FROM src PIVOT (COUNT(x) AS n, MAX(x) AS m FOR y IN (7 AS a, 9 AS b))",
        qualify=False,
    )
    for _ in range(2):
        _ = df_seq.sql()
        _ = df_seq.sql(dialect="spark", optimize=True)
        _ = df_seq.sql(dialect="duckdb", optimize=False)
        lv = conn.execute(
            "SELECT last_value FROM duckdb_sequences() WHERE sequence_name = 'sq_col'"
        ).fetchone()[0]
        assert lv is None
    res = conn.execute(df_seq.sql())
    assert res.fetchall() == [(None, 1, 1)]
    lv = conn.execute(
        "SELECT last_value FROM duckdb_sequences() WHERE sequence_name = 'sq_col'"
    ).fetchone()[0]
    assert lv == 1


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize(
    "setup_select, expected",
    [
        ("SELECT 'red' AS x, 9 AS y", [(0, None, 1, "red")]),
        ("SELECT 42 AS x, 9 AS y", [(None, None, 1, 42)]),
    ],
)
def test_pivot_unaliased_simple_max_survives_qualification(
    duckdb_output_session, qualify, setup_select, expected
):
    if qualify and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")
    session = duckdb_output_session
    conn = session._conn
    conn.execute(f"CREATE TABLE physical8 AS {setup_select}")
    query = "SELECT * FROM physical8 PIVOT (COUNT(x) AS n, MAX(x) FOR y IN (7 AS a, 9 AS b))"

    df = session.sql(query, qualify=qualify)
    expected_cols = ["a_n", "a_max(x)", "b_n", "b_max(x)"]

    rows = df.collect()
    assert rows == expected
    assert rows[0].__fields__ == expected_cols
    sqls = [df.sql(dialect="duckdb", optimize=False)]
    if SQLGLOT_VERSION < Version("30.24"):
        sqls.extend([df.sql(), df.sql(dialect="duckdb", optimize=True)])
    for sql in sqls:
        result = conn.execute(sql)
        assert result.fetchall() == expected
        assert [column[0] for column in result.description] == expected_cols
    spark_sql = parse_one(df.sql(dialect="spark", optimize=False), read="spark")
    assert spark_sql.find(exp.Count) is not None
    assert spark_sql.find(exp.Max) is not None
    assert "TYPEOF" not in spark_sql.sql("spark").upper()


@pytest.mark.parametrize(
    "group_col",
    [
        "a__sqlframe_p0",
        "a__sqlframe_p1",
        "b__sqlframe_p0",
        "b__sqlframe_p1",
        "A__SQLFRAME_P1",
        "a__sqlframe_p1_1",
    ],
)
@pytest.mark.parametrize("registered", [False, True])
@pytest.mark.parametrize(
    "val_sql, grp_val, expected_filt, expected_nofilt, expected_star",
    [
        (
            "'red'",
            "51",
            [(0, 1, "red")],
            [(0, 1, "red")],
            [(51, 0, None, 1, "red")],
        ),
        (
            "42",
            "'outer'",
            [],
            [(None, 1, 42)],
            [("outer", None, None, 1, 42)],
        ),
    ],
)
def test_pivot_typeof_immune_to_generated_name_collisions(
    duckdb_output_session,
    group_col,
    registered,
    val_sql,
    grp_val,
    expected_filt,
    expected_nofilt,
    expected_star,
):
    session = duckdb_output_session
    conn = session._conn
    conn.execute(f'CREATE TABLE t AS SELECT {val_sql} AS x, 9 AS y, {grp_val} AS "{group_col}"')
    if registered:
        session.catalog.add_table("t", session.catalog.get_columns("t"))

    q_filt = (
        "SELECT a_n, b_n, b_m FROM t "
        "PIVOT (COUNT(x) AS n, MAX(x) AS m FOR y IN (7 AS a, 9 AS b)) WHERE a_n = 0"
    )
    q_nofilt = (
        "SELECT a_n, b_n, b_m FROM t PIVOT (COUNT(x) AS n, MAX(x) AS m FOR y IN (7 AS a, 9 AS b))"
    )
    q_star = "SELECT * FROM t PIVOT (COUNT(x) AS n, MAX(x) AS m FOR y IN (7 AS a, 9 AS b))"
    q_key = (
        f"SELECT `{group_col}`, a_n, b_m FROM t "
        "PIVOT (COUNT(x) AS n, MAX(x) AS m FOR y IN (7 AS a, 9 AS b))"
    )

    for query, exp_rows, exp_cols in (
        (q_filt, expected_filt, ["a_n", "b_n", "b_m"]),
        (q_nofilt, expected_nofilt, ["a_n", "b_n", "b_m"]),
        (q_star, expected_star, [group_col, "a_n", "a_m", "b_n", "b_m"]),
        (
            q_key,
            [(expected_star[0][0], expected_nofilt[0][0], expected_nofilt[0][2])],
            [group_col, "a_n", "b_m"],
        ),
    ):
        df = session.sql(query, qualify=False)
        rows = [tuple(r) for r in df.collect()]
        assert rows == exp_rows
        if rows:
            assert df.collect()[0].__fields__ == exp_cols
        sqls = [df.sql(dialect="duckdb", optimize=False)]
        if registered or SQLGLOT_VERSION < Version("30.24"):
            sqls.extend([df.sql(), df.sql(dialect="duckdb", optimize=True)])
        for sql in sqls:
            res = conn.execute(sql)
            assert res.fetchall() == exp_rows
            got_cols = [c[0] for c in res.description]
            if registered or query == q_key:
                assert [c.lower() for c in got_cols] == [c.lower() for c in exp_cols]
            else:
                assert got_cols == exp_cols


def test_pivot_typeof_late_binding_adversarial_derived_names(duckdb_output_session):
    session = duckdb_output_session
    conn = session._conn
    query = (
        "SELECT a_n, b_n, b_m FROM late_adv "
        "PIVOT (COUNT(x) AS n, MAX(x) AS m FOR y IN (7 AS a, 9 AS b)) WHERE a_n = 0"
    )
    q_star = "SELECT * FROM late_adv PIVOT (COUNT(x) AS n, MAX(x) AS m FOR y IN (7 AS a, 9 AS b))"
    df = session.sql(query, qualify=False)
    df_star = session.sql(q_star, qualify=False)
    rendered = df.sql(dialect="duckdb", optimize=False)
    rendered_star = df_star.sql(dialect="duckdb", optimize=False)

    # Derive adversarial grouping key names directly from any aliases/columns in the rendered SQL
    parsed = parse_one(rendered_star, read="duckdb")
    derived = {
        ident.name
        for ident in parsed.find_all(exp.Identifier)
        if ident.name.lower() not in {"late_adv", "x", "y", "a_n", "a_m", "b_n", "b_m"}
        and not ident.name.lower().startswith("t")
    }
    derived.update({"a__sqlframe_p0", "a__sqlframe_p1", "b__sqlframe_p1", "A__SQLFRAME_P1"})

    for gname in sorted(derived):
        conn.execute(
            f"CREATE OR REPLACE TABLE late_adv AS SELECT 'red' AS x, 9 AS y, 51 AS \"{gname}\""
        )
        res = conn.execute(rendered)
        assert res.fetchall() == [(0, 1, "red")], f"failed for derived key {gname}: {rendered}"
        assert [c[0] for c in res.description] == ["a_n", "b_n", "b_m"]
        res_star = conn.execute(rendered_star)
        assert res_star.fetchall() == [(51, 0, None, 1, "red")]
        assert [c[0] for c in res_star.description] == [gname, "a_n", "a_m", "b_n", "b_m"]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize(
    "extra_agg, extra_suffix, explicit_col, expected_star_num, expected_star_str",
    [
        (
            "MAX(1)",
            "max(1)",
            "`b_max(1)`",
            [(None, None, None, 1, 42, 1)],
            [(0, None, None, 1, "red", 1)],
        ),
        (
            "MAX(1) AS k",
            "k",
            "b_k",
            [(None, None, None, 1, 42, 1)],
            [(0, None, None, 1, "red", 1)],
        ),
        (
            "MAX(CAST(x AS DOUBLE))",
            "max(cast(x as double))",
            "`b_max(CAST(x AS DOUBLE))`",
            [(None, None, None, 1, 42, 42.0)],
            None,
        ),
        (
            "MAX(CAST(x AS DOUBLE)) AS k",
            "k",
            "b_k",
            [(None, None, None, 1, 42, 42.0)],
            None,
        ),
    ],
)
def test_pivot_known_unaliased_sibling_does_not_reject(
    duckdb_output_session,
    qualify,
    extra_agg,
    extra_suffix,
    explicit_col,
    expected_star_num,
    expected_star_str,
):
    if qualify and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")
    session = duckdb_output_session
    conn = session._conn

    cases = [("SELECT 42 AS x, 9 AS y", [(1, 42)], expected_star_num)]
    if expected_star_str is not None:
        cases.append(("SELECT 'red' AS x, 9 AS y", [(1, "red")], expected_star_str))

    for setup_sql, exp_proj, exp_star in cases:
        conn.execute(f"CREATE OR REPLACE TABLE t AS {setup_sql}")
        q_proj = (
            "SELECT b_n, b_m FROM t "
            f"PIVOT (COUNT(x) AS n, MAX(x) AS m, {extra_agg} FOR y IN (7 AS a, 9 AS b))"
        )
        q_proj_extra = (
            f"SELECT b_n, b_m, {explicit_col} FROM t "
            f"PIVOT (COUNT(x) AS n, MAX(x) AS m, {extra_agg} FOR y IN (7 AS a, 9 AS b))"
        )
        q_star = (
            "SELECT * FROM t "
            f"PIVOT (COUNT(x) AS n, MAX(x) AS m, {extra_agg} FOR y IN (7 AS a, 9 AS b))"
        )
        expected_star_cols = ["a_n", "a_m", f"a_{extra_suffix}", "b_n", "b_m", f"b_{extra_suffix}"]

        for query, expected, exp_cols in (
            (q_proj, exp_proj, ["b_n", "b_m"]),
            (
                q_proj_extra,
                [(exp_proj[0][0], exp_proj[0][1], exp_star[0][5])],
                ["b_n", "b_m", f"b_{extra_suffix}"],
            ),
            (q_star, exp_star, expected_star_cols),
        ):
            df = session.sql(query, qualify=qualify)
            rows = [tuple(r) for r in df.collect()]
            assert rows == expected
            assert df.collect()[0].__fields__ == exp_cols
            sqls = [df.sql(dialect="duckdb", optimize=False)]
            if SQLGLOT_VERSION < Version("30.24") and not (qualify and query != q_star):
                sqls.extend([df.sql(), df.sql(dialect="duckdb", optimize=True)])
            for sql in sqls:
                res = conn.execute(sql)
                assert res.fetchall() == expected
                assert [c[0] for c in res.description] == exp_cols
            spark_sql = df.sql(dialect="spark", optimize=False)
            assert "TYPEOF" not in spark_sql.upper()
            assert "PIVOT" in spark_sql.upper()


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("mode", ["unregistered", "registered", "late_bound"])
@pytest.mark.parametrize("label_sql", ["9 AS b", "'9' AS b"])
def test_pivot_preserves_key_type_for_mixed_counts(duckdb_output_session, qualify, mode, label_sql):
    if qualify and mode != "registered" and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")
    session = duckdb_output_session
    conn = session._conn
    setup_sql = (
        "CREATE TABLE tk AS SELECT * FROM "
        "(VALUES (8, '09'), (3, '9'), (1, 'other'), (2, ' 9 '), (4, '9.0')) AS v(x, y)"
    )
    if mode != "late_bound":
        conn.execute(setup_sql)
        if mode == "registered":
            session.catalog.add_table("tk", session.catalog.get_columns("tk"))

    query = f"SELECT * FROM tk PIVOT (COUNT(x) AS n, MAX(x) AS m FOR y IN ({label_sql}))"
    df = session.sql(query, qualify=qualify)
    sqls = [df.sql(dialect="duckdb", optimize=False)]
    if SQLGLOT_VERSION < Version("30.24") or (mode == "registered" and not qualify):
        sqls.extend([df.sql(), df.sql(dialect="duckdb", optimize=True)])

    if mode == "late_bound":
        conn.execute(setup_sql)

    rows = [tuple(r) for r in df.collect()]
    assert rows == [(1, 3)]
    assert df.collect()[0].__fields__ == ["b_n", "b_m"]
    for sql in sqls:
        res = conn.execute(sql)
        assert res.fetchall() == [(1, 3)]
        assert [c[0] for c in res.description] == ["b_n", "b_m"]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize(
    "setup_sql, in_clause, expected_rows, expected_cols",
    [
        (
            "SELECT 3 AS x, CAST(NULL AS INT) AS y",
            "CAST(NULL AS INT) AS z",
            [(1, 3)],
            ["z_n", "z_m"],
        ),
        (
            "SELECT 3 AS x, CAST(NULL AS INT) AS y",
            "NULL AS z, 9 AS b",
            [(1, 3, None, None)],
            ["z_n", "z_m", "b_n", "b_m"],
        ),
        (
            "SELECT 'red' AS x, CAST(NULL AS INT) AS y",
            "CAST(NULL AS INT) AS z, 9 AS b",
            [(1, "red", 0, None)],
            ["z_n", "z_m", "b_n", "b_m"],
        ),
        (
            "SELECT CAST(NULL AS INT) AS x, CAST(NULL AS INT) AS y",
            "CAST(NULL AS INT) AS z, 9 AS b",
            [(0, None, None, None)],
            ["z_n", "z_m", "b_n", "b_m"],
        ),
        (
            "SELECT * FROM (VALUES (8, '09'), (3, '9'), (5, CAST(NULL AS VARCHAR)), (1, 'other')) AS v(x, y)",
            "9 AS b, CAST(NULL AS VARCHAR) AS z",
            [(1, 3, 1, 5)],
            ["b_n", "b_m", "z_n", "z_m"],
        ),
    ],
)
def test_pivot_typed_null_and_coercion_with_mixed_counts(
    duckdb_output_session, qualify, setup_sql, in_clause, expected_rows, expected_cols
):
    if qualify and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")
    session = duckdb_output_session
    conn = session._conn
    conn.execute(f"CREATE TABLE se AS {setup_sql}")
    query = f"SELECT * FROM se PIVOT (COUNT(x) AS n, MAX(x) AS m FOR y IN ({in_clause}))"
    df = session.sql(query, qualify=qualify)
    rows = [tuple(r) for r in df.collect()]
    assert rows == expected_rows
    assert df.collect()[0].__fields__ == expected_cols
    sqls = [df.sql(dialect="duckdb", optimize=False)]
    if SQLGLOT_VERSION < Version("30.24"):
        sqls.extend([df.sql(), df.sql(dialect="duckdb", optimize=True)])
    for sql in sqls:
        res = conn.execute(sql)
        assert res.fetchall() == expected_rows
        assert [c[0] for c in res.description] == expected_cols


@pytest.mark.parametrize("with_group", [False, True])
@pytest.mark.parametrize(
    "threshold, num_buckets, expected_calls, expected_first_maxes",
    [
        (20, 20, 60, (2, 7, 14)),
        (20, 21, 3, (2, 4, 8)),
        (1, 1, 3, (2,)),
        (1, 2, 3, (2, 4)),
    ],
)
def test_pivot_wide_and_threshold_matches_native_sequence_evaluations(
    duckdb_output_session, with_group, threshold, num_buckets, expected_calls, expected_first_maxes
):
    session = duckdb_output_session
    conn = session._conn
    if with_group:
        conn.execute(
            "CREATE TABLE tw AS SELECT * FROM (VALUES (1, 1, 51), (2, 2, 51), (5, 3, 51)) "
            "AS v(x, y, k1__p0)"
        )
    else:
        conn.execute("CREATE TABLE tw AS SELECT * FROM (VALUES (1, 1), (2, 2), (5, 3)) AS v(x, y)")

    conn.execute(f"SET pivot_filter_threshold={threshold}")
    labels = ", ".join(f"{i} AS k{i}" for i in range(1, num_buckets + 1))
    query = (
        f"SELECT * FROM tw PIVOT (COUNT(x) AS n, MAX(NEXTVAL('sq') + x) AS m FOR y IN ({labels}))"
    )

    # Compare directly against native DuckDB PIVOT oracle
    conn.execute("CREATE OR REPLACE SEQUENCE sq START 1")
    nat_rows = conn.execute(query).fetchall()
    nat_calls = conn.execute(
        "SELECT last_value FROM duckdb_sequences() WHERE sequence_name = 'sq'"
    ).fetchone()[0]
    assert nat_calls == expected_calls

    # Rendering repeatedly must not advance the sequence
    conn.execute("CREATE OR REPLACE SEQUENCE sq START 1")
    df = session.sql(query, qualify=False)
    sqls = [df.sql(dialect="duckdb", optimize=False)]
    if SQLGLOT_VERSION < Version("30.24"):
        sqls.extend([df.sql(), df.sql(dialect="duckdb", optimize=True)])
    assert (
        conn.execute(
            "SELECT last_value FROM duckdb_sequences() WHERE sequence_name = 'sq'"
        ).fetchone()[0]
        is None
    )

    offset = 1 if with_group else 0
    for exec_fn in (
        lambda: [tuple(r) for r in df.collect()],
        *[lambda s=sql: conn.execute(s).fetchall() for sql in sqls],
    ):
        conn.execute("CREATE OR REPLACE SEQUENCE sq START 1")
        got = exec_fn()
        got_calls = conn.execute(
            "SELECT last_value FROM duckdb_sequences() WHERE sequence_name = 'sq'"
        ).fetchone()[0]
        assert got_calls == nat_calls
        if with_group:
            assert got[0][0] == 51
        got_maxes = tuple(got[0][offset + 2 * i + 1] for i in range(len(expected_first_maxes)))
        assert got_maxes == expected_first_maxes
        assert tuple(got[0][offset + 2 * i] for i in range(len(expected_first_maxes))) == (
            1,
        ) * len(expected_first_maxes)
        # Missing buckets (if any) must be NULL for numeric PivotFirst
        if num_buckets > 3:
            assert got[0][offset + 6] is None
            assert nat_rows[0][offset + 6] == 0


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
@pytest.mark.parametrize(
    "setup_sql, in_clause, expected_rows, expected_cols, explicit_col",
    [
        (
            "SELECT 3 AS x, CAST(NULL AS INT) AS y",
            "NULL",
            [(1, 3)],
            ["null_n", "null_m"],
            "null_m",
        ),
        (
            "SELECT * FROM (VALUES (3, CAST(NULL AS INT)), (5, 9)) AS v(x, y)",
            "9, NULL",
            [(1, 5, 1, 3)],
            ["9_n", "9_m", "null_n", "null_m"],
            "`9_m`",
        ),
        (
            "SELECT * FROM (VALUES (3, TRUE), (5, FALSE)) AS v(x, y)",
            "TRUE, FALSE",
            [(1, 3, 1, 5)],
            ["true_n", "true_m", "false_n", "false_m"],
            "true_m",
        ),
        (
            "SELECT 3 AS x, DATE '2020-03-18' AS y",
            "DATE '2020-03-18'",
            [(1, 3)],
            ["2020-03-18_n", "2020-03-18_m"],
            "`2020-03-18_m`",
        ),
        (
            "SELECT 3 AS x, 9 AS y",
            "CAST(9 AS INT)",
            [(1, 3)],
            ["9_n", "9_m"],
            "`9_m`",
        ),
        (
            "SELECT 'red' AS x, TRUE AS y",
            "TRUE, FALSE",
            [(1, "red", 0, None)],
            ["true_n", "true_m", "false_n", "false_m"],
            "false_n",
        ),
        (
            "SELECT * FROM (VALUES (3, TRUE), (5, FALSE)) AS v(x, y)",
            "TRUE AS t, FALSE AS f",
            [(1, 3, 1, 5)],
            ["t_n", "t_m", "f_n", "f_m"],
            "t_m",
        ),
        (
            "SELECT 3 AS x, DATE '2020-03-18' AS y",
            "DATE '2020-03-18' AS d",
            [(1, 3)],
            ["d_n", "d_m"],
            "d_m",
        ),
    ],
)
def test_pivot_unaliased_standard_constant_buckets_for_mixed_counts(
    duckdb_output_session,
    qualify,
    registered,
    setup_sql,
    in_clause,
    expected_rows,
    expected_cols,
    explicit_col,
):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")
    is_unaliased_bool = in_clause == "TRUE, FALSE"
    if qualify and registered and is_unaliased_bool:
        pytest.skip("SQLGlot expands registered unaliased boolean PIVOT columns as _n/_m on main")
    session = duckdb_output_session
    conn = session._conn
    conn.execute(f"CREATE TABLE tb AS {setup_sql}")
    if registered:
        session.catalog.add_table("tb", session.catalog.get_columns("tb"))

    q_star = f"SELECT * FROM tb PIVOT (COUNT(x) AS n, MAX(x) AS m FOR y IN ({in_clause}))"
    df = session.sql(q_star, qualify=qualify)
    rows = [tuple(r) for r in df.collect()]
    assert rows == expected_rows
    assert [c.lower() for c in df.collect()[0].__fields__] == [c.lower() for c in expected_cols]
    sqls = [df.sql(dialect="duckdb", optimize=False)]
    if (SQLGLOT_VERSION < Version("30.24") and not (registered and is_unaliased_bool)) or (
        registered and not qualify and not is_unaliased_bool
    ):
        sqls.extend([df.sql(), df.sql(dialect="duckdb", optimize=True)])
    for sql in sqls:
        res = conn.execute(sql)
        assert res.fetchall() == expected_rows
        assert [c[0].lower() for c in res.description] == [c.lower() for c in expected_cols]

    # Explicit projection of a generated column
    exp_idx = [c.lower() for c in expected_cols].index(explicit_col.strip("`").lower())
    q_proj = (
        f"SELECT {explicit_col} FROM tb PIVOT (COUNT(x) AS n, MAX(x) AS m FOR y IN ({in_clause}))"
    )
    df_p = session.sql(q_proj, qualify=qualify)
    assert [tuple(r) for r in df_p.collect()] == [(expected_rows[0][exp_idx],)]
    p_sqls = [df_p.sql(dialect="duckdb", optimize=False)]
    if (
        SQLGLOT_VERSION < Version("30.24")
        and not qualify
        and not (registered and is_unaliased_bool)
    ) or (registered and not qualify and not is_unaliased_bool):
        p_sqls.extend([df_p.sql(), df_p.sql(dialect="duckdb", optimize=True)])
    for sql in p_sqls:
        assert conn.execute(sql).fetchall() == [(expected_rows[0][exp_idx],)]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize(
    "query, expected_sql, expected_collect",
    [
        (
            "SELECT (SELECT MAX(b.a) FROM b.a) AS x FROM b WHERE FALSE",
            [],
            [],
        ),
        (
            "SELECT (SELECT MAX(b.a) FROM b.a) AS x FROM b WHERE TRUE",
            [({"a": 15, "x": 16},)],
            [(Row(a=15, x=16),)],
        ),
        (
            "SELECT (SELECT MAX(j) FROM b.a AS j) AS x FROM b WHERE FALSE",
            [],
            [],
        ),
        (
            "SELECT (SELECT MAX(j) FROM b.a AS j) AS x FROM b WHERE TRUE",
            [({"a": 15, "x": 16},)],
            [(Row(a=15, x=16),)],
        ),
        (
            "SELECT (SELECT MAX(b.a.x) FROM b.a) AS x FROM b WHERE FALSE",
            [],
            [],
        ),
        (
            "SELECT (SELECT MAX(b.a.x) FROM b.a) AS x FROM b WHERE TRUE",
            [(16,)],
            [(16,)],
        ),
        (
            "SELECT (SELECT MAX(b.a) FROM b.a AS j) AS x FROM b WHERE TRUE",
            [(7,)],
            [(7,)],
        ),
        (
            "SELECT (SELECT MAX(b.a) FROM b.a AS j) AS x FROM b WHERE FALSE",
            [(None,)],
            [(None,)],
        ),
    ],
)
def test_qualified_local_whole_row_not_captured_by_outer_view(
    duckdb_output_session, qualify, query, expected_sql, expected_collect
):
    session = duckdb_output_session
    conn = session._conn
    conn.execute("CREATE SCHEMA b")
    conn.execute("CREATE TABLE b.a AS SELECT 15 AS a, 16 AS x")
    session.sql("SELECT 7 AS a", dialect="duckdb").createOrReplaceTempView("b")

    # Verify against native DuckDB with a matching temp view
    conn.execute("CREATE TEMP VIEW b AS SELECT 7 AS a")
    assert conn.execute(query).fetchall() == expected_sql
    conn.execute("DROP VIEW b")

    df = session.sql(query, dialect="duckdb", qualify=qualify)
    rows = df.collect()
    assert [tuple(r) for r in rows] == expected_collect
    if rows:
        assert rows[0].__fields__ == ["x"]
    for sql in (
        df.sql(),
        df.sql(dialect="duckdb", optimize=True),
        df.sql(dialect="duckdb", optimize=False),
    ):
        res = conn.execute(sql)
        assert res.fetchall() == expected_sql
        assert [c[0] for c in res.description] == ["x"]


@pytest.mark.parametrize("qualify", [False, True])
def test_qualified_local_whole_row_full_100264_join(duckdb_output_session, qualify):
    session = duckdb_output_session
    conn = session._conn
    conn.execute("CREATE SCHEMA b")
    conn.execute("CREATE TABLE b.a AS SELECT 15 AS a, 16 AS x")
    session.sql("SELECT 7 AS a", dialect="duckdb").createOrReplaceTempView("b")
    session.sql("SELECT 10 AS a", dialect="duckdb").createOrReplaceTempView("s")
    query = "SELECT (SELECT MAX(b.a) FROM b.a) AS x FROM b JOIN s ON s.a > 17"

    df = session.sql(query, dialect="duckdb", qualify=qualify)
    assert df.collect() == []
    for sql in (
        df.sql(),
        df.sql(dialect="duckdb", optimize=True),
        df.sql(dialect="duckdb", optimize=False),
    ):
        res = conn.execute(sql)
        assert res.fetchall() == []
        assert [c[0] for c in res.description] == ["x"]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize(
    "where_clause, expected",
    [
        ("WHERE b <> 19", [(11, 9)]),
        ("WHERE b = 9", [(11, 9)]),
        ("WHERE b = 11", []),
    ],
)
def test_select_alias_does_not_shadow_physical_input_column_71346(
    duckdb_output_session, qualify, where_clause, expected
):
    session = duckdb_output_session
    conn = session._conn
    conn.execute("CREATE TABLE s AS SELECT 8 AS z, 9 AS b")
    conn.execute("CREATE SCHEMA s")
    conn.execute(
        "CREATE TABLE s.s AS SELECT {'z': 10, 's': 11} AS x, 12 AS b, "
        "{'a': {'a': 13, 's': 14}, 'z': 15} AS s"
    )
    query = f"SELECT (SELECT MAX(s.s.x.s) FROM s.s) AS b, b AS a FROM s {where_clause}"
    assert conn.execute(query).fetchall() == expected

    df = session.sql(query, dialect="duckdb", qualify=qualify)
    rows = df.collect()
    assert [tuple(r) for r in rows] == expected
    if rows:
        assert rows[0].__fields__ == ["b", "a"]
    for sql in (
        df.sql(),
        df.sql(dialect="duckdb", optimize=True),
        df.sql(dialect="duckdb", optimize=False),
    ):
        res = conn.execute(sql)
        assert res.fetchall() == expected
        assert [c[0] for c in res.description] == ["b", "a"]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize(
    "query, expected, requires_unregistered_col",
    [
        ("SELECT 100 AS b, b AS a FROM (SELECT 9 AS b) AS s WHERE b = 9", [(100, 9)], False),
        ("SELECT 100 AS b, b AS a FROM (SELECT 9 AS b) AS s WHERE b = 100", [], False),
        (
            "SELECT x + 1 AS b, b + 1 AS a FROM (SELECT 10 AS x) AS t WHERE b = 11",
            [(11, 12)],
            False,
        ),
        ("SELECT x + 1 AS b, b + 1 AS a FROM t WHERE b = 11", [(11, 12)], True),
        ("SELECT b + 1 AS b, b AS a FROM s WHERE b = 9", [(10, 9)], False),
        (
            "SELECT b + 1 AS b, COUNT(*) AS a FROM s GROUP BY b + 1 HAVING b + 1 > 0",
            [(10, 1)],
            False,
        ),
    ],
)
def test_select_alias_vs_input_column_controls(
    duckdb_output_session, qualify, query, expected, requires_unregistered_col
):
    session = duckdb_output_session
    conn = session._conn
    conn.execute("CREATE TABLE s AS SELECT 8 AS z, 9 AS b")
    conn.execute("CREATE TABLE t AS SELECT 10 AS x")
    assert conn.execute(query).fetchall() == expected

    if qualify and requires_unregistered_col and SQLGLOT_VERSION >= Version("30.24"):
        with pytest.raises(OptimizeError):
            session.sql(query, dialect="duckdb", qualify=True)
        return

    df = session.sql(query, dialect="duckdb", qualify=qualify)
    rows = df.collect()
    assert [tuple(r) for r in rows] == expected
    for sql in (
        df.sql(),
        df.sql(dialect="duckdb", optimize=True),
        df.sql(dialect="duckdb", optimize=False),
    ):
        res = conn.execute(sql)
        assert res.fetchall() == expected
        assert [c[0] for c in res.description] == ["b", "a"]


@pytest.mark.parametrize("input_dialect", ["spark", "duckdb"])
@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("source_mode", ["unregistered", "registered", "cte"])
@pytest.mark.parametrize(
    "predicate, expected",
    [
        ("b = 9", [(11, 9, 1)]),
        ("b = 11", []),
    ],
)
def test_duckdb_qualify_preserves_input_scope_over_select_alias(
    input_dialect, qualify, source_mode, predicate, expected
):
    session = (
        DuckDBSession.builder.config("sqlframe.input.dialect", input_dialect)
        .config("sqlframe.output.dialect", "duckdb")
        .getOrCreate()
    )
    conn = session._conn
    if source_mode == "cte":
        query = (
            "WITH t AS (SELECT 9 AS b) "
            f"SELECT 11 AS b, b AS a, ROW_NUMBER() OVER () AS rn FROM t QUALIFY {predicate}"
        )
    else:
        conn.execute("CREATE TABLE t AS SELECT 9 AS b")
        if source_mode == "registered":
            session.catalog.add_table("t", session.catalog.get_columns("t"))
        query = f"SELECT 11 AS b, b AS a, ROW_NUMBER() OVER () AS rn FROM t QUALIFY {predicate}"

    assert conn.execute(query).fetchall() == expected

    df = session.sql(query, dialect="duckdb", qualify=qualify)
    rows = df.collect()
    assert [tuple(r) for r in rows] == expected
    if rows:
        assert rows[0].__fields__ == ["b", "a", "rn"]
    for sql in (
        df.sql(),
        df.sql(dialect="duckdb", optimize=True),
        df.sql(dialect="duckdb", optimize=False),
    ):
        res = conn.execute(sql)
        assert res.fetchall() == expected
        assert [c[0] for c in res.description] == ["b", "a", "rn"]


@pytest.mark.parametrize("input_dialect", ["spark", "duckdb"])
@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
@pytest.mark.parametrize(
    "select_body, qualify_clause, expected, expected_cols",
    [
        (
            "k, 11 AS b, b AS a, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn",
            "b = 9 AND rn = 1",
            [(1, 11, 9, 1)],
            ["k", "b", "a", "rn"],
        ),
        (
            "k, 11 AS b, b AS a, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn",
            "b = 11 AND rn = 1",
            [(2, 11, 11, 1)],
            ["k", "b", "a", "rn"],
        ),
        (
            "k, 11 AS b, b AS a, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn",
            "b = 9",
            [(1, 11, 9, 1), (1, 11, 9, 2), (2, 11, 9, 2)],
            ["k", "b", "a", "rn"],
        ),
        (
            "k, 11 AS b, b AS a, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn",
            "b = 11",
            [(2, 11, 11, 1)],
            ["k", "b", "a", "rn"],
        ),
        (
            "k, b + 1 AS c, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn",
            "c = 10 AND rn = 1",
            [(1, 10, 1)],
            ["k", "c", "rn"],
        ),
        (
            "k, 11 AS b, b AS a, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn",
            "rn = 1",
            [(1, 11, 9, 1), (2, 11, 11, 1)],
            ["k", "b", "a", "rn"],
        ),
    ],
)
def test_duckdb_qualify_multirow_window_partitions(
    input_dialect, qualify, registered, select_body, qualify_clause, expected, expected_cols
):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ requires table schema to resolve extra columns on qualify=True")
    session = (
        DuckDBSession.builder.config("sqlframe.input.dialect", input_dialect)
        .config("sqlframe.output.dialect", "duckdb")
        .getOrCreate()
    )
    conn = session._conn
    conn.execute(
        "CREATE TABLE mp AS SELECT * FROM "
        "(VALUES (1, 9, 10), (1, 9, 20), (2, 11, 30), (2, 9, 40)) AS v(k, b, v)"
    )
    if registered:
        session.catalog.add_table("mp", session.catalog.get_columns("mp"))

    query = f"SELECT {select_body} FROM mp QUALIFY {qualify_clause}"
    assert sorted(conn.execute(query).fetchall()) == expected

    df = session.sql(query, dialect="duckdb", qualify=qualify)
    rows = df.collect()
    assert sorted(tuple(r) for r in rows) == expected
    if rows:
        assert rows[0].__fields__ == expected_cols
    for sql in (
        df.sql(),
        df.sql(dialect="duckdb", optimize=True),
        df.sql(dialect="duckdb", optimize=False),
    ):
        res = conn.execute(sql)
        assert sorted(res.fetchall()) == expected
        assert [c[0] for c in res.description] == expected_cols


@pytest.mark.parametrize("registered", [False, True])
def test_chained_same_name_projection_preserves_parent_links(
    duckdb_output_session, tmp_path, registered
):
    session = duckdb_output_session
    conn = session._conn
    conn.execute("CREATE TABLE src AS SELECT 4 AS a, 2 AS c")
    if registered:
        session.catalog.add_table("src", session.catalog.get_columns("src"))

    # 1. Table DataFrame chain + SQL-sourced chain
    for base_df in (
        session.table("src").select((F.col("a") * 10).alias("a")),
        session.sql("SELECT a * 10 AS a, c FROM src", qualify=False),
    ):
        df = base_df.select((F.col("a") + 1).alias("a"), F.col("a").alias("t"))
        assert [tuple(r) for r in df.collect()] == [(41, 40)]
        assert df.collect()[0].__fields__ == ["a", "t"]
        for sql in (
            df.sql(),
            df.sql(dialect="duckdb", optimize=True),
            df.sql(dialect="duckdb", optimize=False),
        ):
            res = conn.execute(sql)
            assert res.fetchall() == [(41, 40)]
            assert [c[0] for c in res.description] == ["a", "t"]

    # 2. Parquet reader with schema cast + chained same-name projection
    pq_frac = tmp_path / "frac.parquet"
    conn.execute(
        f"COPY (SELECT 1.9::DOUBLE AS a, 'x' AS b, 3 AS c) TO '{pq_frac}' (FORMAT parquet)"
    )
    reader_df = session.read.load(
        str(pq_frac), format="parquet", schema="a int, b string, c bigint"
    ).select(F.col("a").cast("int").alias("a"), F.col("a").cast("string").alias("t"))
    reader_rows = [tuple(r) for r in reader_df.collect()]
    assert len(reader_rows) == 1
    assert reader_rows[0][1] == str(reader_rows[0][0])
    assert reader_rows[0][1] != "1.9"
    assert reader_df.collect()[0].__fields__ == ["a", "t"]
    for sql in (
        reader_df.sql(),
        reader_df.sql(dialect="duckdb", optimize=True),
        reader_df.sql(dialect="duckdb", optimize=False),
    ):
        res = conn.execute(sql)
        assert res.fetchall() == reader_rows
        assert [c[0] for c in res.description] == ["a", "t"]

    # 3. Spark view projection + window (view | cast | spark | True)
    session.createDataFrame(
        [(1.9, "x", 3)], "a double, b string, c bigint"
    ).createOrReplaceTempView("v_proj")
    view_df = session.sql(
        "SELECT CAST(a AS INT) AS a, b, CAST(SUM(c) OVER (PARTITION BY b) AS INT) AS c FROM v_proj"
    ).select(
        F.col("a").cast("int").alias("a"),
        F.col("a").cast("string").alias("t"),
        F.sum("c").over(Window.partitionBy("b")).cast("bigint").alias("w"),
    )
    view_rows = [tuple(r) for r in view_df.collect()]
    assert len(view_rows) == 1
    assert view_rows[0][1] == str(view_rows[0][0])
    assert view_rows[0][1] != "1.9"
    assert view_rows[0][2] == 3
    assert view_df.collect()[0].__fields__ == ["a", "t", "w"]
    for sql in (
        view_df.sql(),
        view_df.sql(dialect="duckdb", optimize=True),
        view_df.sql(dialect="duckdb", optimize=False),
    ):
        res = conn.execute(sql)
        assert res.fetchall() == view_rows
        assert [c[0] for c in res.description] == ["a", "t", "w"]
    spark_opt = parse_one(view_df.sql(dialect="spark", optimize=True), read="spark").assert_is(
        exp.Select
    )
    assert any(
        "a" in cte.this.named_selects for cte in spark_opt.ctes if isinstance(cte.this, exp.Select)
    )


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("mode", ["unregistered", "registered", "late_bound"])
@pytest.mark.parametrize(
    "setup_sql, query, expected_rows, expected_cols",
    [
        # Grouping column k collides with aggregate argument __g_k
        (
            "SELECT 57 AS k, 3 AS __g_k, 9 AS y",
            "SELECT * FROM t_p1 PIVOT (COUNT(__g_k) AS n, MAX(__g_k) AS m FOR y IN (9 AS b))",
            [(57, 1, 3)],
            ["k", "b_n", "b_m"],
        ),
        # Reversed column order and explicit/filtered projection
        (
            "SELECT 3 AS __g_k, 9 AS y, 57 AS k",
            "SELECT b_m FROM t_p1 PIVOT (COUNT(__g_k) AS n, MAX(__g_k) AS m FOR y IN (9 AS b)) WHERE b_m = 3",
            [(3,)],
            ["b_m"],
        ),
        # Case-insensitive collision with uppercase "__G_K"
        (
            'SELECT 57 AS k, 3 AS "__G_K", 9 AS y',
            "SELECT * FROM t_p1 PIVOT (COUNT(`__G_K`) AS n, MAX(`__G_K`) AS m FOR y IN (9 AS b))",
            [(57, 1, 3)],
            ["k", "b_n", "b_m"],
        ),
        # Multirow grouping must not split into 3 rows
        (
            "SELECT * FROM (VALUES (7, 1, 9), (7, 2, 9), (8, 3, 9)) AS v(k, __g_k, y)",
            "SELECT * FROM t_p1 PIVOT (COUNT(__g_k) AS n, MAX(__g_k) AS m FOR y IN (9 AS b)) ORDER BY k",
            [(7, 2, 2), (8, 1, 3)],
            ["k", "b_n", "b_m"],
        ),
        # Collision with the pivot key column itself
        (
            "SELECT 57 AS k, 3 AS x, 9 AS __g_k",
            "SELECT * FROM t_p1 PIVOT (COUNT(x) AS n, MAX(x) AS m FOR __g_k IN (9 AS b))",
            [(57, 1, 3)],
            ["k", "b_n", "b_m"],
        ),
        # Forced second prefix (__g_ blocked by output __g_b, __g0_ blocked by input __g0_k)
        (
            "SELECT 57 AS k, 3 AS __g0_k, 9 AS y",
            "SELECT * FROM t_p1 PIVOT (COUNT(__g0_k) AS n, MAX(__g0_k) AS m FOR y IN (9 AS __g_b))",
            [(57, 1, 3)],
            ["k", "__g_b_n", "__g_b_m"],
        ),
        # Forced third prefix (__g_ by output, __g0_ by agg arg, __g1_ by pivot key)
        (
            "SELECT 57 AS k, 3 AS __g0_k, 9 AS __g1_y",
            "SELECT * FROM t_p1 PIVOT (COUNT(__g0_k) AS n, MAX(__g0_k) AS m FOR __g1_y IN (9 AS __g_b))",
            [(57, 1, 3)],
            ["k", "__g_b_n", "__g_b_m"],
        ),
    ],
)
def test_pivot_grouping_prefix_reserves_referenced_inputs(
    duckdb_output_session, qualify, mode, setup_sql, query, expected_rows, expected_cols
):
    if qualify and mode != "registered" and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")
    has_outer_clause = "WHERE " in query or "ORDER BY " in query

    session = duckdb_output_session
    conn = session._conn
    if mode != "late_bound":
        conn.execute(f"CREATE OR REPLACE TABLE t_p1 AS {setup_sql}")
        if mode == "registered":
            session.catalog.add_table("t_p1", session.catalog.get_columns("t_p1"))

    df = session.sql(query, qualify=qualify)
    sqls = [df.sql(dialect="duckdb", optimize=False)]
    if (
        SQLGLOT_VERSION < Version("30.24")
        and not (mode != "registered" and qualify and has_outer_clause)
    ) or (mode == "registered" and not qualify):
        sqls.extend([df.sql(), df.sql(dialect="duckdb", optimize=True)])

    if mode == "late_bound":
        conn.execute(f"CREATE OR REPLACE TABLE t_p1 AS {setup_sql}")

    got = df.collect()
    assert [tuple(r) for r in got] == expected_rows
    assert [c.lower() for c in got[0].__fields__] == [c.lower() for c in expected_cols]
    for sql in sqls:
        res = conn.execute(sql)
        assert res.fetchall() == expected_rows
        assert [c[0].lower() for c in res.description] == [c.lower() for c in expected_cols]


def test_pivot_grouping_prefix_adversarial_derived_prefix_and_subquery_cte(duckdb_output_session):
    import re

    session = duckdb_output_session
    conn = session._conn
    # Inspect the actual prefix chosen for a normal pivot, then create an adversarial paired input
    probe_df = session.sql(
        "SELECT * FROM t_adv PIVOT (COUNT(x) AS n, MAX(x) AS m FOR y IN (9 AS b))",
        qualify=False,
    )
    probe_sql = probe_df.sql(dialect="duckdb", optimize=False)
    m = re.search(r'AS "([^"]+)\\0"', probe_sql)
    assert m is not None, probe_sql
    chosen_prefix = m.group(1)
    adv_col = f"{chosen_prefix}k"

    # Both k and <chosen_prefix>k in the same table, CTE, and subquery
    conn.execute(f'CREATE OR REPLACE TABLE t_adv AS SELECT 57 AS k, 3 AS "{adv_col}", 9 AS y')
    for query in (
        f"SELECT * FROM t_adv PIVOT (COUNT(`{adv_col}`) AS n, MAX(`{adv_col}`) AS m FOR y IN (9 AS b))",
        f"WITH c AS (SELECT 57 AS k, 3 AS `{adv_col}`, 9 AS y) "
        f"SELECT * FROM c PIVOT (COUNT(`{adv_col}`) AS n, MAX(`{adv_col}`) AS m FOR y IN (9 AS b))",
        f"SELECT * FROM (SELECT 57 AS k, 3 AS `{adv_col}`, 9 AS y) AS sub "
        f"PIVOT (COUNT(`{adv_col}`) AS n, MAX(`{adv_col}`) AS m FOR y IN (9 AS b))",
    ):
        df = session.sql(query, qualify=False)
        got = df.collect()
        assert [tuple(r) for r in got] == [(57, 1, 3)]
        assert list(got[0].__fields__) == ["k", "b_n", "b_m"]
        res = conn.execute(df.sql(dialect="duckdb", optimize=False))
        assert res.fetchall() == [(57, 1, 3)]
        assert [c[0] for c in res.description] == ["k", "b_n", "b_m"]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
@pytest.mark.parametrize(
    "setup_sql, in_clause, expected_rows, expected_cols, explicit_col, expected_val",
    [
        (
            "SELECT 3 AS x, 9 AS y",
            "CAST('09' AS INT)",
            [(1, 3)],
            ["9_n", "9_m"],
            "`9_m`",
            3,
        ),
        (
            "SELECT 3 AS x, -9 AS y",
            "CAST(' -09 ' AS INT)",
            [(1, 3)],
            ["-9_n", "-9_m"],
            "`-9_m`",
            3,
        ),
        (
            "SELECT 3 AS x, 9::BIGINT AS y",
            "CAST('+09' AS BIGINT)",
            [(1, 3)],
            ["9_n", "9_m"],
            "`9_m`",
            3,
        ),
        (
            "SELECT 3 AS x, 9.0::DECIMAL(4, 1) AS y",
            "CAST(9 AS DECIMAL(4, 1))",
            [(1, 3)],
            ["9.0_n", "9.0_m"],
            "`9.0_m`",
            3,
        ),
        (
            "SELECT 3 AS x, (-9.80)::DECIMAL(4, 2) AS y",
            "CAST(-9.8 AS DECIMAL(4, 2))",
            [(1, 3)],
            ["-9.80_n", "-9.80_m"],
            "`-9.80_m`",
            3,
        ),
        (
            "SELECT 3 AS x, 9 AS y",
            "TRY_CAST('09' AS INT)",
            [(1, 3)],
            ["9_n", "9_m"],
            "`9_m`",
            3,
        ),
        (
            "SELECT 3 AS x, NULL::INT AS y",
            "TRY_CAST('abc' AS INT)",
            [(1, 3)],
            ["null_n", "null_m"],
            "`null_m`",
            3,
        ),
        (
            "SELECT 3 AS x, 9 AS y",
            "CAST('09' AS INT) AS custom",
            [(1, 3)],
            ["custom_n", "custom_m"],
            "custom_m",
            3,
        ),
        (
            "SELECT 3 AS x, 3 AS y",
            "1 + 2",
            [(1, 3)],
            ["3_n", "3_m"],
            "`3_m`",
            3,
        ),
        (
            "SELECT 3 AS x, 3 AS y",
            "1 + 2 AS b",
            [(1, 3)],
            ["b_n", "b_m"],
            "b_m",
            3,
        ),
        (
            "SELECT 3 AS x, -3 AS y",
            "-(1 + 2)",
            [(1, 3)],
            ["-3_n", "-3_m"],
            "`-3_m`",
            3,
        ),
        (
            "SELECT 3 AS x, 4 AS y",
            "10 - 3 * 2",
            [(1, 3)],
            ["4_n", "4_m"],
            "`4_m`",
            3,
        ),
        (
            "SELECT 3 AS x, 4.0::DECIMAL(3, 1) AS y",
            "1.5 + 2.5",
            [(1, 3)],
            ["4.0_n", "4.0_m"],
            "`4.0_m`",
            3,
        ),
    ],
)
def test_pivot_unaliased_cast_and_constant_arithmetic_bucket_names(
    duckdb_output_session,
    qualify,
    registered,
    setup_sql,
    in_clause,
    expected_rows,
    expected_cols,
    explicit_col,
    expected_val,
):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")

    session = duckdb_output_session
    conn = session._conn
    conn.execute(f"CREATE OR REPLACE TABLE t_cn AS {setup_sql}")
    if registered:
        session.catalog.add_table("t_cn", session.catalog.get_columns("t_cn"))

    q_star = f"SELECT * FROM t_cn PIVOT (COUNT(x) AS n, MAX(x) AS m FOR y IN ({in_clause}))"
    df = session.sql(q_star, qualify=qualify)
    got = df.collect()
    assert [tuple(r) for r in got] == expected_rows
    assert list(got[0].__fields__) == expected_cols

    sqls = [df.sql(dialect="duckdb", optimize=False)]
    if SQLGLOT_VERSION < Version("30.24") or (registered and not qualify):
        sqls.extend([df.sql(), df.sql(dialect="duckdb", optimize=True)])
    for sql in sqls:
        res = conn.execute(sql)
        assert res.fetchall() == expected_rows
        assert [c[0] for c in res.description] == expected_cols

    q_proj = (
        f"SELECT {explicit_col} AS picked FROM t_cn "
        f"PIVOT (COUNT(x) AS n, MAX(x) AS m FOR y IN ({in_clause}))"
    )
    df_p = session.sql(q_proj, qualify=qualify)
    assert [tuple(r) for r in df_p.collect()] == [(expected_val,)]
    p_sqls = [df_p.sql(dialect="duckdb", optimize=False)]
    if (SQLGLOT_VERSION < Version("30.24") and not qualify) or (registered and not qualify):
        p_sqls.extend([df_p.sql(), df_p.sql(dialect="duckdb", optimize=True)])
    for sql in p_sqls:
        assert conn.execute(sql).fetchall() == [(expected_val,)]

    # Single-aggregate unaliased PIVOT must preserve bare bucket column name (no _max(x) suffix)
    single_col = expected_cols[0].rsplit("_", 1)[0]
    if not (registered and qualify and single_col == "null"):
        q_s = f"SELECT * FROM t_cn PIVOT (MAX(x) FOR y IN ({in_clause}))"
        df_s = session.sql(q_s, qualify=qualify)
        got_s = df_s.collect()
        assert [tuple(r) for r in got_s] == [(expected_val,)]
        assert list(got_s[0].__fields__) == [single_col]
        q_sp = f"SELECT `{single_col}` AS picked FROM t_cn PIVOT (MAX(x) FOR y IN ({in_clause}))"
        df_sp = session.sql(q_sp, qualify=qualify)
        assert [tuple(r) for r in df_sp.collect()] == [(expected_val,)]


def test_pivot_non_constant_unaliased_bucket_raises_accurate_error_without_eval(
    duckdb_output_session,
):
    session = duckdb_output_session
    conn = session._conn
    conn.execute("CREATE OR REPLACE TABLE t_nc AS SELECT 3 AS x, 1 AS y")
    conn.execute("DROP SEQUENCE IF EXISTS sq_nc; CREATE SEQUENCE sq_nc START 1")

    for bad_in in ("my_opaque_fn(1)", "NEXTVAL('sq_nc')"):
        df = session.sql(
            f"SELECT * FROM t_nc PIVOT (COUNT(x) AS n, MAX(x) AS m FOR y IN ({bad_in}))",
            qualify=False,
        )
        with pytest.raises(UnsupportedOperationError) as exc_info:
            df.sql(dialect="duckdb", optimize=False)
        msg = str(exc_info.value).lower()
        assert "pivot in" in msg
        assert "alias the sibling" not in msg
    # Rendering must never advance sequence
    with pytest.raises(Exception):
        conn.execute("SELECT CURRVAL('sq_nc')")


def test_pivot_filtered_aggregate_preserves_rows_across_duckdb_versions(duckdb_output_session):
    session = duckdb_output_session
    conn = session._conn
    conn.execute(
        "CREATE OR REPLACE TABLE t_flt AS SELECT * FROM "
        "(VALUES (1, 8, 10, 'r', 9), (1, 2, 1, 'r', 9), (1, 3, 2, 'r', 9), "
        "(2, 8, 10, 'b', 9), (3, NULL::INT, 1, 'g', 9)) AS v(g, x, z, s, y)"
    )

    # Mixed COUNT + filtered MAX with predicate referencing a second column z (must not group by z)
    q_mix = (
        "SELECT * FROM t_flt "
        "PIVOT (COUNT(x) AS n, MAX(x) FILTER (WHERE z < 4) AS m, MAX(s) AS t "
        "FOR y IN (7 AS a, 9 AS b)) ORDER BY g"
    )
    df_mix = session.sql(q_mix, qualify=False)
    expected_mix = [
        (1, 0, None, None, 3, 3, "r"),
        (2, 0, None, None, 1, None, "b"),
        (3, 0, None, None, 0, None, "g"),
    ]
    got = df_mix.collect()
    assert [tuple(r) for r in got] == expected_mix
    assert list(got[0].__fields__) == ["g", "a_n", "a_m", "a_t", "b_n", "b_m", "b_t"]
    assert conn.execute(df_mix.sql(dialect="duckdb", optimize=False)).fetchall() == expected_mix

    # Filtered COUNT + filtered MAX (numeric only -> PivotFirst: missing=NULL, false/null=0)
    conn.execute("CREATE OR REPLACE TABLE t_flt_num AS SELECT g, x, z, y FROM t_flt")
    q_num = (
        "SELECT * FROM t_flt_num "
        "PIVOT (COUNT(x) FILTER (WHERE z < 4) AS n, MAX(x) FILTER (WHERE z < 4) AS m "
        "FOR y IN (7 AS a, 9 AS b)) ORDER BY g"
    )
    df_num = session.sql(q_num, qualify=False)
    expected_num = [
        (1, None, None, 2, 3),
        (2, None, None, 0, None),
        (3, None, None, 0, None),
    ]
    got_num = df_num.collect()
    assert [tuple(r) for r in got_num] == expected_num
    assert list(got_num[0].__fields__) == ["g", "a_n", "a_m", "b_n", "b_m"]
    assert conn.execute(df_num.sql(dialect="duckdb", optimize=False)).fetchall() == expected_num

    # Explicit target versions: DuckDB < 2.0.1 lowers FILTER; DuckDB >= 2.0.1 keeps native FILTER
    sql_200 = df_mix.sql(dialect="duckdb,version=2.0.0", optimize=False)
    assert "FILTER(" not in sql_200.upper(), sql_200
    assert "CASE WHEN" in sql_200.upper(), sql_200
    sql_201 = df_mix.sql(dialect="duckdb,version=2.0.1", optimize=False)
    assert "FILTER(" in sql_201.upper(), sql_201

    # Additional legacy DuckDB (< 2.0.1) FILTER aggregates: FIRST, STDDEV_POP, MEDIAN
    conn.execute(
        "CREATE OR REPLACE TABLE t_flt_aggs AS SELECT * FROM "
        "(VALUES (8.0::DOUBLE, 10, 9), (2.0::DOUBLE, 1, 9), (4.0::DOUBLE, 2, 9)) AS v(x, z, y)"
    )
    df_first = session.sql(
        "SELECT * FROM t_flt_aggs PIVOT (FIRST(x) FILTER (WHERE z < 5) FOR y IN (9 AS b))",
        qualify=False,
    )
    assert [tuple(r) for r in df_first.collect()] == [(2.0,)]
    assert conn.execute(df_first.sql(dialect="duckdb", optimize=False)).fetchall() == [(2.0,)]

    # FIRST respects a NULL value on the first row that actually passes the filter
    conn.execute(
        "CREATE OR REPLACE TABLE t_flt_first_null AS SELECT * FROM "
        "(VALUES (8.0::DOUBLE, 10, 9), (NULL::DOUBLE, 1, 9), (4.0::DOUBLE, 2, 9)) AS v(x, z, y)"
    )
    df_fn = session.sql(
        "SELECT * FROM t_flt_first_null PIVOT (FIRST(x) FILTER (WHERE z < 5) FOR y IN (9 AS b))",
        qualify=False,
    )
    assert [tuple(r) for r in df_fn.collect()] == [(None,)]

    df_std = session.sql(
        "SELECT * FROM t_flt_aggs PIVOT (STDDEV_POP(x) FILTER (WHERE z < 5) FOR y IN (9 AS b))",
        qualify=False,
    )
    assert [tuple(r) for r in df_std.collect()] == [(1.0,)]
    assert conn.execute(df_std.sql(dialect="duckdb", optimize=False)).fetchall() == [(1.0,)]

    df_med = session.sql(
        "SELECT * FROM t_flt_aggs PIVOT (MEDIAN(x) FILTER (WHERE z < 5) FOR y IN (9 AS b))",
        qualify=False,
    )
    assert [tuple(r) for r in df_med.collect()] == [(3.0,)]
    assert conn.execute(df_med.sql(dialect="duckdb", optimize=False)).fetchall() == [(3.0,)]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
@pytest.mark.parametrize(
    "rows_sql, bucket_sql, expected_row, spark_must_contain",
    [
        # A: exact signed % and DIV above 2^53
        ("(3, 1), (7, -1)", "9007199254740995 % 2", [(3,)], "9007199254740995 % 2"),
        ("(3, -1), (7, 1)", "(-9007199254740995) % 2", [(3,)], "9007199254740995"),
        (
            "(3, 4503599627370497), (7, 4503599627370498)",
            "9007199254740995 DIV 2",
            [(3,)],
            "DIV 2",
        ),
        (
            "(3, -4503599627370497), (7, -4503599627370498)",
            "(-9007199254740995) DIV 2",
            [(3,)],
            "DIV 2",
        ),
        ("(3, 2147483648), (7, NULL::BIGINT)", "2147483647L + 1", [(3,)], "2147483647"),
        # B: exact 38-digit DECIMAL, negative fractional decimal, and Spark decimal division scale
        (
            "(3, 12345678901234567890123456789::DECIMAL(38, 0)), (7, NULL::DECIMAL(38, 0))",
            "TRY_CAST('12345678901234567890123456789' AS DECIMAL(38, 0))",
            [(3,)],
            "TRY_CAST('12345678901234567890123456789' AS DECIMAL(38, 0))",
        ),
        (
            "(3, 12345678901234567890123456789::DECIMAL(38, 0)), (7, NULL::DECIMAL(38, 0))",
            "TRY_CAST('123456789012345678901234567890123456789' AS DECIMAL(38, 0))",
            [(7,)],
            "TRY_CAST('123456789012345678901234567890123456789' AS DECIMAL(38, 0))",
        ),
        (
            "(3, 12345678901234567890.123456789012345678::DECIMAL(38, 18)), (7, NULL::DECIMAL(38, 18))",
            "TRY_CAST('12345678901234567890.123456789012345678' AS DECIMAL(38, 18))",
            [(3,)],
            "DECIMAL(38, 18)",
        ),
        (
            "(3, (-9007199254740993.123456789012345678)::DECIMAL(38, 18)), "
            "(7, (-9007199254740993.123456789012)::DECIMAL(38, 18))",
            "-9007199254740993.123456789012345678",
            [(3,)],
            "-9007199254740993.123456789012345678",
        ),
        (
            "(3, 0.333333::DECIMAL(8, 6)), (7, 0.333334::DECIMAL(8, 6))",
            "1.0 / 3.0",
            [(3,)],
            "1.0 / 3.0",
        ),
        # C: IEEE-754 FLOAT32 rounding at each FLOAT cast vs DOUBLE
        (
            "(3, 16777216), (7, 16777217)",
            "CAST(CAST(16777217 AS FLOAT) AS INT)",
            [(3,)],
            "AS FLOAT)",
        ),
        (
            "(3, 16777216), (7, 16777217)",
            "CAST(CAST(16777217 AS DOUBLE) AS INT)",
            [(7,)],
            "AS DOUBLE)",
        ),
        (
            "(3, 9), (7, 8)",
            "CAST(CAST(8.9999999 AS FLOAT) AS INT)",
            [(3,)],
            "AS FLOAT)",
        ),
        # D: Spark DATE parsing both directions (timestamp string vs compact 20200101)
        (
            "(3, DATE '2020-01-01'), (7, NULL::DATE)",
            "TRY_CAST('2020-01-01 12:34:56' AS DATE)",
            [(3,)],
            "2020-01-01 12:34:56",
        ),
        (
            "(3, DATE '2020-01-01'), (7, NULL::DATE)",
            "TRY_CAST('20200101' AS DATE)",
            [(7,)],
            "20200101",
        ),
        (
            "(3, DATE '2020-01-01'), (7, NULL::DATE)",
            "TRY_CAST('2020-02-30' AS DATE)",
            [(7,)],
            "2020-02-30",
        ),
    ],
)
def test_pivot_spark_constants_preserve_spark_exports_and_exact_duckdb_values(
    duckdb_output_session,
    qualify,
    registered,
    rows_sql,
    bucket_sql,
    expected_row,
    spark_must_contain,
):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")

    session = duckdb_output_session
    conn = session._conn
    conn.execute(f"CREATE OR REPLACE TABLE t_r8 AS SELECT * FROM (VALUES {rows_sql}) AS v(x, y)")
    if registered:
        session.catalog.add_table("t_r8", session.catalog.get_columns("t_r8"))

    query = f"SELECT * FROM t_r8 PIVOT (MAX(x) FOR y IN ({bucket_sql} AS b))"
    df = session.sql(query, qualify=qualify)

    # Spark export MUST keep the original Spark expression untouched (no input-tree folding)
    spark_raw = df.sql(dialect="spark", optimize=False)
    assert spark_must_contain in spark_raw, spark_raw
    if SQLGLOT_VERSION < Version("30.24") or (registered and not qualify):
        spark_opt = df.sql(dialect="spark", optimize=True)
        assert spark_must_contain in spark_opt, spark_opt

    # DuckDB execution matches Spark exactly
    assert [tuple(r) for r in df.collect()] == expected_row
    sqls = [df.sql(dialect="duckdb", optimize=False)]
    if SQLGLOT_VERSION < Version("30.24") or (registered and not qualify):
        sqls.extend([df.sql(), df.sql(dialect="duckdb", optimize=True)])
    for sql in sqls:
        assert conn.execute(sql).fetchall() == expected_row


def test_pivot_overflow_divzero_and_nan_never_fold_to_wrong_values(duckdb_output_session):
    session = duckdb_output_session
    conn = session._conn

    # INT32 overflow, INT64 overflow, TINYINT overflow, and DIV by zero must NOT fold to a value
    conn.execute(
        "CREATE OR REPLACE TABLE t_ovf AS SELECT * FROM "
        "(VALUES (3, 2147483648::BIGINT), (7, NULL::BIGINT)) AS v(x, y)"
    )
    for bad_bucket, spark_token, duck_token, must_raise in (
        ("2147483647 + 1", "2147483647 + 1", "2147483647 + 1", True),
        ("-2147483648 - 1", "2147483648 - 1", "2147483648 - 1", False),
        ("CAST(-2147483648 AS INT) - 1", "2147483648", "- 1", True),
        ("9223372036854775807 + 1", "9223372036854775807 + 1", "9223372036854775807 + 1", True),
        ("CAST(127 AS TINYINT) + CAST(1 AS TINYINT)", "127", "TINYINT", True),
        ("1 DIV 0", "DIV 0", "1 // 0", True),
        ("ABS(-2147483648)", "ABS(-2147483648)", "ABS(-2147483648)", False),
        ("ABS(CAST(-2147483648 AS INT))", "ABS(", "ABS(", True),
    ):
        df = session.sql(
            f"SELECT * FROM t_ovf PIVOT (MAX(x) FOR y IN ({bad_bucket} AS b))",
            qualify=False,
        )
        spark_raw = df.sql(dialect="spark", optimize=False)
        assert spark_token in spark_raw, spark_raw
        duck_raw = df.sql(dialect="duckdb", optimize=False)
        assert duck_token in duck_raw, duck_raw
        if must_raise:
            with pytest.raises(Exception):
                df.collect()

    # TRY_CAST('NaN' AS DOUBLE) must NEVER fold to NULL and select the NULL row 7
    conn.execute(
        "CREATE OR REPLACE TABLE t_nan AS SELECT * FROM "
        "(VALUES (3, 'NaN'::DOUBLE), (7, NULL::DOUBLE)) AS v(x, y)"
    )
    df_nan = session.sql(
        "SELECT * FROM t_nan PIVOT (MAX(x) FOR y IN (TRY_CAST('NaN' AS DOUBLE) AS b))",
        qualify=False,
    )
    spark_nan = df_nan.sql(dialect="spark", optimize=False)
    assert "TRY_CAST('NaN' AS DOUBLE)" in spark_nan, spark_nan
    duck_nan = df_nan.sql(dialect="duckdb", optimize=False)
    assert "CAST(NULL" not in duck_nan.upper(), duck_nan
    import duckdb

    if tuple(map(int, duckdb.__version__.split(".")[:2])) >= (2, 0):
        assert [tuple(r) for r in df_nan.collect()] == [(3,)]

    # 1.0 / 3.0 on DuckDB DECIMAL(17, 16) must match 0.333333 (row 3) with INTEGER schema
    conn.execute(
        "CREATE OR REPLACE TABLE t_div16 AS SELECT * FROM "
        "(VALUES (3, CAST(0.333333 AS DECIMAL(17, 16))), "
        "(7, CAST(0.3333333333333333 AS DECIMAL(17, 16))), "
        "(11, CAST(NULL AS DECIMAL(17, 16)))) AS v(x, y)"
    )
    df_d16 = session.sql(
        "SELECT * FROM t_div16 PIVOT (MAX(x) FOR y IN (1.0 / 3.0 AS b))",
        qualify=False,
    )
    assert "1.0 / 3.0" in df_d16.sql(dialect="spark", optimize=False)
    assert [tuple(r) for r in df_d16.collect()] == [(3,)]
    duck_d16 = df_d16.sql(dialect="duckdb", optimize=False)
    assert conn.execute(duck_d16).fetchall() == [(3,)]
    assert [(d[0], d[1]) for d in conn.execute(f"DESCRIBE {duck_d16}").fetchall()] == [
        ("b", "INTEGER")
    ]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
@pytest.mark.parametrize(
    "rows_sql, bucket_sql, expected_cols, expected_rows, explicit_col, expected_val",
    [
        ("(3, 9), (7, 1)", "ABS(-9)", ["9_n", "9_m"], [(1, 3)], "`9_m`", 3),
        ("(3, 9), (7, 1)", "ABS(1 - 10)", ["9_n", "9_m"], [(1, 3)], "`9_m`", 3),
        (
            "(3, 9::BIGINT), (7, 1::BIGINT)",
            "ABS(CAST(-9 AS BIGINT))",
            ["9_n", "9_m"],
            [(1, 3)],
            "`9_m`",
            3,
        ),
        (
            "(3, 9.5::DECIMAL(3, 1)), (7, 1.5::DECIMAL(3, 1))",
            "ABS(-9.5)",
            ["9.5_n", "9.5_m"],
            [(1, 3)],
            "`9.5_m`",
            3,
        ),
    ],
)
def test_pivot_unaliased_deterministic_abs_bucket_mixed_and_spark_export(
    duckdb_output_session,
    qualify,
    registered,
    rows_sql,
    bucket_sql,
    expected_cols,
    expected_rows,
    explicit_col,
    expected_val,
):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")

    session = duckdb_output_session
    conn = session._conn
    conn.execute(f"CREATE OR REPLACE TABLE t_abs AS SELECT * FROM (VALUES {rows_sql}) AS v(x, y)")
    if registered:
        session.catalog.add_table("t_abs", session.catalog.get_columns("t_abs"))

    q_star = f"SELECT * FROM t_abs PIVOT (COUNT(x) AS n, MAX(x) AS m FOR y IN ({bucket_sql}))"
    df = session.sql(q_star, qualify=qualify)
    assert "ABS(" in df.sql(dialect="spark", optimize=False).upper()
    got = df.collect()
    assert [tuple(r) for r in got] == expected_rows
    assert list(got[0].__fields__) == expected_cols

    sqls = [df.sql(dialect="duckdb", optimize=False)]
    if SQLGLOT_VERSION < Version("30.24") or (registered and not qualify):
        sqls.extend([df.sql(), df.sql(dialect="duckdb", optimize=True)])
    for sql in sqls:
        res = conn.execute(sql)
        assert res.fetchall() == expected_rows
        assert [c[0] for c in res.description] == expected_cols

    q_proj = (
        f"SELECT {explicit_col} AS picked FROM t_abs "
        f"PIVOT (COUNT(x) AS n, MAX(x) AS m FOR y IN ({bucket_sql}))"
    )
    df_p = session.sql(q_proj, qualify=qualify)
    assert "ABS(" in df_p.sql(dialect="spark", optimize=False).upper()
    assert [tuple(r) for r in df_p.collect()] == [(expected_val,)]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
@pytest.mark.parametrize(
    "rows_sql, bucket_sql, expected_row, spark_token",
    [
        (
            "(3, 0.333333), (7, 0.3333333333333333)",
            "1.0 / 3.0",
            [(3,)],
            "1.0 / 3.0",
        ),
        (
            "(3, CAST(0.333333 AS DECIMAL(17, 16))), "
            "(7, CAST(0.3333333333333333 AS DECIMAL(17, 16))), "
            "(11, CAST(NULL AS DECIMAL(17, 16)))",
            "1.0 / 3.0",
            [(3,)],
            "1.0 / 3.0",
        ),
        (
            "(3, 0.5), (7, 0.4)",
            "1.0 / 2.0",
            [(3,)],
            "1.0 / 2.0",
        ),
        (
            "(3, CAST(0.5 AS DOUBLE)), (7, CAST(0.4 AS DOUBLE))",
            "1.0 / 2.0",
            [(3,)],
            "1.0 / 2.0",
        ),
        (
            "(3, CAST(0.5 AS DECIMAL(10, 8))), (7, CAST(0.4 AS DECIMAL(10, 8)))",
            "1.0 / 2.0",
            [(3,)],
            "1.0 / 2.0",
        ),
        (
            "(3, CAST(-0.5 AS DECIMAL(2, 1))), (7, CAST(0.5 AS DECIMAL(2, 1)))",
            "-1.0 / 2.0",
            [(3,)],
            "1.0 / 2.0",
        ),
        (
            "(3, CAST(-0.25 AS DECIMAL(3, 2))), (7, CAST(0.25 AS DECIMAL(3, 2)))",
            "-1.0 / 4.0",
            [(3,)],
            "1.0 / 4.0",
        ),
        (
            "(3, CAST(0.25 AS DOUBLE)), (7, CAST(-0.25 AS DOUBLE))",
            "1.0 / 4.0",
            [(3,)],
            "1.0 / 4.0",
        ),
        (
            "(3, 1), (7, 2)",
            "2.0 / 2.0",
            [(3,)],
            "2.0 / 2.0",
        ),
        (
            "(3, '0.5'), (7, '0.500000'), (11, 'other')",
            "1.0 / 2.0",
            [(7,)],
            "1.0 / 2.0",
        ),
    ],
)
def test_pivot_decimal_key_comparison_preserves_matches_and_schema(
    duckdb_output_session,
    qualify,
    registered,
    rows_sql,
    bucket_sql,
    expected_row,
    spark_token,
):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")

    session = duckdb_output_session
    conn = session._conn
    conn.execute(f"CREATE OR REPLACE TABLE t_dec AS SELECT * FROM (VALUES {rows_sql}) AS v(x, y)")
    if registered:
        session.catalog.add_table("t_dec", session.catalog.get_columns("t_dec"))

    query = f"SELECT * FROM t_dec PIVOT (MAX(x) FOR y IN ({bucket_sql} AS b))"
    df = session.sql(query, qualify=qualify)
    assert spark_token in df.sql(dialect="spark", optimize=False)
    assert [tuple(r) for r in df.collect()] == expected_row

    sqls = [df.sql(dialect="duckdb", optimize=False)]
    if SQLGLOT_VERSION < Version("30.24") or (registered and not qualify):
        sqls.extend([df.sql(), df.sql(dialect="duckdb", optimize=True)])
    for sql in sqls:
        assert conn.execute(sql).fetchall() == expected_row
        assert [(d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql}").fetchall()] == [
            ("b", "INTEGER")
        ]


def test_pivot_decimal_key_mixed_grouped_late_bound_text_and_volatile(duckdb_output_session):
    session = duckdb_output_session
    conn = session._conn

    # 1. Mixed COUNT/MAX, NULL control, explicit projection, and unaliased bucket label
    conn.execute(
        "CREATE OR REPLACE TABLE t_decm AS SELECT * FROM "
        "(VALUES (3, 0.5), (7, 0.4), (11, CAST(NULL AS DECIMAL(2, 1)))) AS v(x, y)"
    )
    df_mix = session.sql(
        "SELECT * FROM t_decm PIVOT (COUNT(x) AS n, MAX(x) AS m FOR y IN (1.0 / 2.0 AS b, NULL AS z))",
        qualify=False,
    )
    assert [tuple(r) for r in df_mix.collect()] == [(1, 3, 1, 11)]
    sql_mix = df_mix.sql(dialect="duckdb", optimize=False)
    assert [(d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql_mix}").fetchall()] == [
        ("b_n", "BIGINT"),
        ("b_m", "INTEGER"),
        ("z_n", "BIGINT"),
        ("z_m", "INTEGER"),
    ]

    df_proj = session.sql(
        "SELECT b AS picked FROM t_decm PIVOT (MAX(x) FOR y IN (1.0 / 2.0 AS b))",
        qualify=False,
    )
    assert [tuple(r) for r in df_proj.collect()] == [(3,)]

    df_unaliased = session.sql(
        "SELECT * FROM t_decm PIVOT (MAX(x) FOR y IN (1.0 / 2.0))",
        qualify=False,
    )
    got_un = df_unaliased.collect()
    assert [tuple(r) for r in got_un] == [(3,)]
    assert list(got_un[0].__fields__) == ["0.500000"]

    # 2. Grouped keys including adversarial column name colliding with internal key alias
    conn.execute(
        "CREATE OR REPLACE TABLE t_decg AS SELECT * FROM "
        "(VALUES (1, 100, 3, 0.5), (1, 100, 7, 0.4), (2, 200, 9, 0.5)) "
        'AS v(g, "__sqlframe_pk", x, y)'
    )
    df_grp = session.sql(
        "SELECT * FROM t_decg PIVOT (MAX(x) FOR y IN (1.0 / 2.0 AS b)) ORDER BY g",
        qualify=False,
    )
    got_grp = df_grp.collect()
    assert [tuple(r) for r in got_grp] == [(1, 100, 3), (2, 200, 9)]
    assert list(got_grp[0].__fields__) == ["g", "__sqlframe_pk", "b"]

    # 3. Late-bound table rendered BEFORE creation (zero evaluation during render)
    df_late = session.sql(
        "SELECT * FROM t_dec_late PIVOT (MAX(x) FOR y IN (1.0 / 2.0 AS b))",
        qualify=False,
    )
    sql_late = df_late.sql(dialect="duckdb", optimize=False)
    conn.execute("CREATE TABLE t_dec_late AS SELECT * FROM (VALUES (3, 0.5), (7, 0.4)) AS v(x, y)")
    assert conn.execute(sql_late).fetchall() == [(3,)]
    conn.execute("DROP TABLE t_dec_late")
    conn.execute(
        "CREATE TABLE t_dec_late AS SELECT * FROM "
        "(VALUES (3, CAST(0.5 AS DOUBLE)), (7, CAST(0.4 AS DOUBLE))) AS v(x, y)"
    )
    assert conn.execute(sql_late).fetchall() == [(3,)]

    # 4. Distinct text keys '09' vs '9' vs 'other' stay distinct next to decimal bucket
    conn.execute(
        "CREATE OR REPLACE TABLE t_dectxt AS SELECT * FROM "
        "(VALUES (3, '9'), (7, '09'), (11, 'other'), (13, '0.500000'), (17, '0.5')) AS v(x, y)"
    )
    df_txt = session.sql(
        "SELECT * FROM t_dectxt PIVOT (MAX(x) FOR y IN (9 AS n, 1.0 / 2.0 AS h))",
        qualify=False,
    )
    assert [tuple(r) for r in df_txt.collect()] == [(3, 13)]

    # 5. Volatile pivot key subquery & volatile aggregate: zero render calls, no duplicate calls
    conn.execute("CREATE OR REPLACE SEQUENCE sq_dec_k START 1")
    conn.execute(
        "CREATE OR REPLACE TABLE t_decv AS SELECT * FROM (VALUES (10, 0.5), (20, 1.0)) AS v(x, y)"
    )
    df_vol = session.sql(
        "SELECT * FROM (SELECT x, NEXTVAL('sq_dec_k') / 2.0 AS y FROM t_decv) "
        "PIVOT (MAX(x) FOR y IN (1.0 / 2.0 AS h1, 2.0 / 2.0 AS h2))",
        qualify=False,
    )
    sql_vol = df_vol.sql(dialect="duckdb", optimize=False)
    # Fresh sequence must NOT have advanced during SQL rendering
    assert conn.execute("SELECT NEXTVAL('sq_dec_k')").fetchall() == [(1,)]
    conn.execute("CREATE OR REPLACE SEQUENCE sq_dec_k START 1")
    assert conn.execute(sql_vol).fetchall() == [(10, 20)]
    assert conn.execute("SELECT NEXTVAL('sq_dec_k')").fetchall() == [(3,)]

    conn.execute("CREATE OR REPLACE SEQUENCE sq_dec_a START 1")
    df_vola = session.sql(
        "SELECT * FROM t_decv "
        "PIVOT (MAX(x + NEXTVAL('sq_dec_a')) FOR y IN (1.0 / 2.0 AS h1, 2.0 / 2.0 AS h2))",
        qualify=False,
    )
    sql_vola = df_vola.sql(dialect="duckdb", optimize=False)
    assert conn.execute("SELECT NEXTVAL('sq_dec_a')").fetchall() == [(1,)]
    conn.execute("CREATE OR REPLACE SEQUENCE sq_dec_a START 1")
    got_vola = conn.execute(sql_vola).fetchall()
    after_vola = conn.execute("SELECT NEXTVAL('sq_dec_a')").fetchall()
    conn.execute("CREATE OR REPLACE SEQUENCE sq_dec_a START 1")
    nat_vola = conn.execute(
        "SELECT * FROM t_decv PIVOT (MAX(x + NEXTVAL('sq_dec_a')) FOR y IN (0.5 AS h1, 1.0 AS h2))"
    ).fetchall()
    nat_after = conn.execute("SELECT NEXTVAL('sq_dec_a')").fetchall()
    assert got_vola == nat_vola
    assert after_vola == nat_after


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
@pytest.mark.parametrize(
    "rows_sql, bucket_sql, expected_row",
    [
        ("(3, NULL), (7, 1)", "TRY_CAST('_1' AS DECIMAL(38, 0))", [(3,)]),
        ("(3, NULL), (7, 1000)", "TRY_CAST('1_000' AS DECIMAL(38, 0))", [(3,)]),
        ("(3, NULL), (7, 10.5)", "TRY_CAST('1_0.5' AS DECIMAL(10, 2))", [(3,)]),
        ("(3, NULL), (7, 1000.0::DOUBLE)", "TRY_CAST('1_000' AS DOUBLE)", [(3,)]),
        (
            "(3, NULL), (7, 1)",
            "TRY_CAST('123456789012345678901234567890123456789' AS DECIMAL(38, 0))",
            [(3,)],
        ),
        ("(3, NULL), (7, 1)", "TRY_CAST(' +1 ' AS DECIMAL(38, 0))", [(7,)]),
        ("(3, NULL), (7, 0.50::DECIMAL(10, 2))", "TRY_CAST('.5' AS DECIMAL(10, 2))", [(7,)]),
        ("(3, NULL), (7, 100.00::DECIMAL(10, 2))", "TRY_CAST('1e2' AS DECIMAL(10, 2))", [(7,)]),
        (
            "(3, DATE '0000-01-01'), (7, NULL::DATE)",
            "TRY_CAST('0000-01-01' AS DATE)",
            [(3,)],
        ),
        (
            "(3, DATE '0000-02-29'), (7, NULL::DATE)",
            "TRY_CAST('0000-02-29' AS DATE)",
            [(3,)],
        ),
        (
            "(3, DATE '0000-01-01'), (7, NULL::DATE)",
            "TRY_CAST('0000-01-01 12:34:56' AS DATE)",
            [(3,)],
        ),
        (
            "(3, DATE '0000-01-01'), (7, NULL::DATE)",
            "TRY_CAST('0000-02-30' AS DATE)",
            [(7,)],
        ),
        (
            "(3, DATE '2020-01-01'), (7, NULL::DATE)",
            "TRY_CAST('20200101' AS DATE)",
            [(7,)],
        ),
    ],
)
def test_pivot_spark_numeric_grammar_and_proleptic_year_zero_dates(
    duckdb_output_session,
    qualify,
    registered,
    rows_sql,
    bucket_sql,
    expected_row,
):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")

    session = duckdb_output_session
    conn = session._conn
    conn.execute(f"CREATE OR REPLACE TABLE t_r9g AS SELECT * FROM (VALUES {rows_sql}) AS v(x, y)")
    if registered:
        session.catalog.add_table("t_r9g", session.catalog.get_columns("t_r9g"))

    df = session.sql(
        f"SELECT * FROM t_r9g PIVOT (MAX(x) FOR y IN ({bucket_sql} AS b))",
        qualify=qualify,
    )
    assert "TRY_CAST(" in df.sql(dialect="spark", optimize=False).upper()
    assert [tuple(r) for r in df.collect()] == expected_row
    sqls = [df.sql(dialect="duckdb", optimize=False)]
    if SQLGLOT_VERSION < Version("30.24") or (registered and not qualify):
        sqls.extend([df.sql(), df.sql(dialect="duckdb", optimize=True)])
    for sql in sqls:
        assert conn.execute(sql).fetchall() == expected_row


@pytest.mark.parametrize(
    "rows_sql, strict_bucket, safe_bucket",
    [
        (
            "(3, NULL), (7, 1)",
            "CAST('abc' AS DECIMAL(38, 0))",
            "TRY_CAST('abc' AS DECIMAL(38, 0))",
        ),
        (
            "(3, NULL), (7, 1)",
            "CAST('_1' AS DECIMAL(38, 0))",
            "TRY_CAST('_1' AS DECIMAL(38, 0))",
        ),
        (
            "(3, NULL), (7, 1000)",
            "CAST('1_000' AS DECIMAL(38, 0))",
            "TRY_CAST('1_000' AS DECIMAL(38, 0))",
        ),
        (
            "(3, NULL), (7, 1000)",
            "CAST('1_000' AS INT)",
            "TRY_CAST('1_000' AS INT)",
        ),
        (
            "(3, NULL), (7, 1000.0::DOUBLE)",
            "CAST('1_000' AS DOUBLE)",
            "TRY_CAST('1_000' AS DOUBLE)",
        ),
        (
            "(3, NULL::DATE), (7, DATE '2020-01-01')",
            "CAST('bad' AS DATE)",
            "TRY_CAST('bad' AS DATE)",
        ),
        (
            "(3, NULL::DATE), (7, DATE '2020-01-01')",
            "CAST('20200101' AS DATE)",
            "TRY_CAST('20200101' AS DATE)",
        ),
        (
            "(3, NULL::TINYINT), (7, 1::TINYINT)",
            "CAST(200 AS TINYINT)",
            "TRY_CAST(200 AS TINYINT)",
        ),
    ],
)
def test_pivot_strict_cast_raises_while_try_cast_selects_null(
    duckdb_output_session,
    rows_sql,
    strict_bucket,
    safe_bucket,
):
    import duckdb

    session = duckdb_output_session
    conn = session._conn
    conn.execute(f"CREATE OR REPLACE TABLE t_st AS SELECT * FROM (VALUES {rows_sql}) AS v(x, y)")

    df_strict = session.sql(
        f"SELECT * FROM t_st PIVOT (MAX(x) FOR y IN ({strict_bucket} AS b))",
        qualify=False,
    )
    spark_strict = df_strict.sql(dialect="spark", optimize=False)
    assert "CAST(" in spark_strict.upper() and "TRY_CAST(" not in spark_strict.upper()
    duck_strict = df_strict.sql(dialect="duckdb", optimize=False)
    assert "TRY_CAST(" not in duck_strict.upper() and "CAST(NULL" not in duck_strict.upper()
    with pytest.raises(
        (duckdb.ConversionException, duckdb.OutOfRangeException, duckdb.ParserException)
    ):
        df_strict.collect()
    with pytest.raises(
        (duckdb.ConversionException, duckdb.OutOfRangeException, duckdb.ParserException)
    ):
        conn.execute(duck_strict).fetchall()

    df_safe = session.sql(
        f"SELECT * FROM t_st PIVOT (MAX(x) FOR y IN ({safe_bucket} AS b))",
        qualify=False,
    )
    assert "TRY_CAST(" in df_safe.sql(dialect="spark", optimize=False).upper()
    assert [tuple(r) for r in df_safe.collect()] == [(3,)]
    assert conn.execute(df_safe.sql(dialect="duckdb", optimize=False)).fetchall() == [(3,)]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
def test_pivot_first_filter_ignore_nulls_and_respect_nulls_spark_syntax(
    duckdb_output_session, qualify, registered
):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")

    session = duckdb_output_session
    conn = session._conn
    conn.execute(
        "CREATE OR REPLACE TABLE t_f5 AS SELECT * FROM "
        "(VALUES (8, 10, 9), (CAST(NULL AS INT), 1, 9), (3, 1, 9), (5, 3, 9)) AS v(x, z, y)"
    )
    if registered:
        session.catalog.add_table("t_f5", session.catalog.get_columns("t_f5"))

    q_ignore = (
        "SELECT * FROM t_f5 PIVOT ("
        "FIRST(x) FILTER (WHERE z < 5) IGNORE NULLS FOR y IN (9 AS b, 7 AS a))"
    )
    df_ign = session.sql(q_ignore, qualify=qualify)
    assert "IGNORE NULLS" in df_ign.sql(dialect="spark", optimize=False).upper()
    assert [tuple(r) for r in df_ign.collect()] == [(3, None)]
    sqls_ign = [df_ign.sql(dialect="duckdb", optimize=False)]
    if SQLGLOT_VERSION < Version("30.24") or (registered and not qualify):
        sqls_ign.extend([df_ign.sql(), df_ign.sql(dialect="duckdb", optimize=True)])
    for sql in sqls_ign:
        assert conn.execute(sql).fetchall() == [(3, None)]
        assert [(d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql}").fetchall()] == [
            ("b", "INTEGER"),
            ("a", "INTEGER"),
        ]

    # Ordinary FIRST (RESPECT NULLS) retains the leading matching NULL
    q_respect = "SELECT * FROM t_f5 PIVOT (FIRST(x) FILTER (WHERE z < 5) FOR y IN (9 AS b, 7 AS a))"
    df_res = session.sql(q_respect, qualify=qualify)
    assert [tuple(r) for r in df_res.collect()] == [(None, None)]
    sql_res = df_res.sql(dialect="duckdb", optimize=False)
    assert [(d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql_res}").fetchall()] == [
        ("b", "INTEGER"),
        ("a", "INTEGER"),
    ]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
def test_pivot_first_filter_narrow_and_wide_strategies_preserve_values_and_scalar_schema(
    duckdb_output_session, qualify, registered
):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")

    session = duckdb_output_session
    conn = session._conn
    conn.execute(
        "CREATE OR REPLACE TABLE t_f6 AS SELECT * FROM (VALUES (8, 9), (2, 9), (3, 9)) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_f6n AS SELECT * FROM "
        "(VALUES (8, 10, 9), (CAST(NULL AS INT), 1, 9), (3, 2, 9)) AS v(x, z, y)"
    )
    if registered:
        session.catalog.add_table("t_f6", session.catalog.get_columns("t_f6"))
        session.catalog.add_table("t_f6n", session.catalog.get_columns("t_f6n"))

    # 1. Lowered threshold=1 with 2 buckets (forces wide strategy)
    try:
        conn.execute("SET pivot_filter_threshold=1")
        df_t1 = session.sql(
            "SELECT * FROM t_f6 PIVOT (FIRST(x) FILTER (WHERE x < 4) FOR y IN (9 AS k9, 10 AS k10))",
            qualify=qualify,
        )
        assert [tuple(r) for r in df_t1.collect()] == [(2, None)]
        sqls_t1 = [df_t1.sql(dialect="duckdb", optimize=False)]
        if SQLGLOT_VERSION < Version("30.24") or (registered and not qualify):
            sqls_t1.extend([df_t1.sql(), df_t1.sql(dialect="duckdb", optimize=True)])
        for sql in sqls_t1:
            assert conn.execute(sql).fetchall() == [(2, None)]
            assert [(d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql}").fetchall()] == [
                ("k9", "INTEGER"),
                ("k10", "INTEGER"),
            ]

        df_t1_null = session.sql(
            "SELECT * FROM t_f6n PIVOT (FIRST(x) FILTER (WHERE z < 5) FOR y IN (9 AS k9, 10 AS k10))",
            qualify=qualify,
        )
        assert [tuple(r) for r in df_t1_null.collect()] == [(None, None)]
        sql_t1_null = df_t1_null.sql(dialect="duckdb", optimize=False)
        assert [(d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql_t1_null}").fetchall()] == [
            ("k9", "INTEGER"),
            ("k10", "INTEGER"),
        ]

        df_t1_all_false = session.sql(
            "SELECT * FROM t_f6 PIVOT (FIRST(x) FILTER (WHERE x < 0) FOR y IN (9 AS k9, 10 AS k10))",
            qualify=qualify,
        )
        assert [tuple(r) for r in df_t1_all_false.collect()] == [(None, None)]
        sql_t1_af = df_t1_all_false.sql(dialect="duckdb", optimize=False)
        assert [(d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql_t1_af}").fetchall()] == [
            ("k9", "INTEGER"),
            ("k10", "INTEGER"),
        ]
    finally:
        conn.execute("SET pivot_filter_threshold=20")

    # 2. Default threshold=20 at widths 20 and 21 (non-null AND leading-NULL)
    for width in (20, 21):
        in_list = ", ".join(f"{i} AS k{i}" for i in range(9, 9 + width))
        expected_vals = (2,) + (None,) * (width - 1)
        expected_nulls = (None,) * width
        expected_schema = [(f"k{i}", "INTEGER") for i in range(9, 9 + width)]

        df_w = session.sql(
            f"SELECT * FROM t_f6 PIVOT (FIRST(x) FILTER (WHERE x < 4) FOR y IN ({in_list}))",
            qualify=qualify,
        )
        assert [tuple(r) for r in df_w.collect()] == [expected_vals]
        sql_w = df_w.sql(dialect="duckdb", optimize=False)
        assert conn.execute(sql_w).fetchall() == [expected_vals]
        assert [
            (d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql_w}").fetchall()
        ] == expected_schema

        df_wn = session.sql(
            f"SELECT * FROM t_f6n PIVOT (FIRST(x) FILTER (WHERE z < 5) FOR y IN ({in_list}))",
            qualify=qualify,
        )
        assert [tuple(r) for r in df_wn.collect()] == [expected_nulls]
        sql_wn = df_wn.sql(dialect="duckdb", optimize=False)
        assert conn.execute(sql_wn).fetchall() == [expected_nulls]
        assert [
            (d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql_wn}").fetchall()
        ] == expected_schema


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
def test_pivot_count_distinct_filter_missing_bucket_and_all_filtered_controls(
    duckdb_output_session, qualify, registered
):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")

    session = duckdb_output_session
    conn = session._conn
    conn.execute(
        "CREATE OR REPLACE TABLE t_cdf AS SELECT * FROM (VALUES (8, 9), (2, 9), (2, 9)) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_cdf_none AS SELECT * FROM "
        "(VALUES (8, 9), (CAST(NULL AS INT), 9)) AS v(x, y)"
    )
    if registered:
        session.catalog.add_table("t_cdf", session.catalog.get_columns("t_cdf"))
        session.catalog.add_table("t_cdf_none", session.catalog.get_columns("t_cdf_none"))

    # PivotFirst case: missing bucket a is NULL, present bucket b is 1 (all-filtered present is 0)
    for tbl, expected in (("t_cdf", [(None, 1)]), ("t_cdf_none", [(None, 0)])):
        df = session.sql(
            f"SELECT * FROM {tbl} PIVOT (COUNT(DISTINCT x) FILTER (WHERE x < 5) FOR y IN (7 AS a, 9 AS b))",
            qualify=qualify,
        )
        assert "COUNT(DISTINCT" in df.sql(dialect="spark", optimize=False).upper()
        assert [tuple(r) for r in df.collect()] == expected
        sqls = [df.sql(dialect="duckdb", optimize=False)]
        if SQLGLOT_VERSION < Version("30.24") or (registered and not qualify):
            sqls.extend([df.sql(), df.sql(dialect="duckdb", optimize=True)])
        for sql in sqls:
            assert conn.execute(sql).fetchall() == expected
            assert [(d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql}").fetchall()] == [
                ("a", "BIGINT"),
                ("b", "BIGINT"),
            ]

    # Mixed with text MAX (conditional-agg fallback): missing bucket a_n is 0, present b_n is 1
    conn.execute(
        "CREATE OR REPLACE TABLE t_cdf_txt AS SELECT * FROM "
        "(VALUES (8, 'r', 9), (2, 'r', 9), (2, 'r', 9)) AS v(x, s, y)"
    )
    if registered:
        session.catalog.add_table("t_cdf_txt", session.catalog.get_columns("t_cdf_txt"))
    df_txt = session.sql(
        "SELECT * FROM t_cdf_txt PIVOT ("
        "COUNT(DISTINCT x) FILTER (WHERE x < 5) AS n, MAX(s) AS m FOR y IN (7 AS a, 9 AS b))",
        qualify=qualify,
    )
    assert [tuple(r) for r in df_txt.collect()] == [(0, None, 1, "r")]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
def test_pivot_decimal_key_coerces_string_and_equivalent_aliases(
    duckdb_output_session, qualify, registered
):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")

    session = duckdb_output_session
    conn = session._conn
    conn.execute(
        "CREATE OR REPLACE TABLE t_dec_str AS SELECT * FROM "
        "(VALUES (3, CAST(0.50 AS DECIMAL(3, 2))), (7, CAST(0.20 AS DECIMAL(3, 2)))) AS v(x, y)"
    )
    if registered:
        session.catalog.add_table("t_dec_str", session.catalog.get_columns("t_dec_str"))

    # String literal '0.50' alongside decimal 0.20 (both orders)
    for in_clause, expected, cols in (
        ("'0.50' AS a, 0.20 AS b", [(3, 7)], [("a", "INTEGER"), ("b", "INTEGER")]),
        ("0.20 AS b, '0.50' AS a", [(7, 3)], [("b", "INTEGER"), ("a", "INTEGER")]),
        (
            "'0.5' AS a, '0.50' AS b, 0.20 AS c",
            [(3, 3, 7)],
            [("a", "INTEGER"), ("b", "INTEGER"), ("c", "INTEGER")],
        ),
        (
            "' 0.50 ' AS a, '5e-1' AS b, 0.20 AS c",
            [(3, 3, 7)],
            [("a", "INTEGER"), ("b", "INTEGER"), ("c", "INTEGER")],
        ),
    ):
        q = f"SELECT * FROM t_dec_str PIVOT (MAX(x) FOR y IN ({in_clause}))"
        df = session.sql(q, qualify=qualify)
        assert [tuple(r) for r in df.collect()] == expected
        sqls = [df.sql(dialect="duckdb", optimize=False)]
        if SQLGLOT_VERSION < Version("30.24") or (registered and not qualify):
            sqls.extend([df.sql(), df.sql(dialect="duckdb", optimize=True)])
        for sql in sqls:
            assert conn.execute(sql).fetchall() == expected
            assert [(d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql}").fetchall()] == cols

    # Explicit output reference and mixed COUNT/MAX
    df_ref = session.sql(
        "SELECT a AS id FROM t_dec_str PIVOT (MAX(x) FOR y IN ('0.50' AS a, 0.20 AS b))",
        qualify=qualify,
    )
    assert [tuple(r) for r in df_ref.collect()] == [(3,)]

    df_mix = session.sql(
        "SELECT * FROM t_dec_str PIVOT (COUNT(x) AS n, MAX(x) AS m FOR y IN ('0.50' AS a, 0.20 AS b))",
        qualify=qualify,
    )
    assert [tuple(r) for r in df_mix.collect()] == [(1, 3, 1, 7)]

    # Negative decimal keys with string and numeric buckets
    conn.execute(
        "CREATE OR REPLACE TABLE t_dec_neg AS SELECT * FROM "
        "(VALUES (3, CAST(-0.50 AS DECIMAL(3, 2))), (7, CAST(-0.20 AS DECIMAL(3, 2)))) AS v(x, y)"
    )
    if registered:
        session.catalog.add_table("t_dec_neg", session.catalog.get_columns("t_dec_neg"))
    df_neg = session.sql(
        "SELECT * FROM t_dec_neg PIVOT (MAX(x) FOR y IN ('-0.50' AS a, -0.20 AS b))",
        qualify=qualify,
    )
    assert [tuple(r) for r in df_neg.collect()] == [(3, 7)]

    # Numerically equivalent aliases (0.5 AS a, 0.50 AS b) return (3, 3) on decimal keys
    conn.execute(
        "CREATE OR REPLACE TABLE t_dec_eq AS SELECT * FROM (VALUES (3, 0.5), (7, 0.4)) AS v(x, y)"
    )
    if registered:
        session.catalog.add_table("t_dec_eq", session.catalog.get_columns("t_dec_eq"))
    for in_clause in ("0.5 AS a, 0.50 AS b", "0.50 AS a, 0.5 AS b", "'0.50' AS a, 0.5 AS b"):
        df_eq = session.sql(
            f"SELECT * FROM t_dec_eq PIVOT (MAX(x) FOR y IN ({in_clause}))",
            qualify=qualify,
        )
        assert [tuple(r) for r in df_eq.collect()] == [(3, 3)]

    # Grouped inputs with equivalent aliases and mixed COUNT/MAX
    conn.execute(
        "CREATE OR REPLACE TABLE t_dec_grp AS SELECT * FROM "
        "(VALUES (1, 3, CAST(0.50 AS DECIMAL(3, 2))), (1, 7, CAST(0.20 AS DECIMAL(3, 2))), "
        "(2, 9, CAST(0.50 AS DECIMAL(3, 2)))) AS v(g, x, y)"
    )
    if registered:
        session.catalog.add_table("t_dec_grp", session.catalog.get_columns("t_dec_grp"))
    df_grp = session.sql(
        "SELECT * FROM t_dec_grp PIVOT ("
        "COUNT(x) AS n, MAX(x) AS m FOR y IN ('0.50' AS a, 0.5 AS b, 0.20 AS c)) ORDER BY g",
        qualify=qualify,
    )
    assert [tuple(r) for r in df_grp.collect()] == [
        (1, 1, 3, 1, 3, 1, 7),
        (2, 1, 9, 1, 9, None, None),
    ]

    # Text keys MUST stay distinct: '0.5' vs '0.50' and '09' vs '9' vs 'other'
    conn.execute(
        "CREATE OR REPLACE TABLE t_txt_dist AS SELECT * FROM "
        "(VALUES (3, '0.5'), (7, '0.50'), (11, 'other')) AS v(x, y)"
    )
    if registered:
        session.catalog.add_table("t_txt_dist", session.catalog.get_columns("t_txt_dist"))
    for in_clause in ("'0.5' AS a, '0.50' AS b", "0.5 AS a, 0.50 AS b", "'0.5' AS a, 0.50 AS b"):
        df_td = session.sql(
            f"SELECT * FROM t_txt_dist PIVOT (MAX(x) FOR y IN ({in_clause}))",
            qualify=qualify,
        )
        assert [tuple(r) for r in df_td.collect()] == [(3, 7)]

    conn.execute(
        "CREATE OR REPLACE TABLE t_txt_09 AS SELECT * FROM "
        "(VALUES (3, '09'), (7, '9'), (11, 'other')) AS v(x, y)"
    )
    if registered:
        session.catalog.add_table("t_txt_09", session.catalog.get_columns("t_txt_09"))
    df_09 = session.sql(
        "SELECT * FROM t_txt_09 PIVOT (MAX(x) FOR y IN (9 AS a, '09' AS b))",
        qualify=qualify,
    )
    assert [tuple(r) for r in df_09.collect()] == [(7, 3)]


def test_pivot_equivalent_aliases_do_not_duplicate_aggregate_calls(duckdb_output_session):
    session = duckdb_output_session
    conn = session._conn
    conn.execute(
        "CREATE OR REPLACE TABLE t_dup_vol AS SELECT * FROM (VALUES (3, 0.5), (7, 0.4)) AS v(x, y)"
    )
    conn.execute("CREATE OR REPLACE SEQUENCE sq_dup_vol START 1")
    df = session.sql(
        "SELECT * FROM t_dup_vol PIVOT (MAX(x + NEXTVAL('sq_dup_vol')) FOR y IN (0.5 AS a, 0.50 AS b))",
        qualify=False,
    )
    sql = df.sql(dialect="duckdb", optimize=False)
    # Zero calls during rendering
    assert conn.execute("SELECT NEXTVAL('sq_dup_vol')").fetchall() == [(1,)]
    # Wide strategy evaluates once per row (2 rows -> 2 calls), and both a and b get the same value
    try:
        conn.execute("SET pivot_filter_threshold=1")
        conn.execute("CREATE OR REPLACE SEQUENCE sq_dup_vol START 1")
        res = conn.execute(sql).fetchall()
        calls = conn.execute("SELECT CURRVAL('sq_dup_vol')").fetchall()[0][0]
        assert len(res) == 1 and res[0][0] == res[0][1] and res[0][0] is not None
        assert calls == 2
    finally:
        conn.execute("SET pivot_filter_threshold=20")

    # Late-bound single SQL handles BOTH DECIMAL (3, 3) and VARCHAR (3, 7)
    df_late = session.sql(
        "SELECT * FROM t_dup_late PIVOT (MAX(x) FOR y IN (0.5 AS a, 0.50 AS b))",
        qualify=False,
    )
    sql_late = df_late.sql(dialect="duckdb", optimize=False)
    conn.execute(
        "CREATE OR REPLACE TABLE t_dup_late AS SELECT * FROM "
        "(VALUES (3, CAST(0.50 AS DECIMAL(3, 2))), (7, CAST(0.40 AS DECIMAL(3, 2)))) AS v(x, y)"
    )
    assert conn.execute(sql_late).fetchall() == [(3, 3)]
    conn.execute(
        "CREATE OR REPLACE TABLE t_dup_late AS SELECT * FROM "
        "(VALUES (3, '0.5'), (7, '0.50')) AS v(x, y)"
    )
    assert conn.execute(sql_late).fetchall() == [(3, 7)]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
def test_pivot_float32_key_precision_and_double_distinction(
    duckdb_output_session, qualify, registered
):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")

    session = duckdb_output_session
    conn = session._conn
    conn.execute(
        "CREATE OR REPLACE TABLE t_flt AS SELECT * FROM "
        "(VALUES (3, CAST(0.1 AS FLOAT)), (7, CAST(0.2 AS FLOAT))) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_dbl AS SELECT * FROM "
        "(VALUES (3, CAST(0.1 AS DOUBLE)), (7, CAST(0.2 AS DOUBLE))) AS v(x, y)"
    )
    if registered:
        session.catalog.add_table("t_flt", session.catalog.get_columns("t_flt"))
        session.catalog.add_table("t_dbl", session.catalog.get_columns("t_dbl"))

    # Core finding 2: FLOAT 0.1 matches 1.0 / 10.0, 0.1, 0.10, 1/10, CAST(0.1 AS DOUBLE), '0.1'
    for in_clause, expected, cols in (
        ("1.0 / 10.0 AS b", [(3,)], [("b", "INTEGER")]),
        (
            "0.1 AS a, 0.10 AS b, 1.0 / 10.0 AS c",
            [(3, 3, 3)],
            [("a", "INTEGER"), ("b", "INTEGER"), ("c", "INTEGER")],
        ),
        ("1 / 10 AS b", [(3,)], [("b", "INTEGER")]),
        ("CAST(0.1 AS DOUBLE) AS b", [(3,)], [("b", "INTEGER")]),
        ("'0.1' AS a, '0.10' AS b", [(3, 3)], [("a", "INTEGER"), ("b", "INTEGER")]),
        # Adjacent float32 values: exact float32(0.1), midpoint rounding to float32(0.1), next ULP
        (
            "0.10000000149011612 AS exact32, 0.100000005 AS mid, 0.10000000894069672 AS next_ulp",
            [(3, 3, None)],
            [("exact32", "INTEGER"), ("mid", "INTEGER"), ("next_ulp", "INTEGER")],
        ),
    ):
        df = session.sql(
            f"SELECT * FROM t_flt PIVOT (MAX(x) FOR y IN ({in_clause}))",
            qualify=qualify,
        )
        assert [tuple(r) for r in df.collect()] == expected
        sqls = [df.sql(dialect="duckdb", optimize=False)]
        if SQLGLOT_VERSION < Version("30.24") or (registered and not qualify):
            sqls.extend([df.sql(), df.sql(dialect="duckdb", optimize=True)])
        for sql in sqls:
            assert conn.execute(sql).fetchall() == expected
            assert [(d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql}").fetchall()] == cols

    # DOUBLE key keeps binary64 precision: 0.1 != float32(0.1)
    df_dbl = session.sql(
        "SELECT * FROM t_dbl PIVOT (MAX(x) FOR y IN ("
        "CAST(0.1 AS FLOAT) AS f, 0.10000000149011612 AS d32, 1.0 / 10.0 AS dec10))",
        qualify=qualify,
    )
    assert [tuple(r) for r in df_dbl.collect()] == [(None, None, 3)]

    # Signs (-0.1 vs +0.1, -0.0 vs +0.0), 1.0/3.0 vs 1/3 on FLOAT, and grouped mixed COUNT/MAX
    conn.execute(
        "CREATE OR REPLACE TABLE t_flts AS SELECT * FROM "
        "(VALUES (1, 3, CAST(-0.1 AS FLOAT)), (1, 7, CAST(0.1 AS FLOAT)), "
        "(2, 9, CAST(-0.0 AS FLOAT)), (2, 11, CAST(NULL AS FLOAT))) AS v(g, x, y)"
    )
    if registered:
        session.catalog.add_table("t_flts", session.catalog.get_columns("t_flts"))
    df_s = session.sql(
        "SELECT * FROM t_flts PIVOT (COUNT(x) AS n, MAX(x) AS m FOR y IN "
        "(-1.0 / 10.0 AS neg, 1.0 / 10.0 AS pos, 0.0 AS zero, NULL AS nul)) ORDER BY g",
        qualify=qualify,
    )
    assert [tuple(r) for r in df_s.collect()] == [
        (1, 1, 3, 1, 7, None, None, None, None),
        (2, None, None, None, None, 1, 9, 1, 11),
    ]

    conn.execute(
        "CREATE OR REPLACE TABLE t_flt3 AS SELECT * FROM "
        "(VALUES (3, CAST(0.33333334 AS FLOAT)), (7, CAST(0.5 AS FLOAT))) AS v(x, y)"
    )
    if registered:
        session.catalog.add_table("t_flt3", session.catalog.get_columns("t_flt3"))
    df_3 = session.sql(
        "SELECT * FROM t_flt3 PIVOT (MAX(x) FOR y IN (1.0 / 3.0 AS dec3, 1 / 3 AS dbl3))",
        qualify=qualify,
    )
    assert [tuple(r) for r in df_3.collect()] == [(None, 3)]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
@pytest.mark.parametrize("threshold", [20, 1])
def test_pivot_count_distinct_filter_repeated_nan_and_special_floats(
    duckdb_output_session, qualify, registered, threshold
):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")

    session = duckdb_output_session
    conn = session._conn
    try:
        conn.execute(f"SET pivot_filter_threshold={threshold}")
        for dtype in ("DOUBLE", "FLOAT"):
            tbl = f"t_nan_{dtype.lower()}"
            conn.execute(
                f"CREATE OR REPLACE TABLE {tbl} AS SELECT * FROM "
                f"(VALUES (CAST('NaN' AS {dtype}), 9), (CAST('NaN' AS {dtype}), 9), "
                f"(CAST(0.0 AS {dtype}), 7), (CAST(-0.0 AS {dtype}), 7), "
                f"(CAST(1.5 AS {dtype}), 8), (CAST(1.5 AS {dtype}), 8), "
                f"(CAST(NULL AS {dtype}), 8)) AS v(x, y)"
            )
            if registered:
                session.catalog.add_table(tbl, session.catalog.get_columns(tbl))

            # Single-label filtered COUNT(DISTINCT) with repeated NaN
            df1 = session.sql(
                f"SELECT * FROM {tbl} PIVOT ("
                "COUNT(DISTINCT x) FILTER (WHERE y = 9) FOR y IN (9 AS b))",
                qualify=qualify,
            )
            assert [tuple(r) for r in df1.collect()] == [(1,)]
            sqls1 = [df1.sql(dialect="duckdb", optimize=False)]
            if SQLGLOT_VERSION < Version("30.24") or (registered and not qualify):
                sqls1.extend([df1.sql(), df1.sql(dialect="duckdb", optimize=True)])
            for sql in sqls1:
                assert conn.execute(sql).fetchall() == [(1,)]
                assert [(d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql}").fetchall()] == [
                    ("b", "BIGINT")
                ]

            # Multi-bucket: ±0 (1), duplicates+NULL (1), repeated NaN (1), all-filtered (0), missing (None)
            df2 = session.sql(
                f"SELECT * FROM {tbl} PIVOT ("
                "COUNT(DISTINCT x) FILTER (WHERE y IN (7, 8, 9)) FOR y IN "
                "(7 AS z, 8 AS d, 9 AS n, 10 AS m))",
                qualify=qualify,
            )
            assert [tuple(r) for r in df2.collect()] == [(1, 1, 1, None)]

            df_af = session.sql(
                f"SELECT * FROM {tbl} PIVOT ("
                "COUNT(DISTINCT x) FILTER (WHERE y < 0) FOR y IN (9 AS n, 10 AS m))",
                qualify=qualify,
            )
            assert [tuple(r) for r in df_af.collect()] == [(0, None)]

            # Unfiltered COUNT(DISTINCT x) also counts repeated NaNs once
            df_u = session.sql(
                f"SELECT * FROM {tbl} PIVOT (COUNT(DISTINCT x) FOR y IN (7 AS z, 9 AS n, 10 AS m))",
                qualify=qualify,
            )
            assert [tuple(r) for r in df_u.collect()] == [(1, 1, None)]

        # Mixed unresolved sibling (MAX(x)) with filtered COUNT(DISTINCT) on repeated NaNs
        df_mix = session.sql(
            "SELECT * FROM t_nan_double PIVOT ("
            "COUNT(DISTINCT x) FILTER (WHERE y = 9) AS n, MAX(x) AS m FOR y IN (9 AS b, 10 AS c))",
            qualify=qualify,
        )
        rows_mix = [tuple(r) for r in df_mix.collect()]
        assert len(rows_mix) == 1
        assert rows_mix[0][0] == 1 and rows_mix[0][2] is None and rows_mix[0][3] is None
    finally:
        conn.execute("SET pivot_filter_threshold=20")


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
def test_pivot_coalesce_first_filter_wide_and_presence_separation(
    duckdb_output_session, qualify, registered
):
    import duckdb

    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")

    duckdb_ver = tuple(int(p) for p in duckdb.__version__.split(".")[:3])
    session = duckdb_output_session
    conn = session._conn
    conn.execute("CREATE OR REPLACE TABLE t_cf AS SELECT * FROM (VALUES (2, 9), (3, 9)) AS v(x, y)")
    conn.execute(
        "CREATE OR REPLACE TABLE t_cf3 AS SELECT * FROM "
        "(VALUES (CAST(NULL AS INT), 9), (6, 10)) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_cfg AS SELECT * FROM "
        "(VALUES (1, 2, 9), (1, 3, 9), (2, CAST(NULL AS INT), 9), (2, 6, 10)) AS v(g, x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_cfs AS SELECT * FROM "
        "(VALUES (2, 'a', 9), (3, 'b', 9)) AS v(x, s, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_cfi AS SELECT * FROM "
        "(VALUES (CAST(NULL AS INT), 1, 9), (5, 2, 9), (7, 6, 10)) AS v(x, z, y)"
    )
    if registered:
        for tbl in ("t_cf", "t_cf3", "t_cfg", "t_cfs", "t_cfi"):
            session.catalog.add_table(tbl, session.catalog.get_columns(tbl))

    if duckdb_ver < (2, 0, 1):
        # 1. Threshold=1 (wide strategy): absent bucket k10 MUST be NULL, NOT -1
        try:
            conn.execute("SET pivot_filter_threshold=1")
            df = session.sql(
                "SELECT * FROM t_cf PIVOT ("
                "COALESCE(FIRST(x) FILTER (WHERE x < 4), -1) FOR y IN (9 AS k9, 10 AS k10))",
                qualify=qualify,
            )
            assert [tuple(r) for r in df.collect()] == [(2, None)]
            sqls = [df.sql(dialect="duckdb", optimize=False)]
            if SQLGLOT_VERSION < Version("30.24") or (registered and not qualify):
                sqls.extend([df.sql(), df.sql(dialect="duckdb", optimize=True)])
            for sql in sqls:
                assert conn.execute(sql).fetchall() == [(2, None)]
                assert [(d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql}").fetchall()] == [
                    ("k9", "INTEGER"),
                    ("k10", "INTEGER"),
                ]

            # Labels 9, 10, 11: present NULL (-1), filtered-out (-1), absent (NULL)
            df3 = session.sql(
                "SELECT * FROM t_cf3 PIVOT ("
                "COALESCE(FIRST(x) FILTER (WHERE x < 4), -1) FOR y IN (9 AS k9, 10 AS k10, 11 AS k11))",
                qualify=qualify,
            )
            assert [tuple(r) for r in df3.collect()] == [(-1, -1, None)]

            # Neighboring outer expression + mixed COUNT (BIGINT!) + grouped keys
            df_nbr = session.sql(
                "SELECT * FROM t_cf PIVOT ("
                "COALESCE(FIRST(x) FILTER (WHERE x < 4), -1) AS c1, "
                "(MAX(x) + 1) AS c2, COUNT(x) AS n FOR y IN (9 AS k9, 10 AS k10))",
                qualify=qualify,
            )
            assert [tuple(r) for r in df_nbr.collect()] == [(2, 4, 2, None, None, None)]
            sql_nbr = df_nbr.sql(dialect="duckdb", optimize=False)
            assert [(d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql_nbr}").fetchall()] == [
                ("k9_c1", "INTEGER"),
                ("k9_c2", "INTEGER"),
                ("k9_n", "BIGINT"),
                ("k10_c1", "INTEGER"),
                ("k10_c2", "INTEGER"),
                ("k10_n", "BIGINT"),
            ]

            df_nbr_co = session.sql(
                "SELECT * FROM t_cf PIVOT ("
                "COALESCE(FIRST(x) FILTER (WHERE x < 4), -1) AS c1, "
                "COALESCE(MAX(x), -2) AS c2 FOR y IN (9 AS k9, 10 AS k10))",
                qualify=qualify,
            )
            assert [tuple(r) for r in df_nbr_co.collect()] == [(2, 3, None, None)]

            # Grouped keys
            df_g = session.sql(
                "SELECT * FROM t_cfg PIVOT ("
                "COALESCE(FIRST(x) FILTER (WHERE x < 4), -1) "
                "FOR y IN (9 AS k9, 10 AS k10, 11 AS k11)) ORDER BY g",
                qualify=qualify,
            )
            assert [tuple(r) for r in df_g.collect()] == [(1, 2, None, None), (2, -1, -1, None)]

            # Mixed with STRING sibling (Spark conditional agg): absent gets -1 and 0
            df_s = session.sql(
                "SELECT * FROM t_cfs PIVOT ("
                "COALESCE(FIRST(x) FILTER (WHERE x < 4), -1) AS c1, "
                "COUNT(x) AS n, MAX(s) AS m FOR y IN (9 AS k9, 10 AS k10))",
                qualify=qualify,
            )
            assert [tuple(r) for r in df_s.collect()] == [(2, 2, "b", -1, 0, None)]
        finally:
            conn.execute("SET pivot_filter_threshold=20")

        # 2. Default threshold=20 at widths 20 and 21
        for width in (20, 21):
            in_list = ", ".join(f"{i} AS k{i}" for i in range(9, 9 + width))
            expected = [(2,) + (None,) * (width - 1)]
            expected_schema = [(f"k{i}", "INTEGER") for i in range(9, 9 + width)]
            df_w = session.sql(
                f"SELECT * FROM t_cf PIVOT ("
                f"COALESCE(FIRST(x) FILTER (WHERE x < 4), -1) FOR y IN ({in_list}))",
                qualify=qualify,
            )
            assert [tuple(r) for r in df_w.collect()] == expected
            sql_w = df_w.sql(dialect="duckdb", optimize=False)
            assert conn.execute(sql_w).fetchall() == expected
            assert [
                (d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql_w}").fetchall()
            ] == expected_schema

    # IGNORE NULLS variant preserves bucket presence across all DuckDB versions and thresholds
    for thresh in (1, 20):
        try:
            conn.execute(f"SET pivot_filter_threshold={thresh}")
            df_i = session.sql(
                "SELECT * FROM t_cfi PIVOT ("
                "COALESCE(FIRST(x) FILTER (WHERE z < 5) IGNORE NULLS, -1) "
                "FOR y IN (9 AS k9, 10 AS k10, 11 AS k11))",
                qualify=qualify,
            )
            assert [tuple(r) for r in df_i.collect()] == [(5, -1, None)]
            sql_i = df_i.sql(dialect="duckdb", optimize=False)
            assert conn.execute(sql_i).fetchall() == [(5, -1, None)]
            assert [(d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql_i}").fetchall()] == [
                ("k9", "INTEGER"),
                ("k10", "INTEGER"),
                ("k11", "INTEGER"),
            ]
        finally:
            conn.execute("SET pivot_filter_threshold=20")


@pytest.mark.parametrize("registered", [False, True])
@pytest.mark.parametrize("threshold", [20, 1])
@pytest.mark.parametrize(
    "in_clause, native_in, expected_null_tail",
    [
        ("9 AS b", "9 AS b", ()),
        ("9 AS b, 10 AS c", "9 AS b, 10 AS c", (None,)),
    ],
)
def test_pivot_count_distinct_filter_volatile_sequence_parity(
    duckdb_output_session, registered, threshold, in_clause, native_in, expected_null_tail
):
    import duckdb

    duckdb_ver = tuple(int(p) for p in duckdb.__version__.split(".")[:3])
    session = duckdb_output_session
    conn = session._conn
    conn.execute(
        "CREATE OR REPLACE TABLE t_seq_cd AS SELECT * FROM (VALUES (1, 9), (0, 9), (1, 9)) AS v(z, y)"
    )
    if registered:
        session.catalog.add_table("t_seq_cd", session.catalog.get_columns("t_seq_cd"))

    query = (
        f"SELECT * FROM t_seq_cd PIVOT ("
        f"COUNT(DISTINCT (NEXTVAL('sq_cd_vol') % 2)) FILTER (WHERE z = 1) FOR y IN ({in_clause}))"
    )
    try:
        conn.execute(f"SET pivot_filter_threshold={threshold}")
        # 0 calls during SQL generation/rendering across all export modes
        conn.execute("CREATE OR REPLACE SEQUENCE sq_cd_vol START 1")
        df = session.sql(query, qualify=False)
        _ = df.sql(dialect="spark", optimize=False)
        sql_raw = df.sql(dialect="duckdb", optimize=False)
        sql_list = [sql_raw]
        if SQLGLOT_VERSION < Version("30.24") or registered:
            sql_list.extend([df.sql(), df.sql(dialect="duckdb", optimize=True)])
        assert conn.execute("SELECT NEXTVAL('sq_cd_vol')").fetchall() == [(1,)]

        if duckdb_ver >= (2, 0, 1):
            # Compare directly against native DuckDB execution + exact NEXTVAL call count
            conn.execute("CREATE OR REPLACE SEQUENCE sq_cd_vol START 1")
            nat_res = conn.execute(
                f"SELECT * FROM t_seq_cd PIVOT ("
                f"COUNT(DISTINCT (NEXTVAL('sq_cd_vol') % 2)) FILTER (WHERE z = 1) FOR y IN ({native_in}))"
            ).fetchall()
            nat_calls = conn.execute("SELECT CURRVAL('sq_cd_vol')").fetchall()[0][0]
            expected_res = [(nat_res[0][0], *expected_null_tail)]
            assert nat_res[0][0] == 1

            conn.execute("CREATE OR REPLACE SEQUENCE sq_cd_vol START 1")
            got_collect = [tuple(r) for r in df.collect()]
            got_calls = conn.execute("SELECT CURRVAL('sq_cd_vol')").fetchall()[0][0]
            assert got_collect == expected_res
            assert got_calls == nat_calls

            for sql in sql_list:
                conn.execute("CREATE OR REPLACE SEQUENCE sq_cd_vol START 1")
                got = conn.execute(sql).fetchall()
                calls = conn.execute("SELECT CURRVAL('sq_cd_vol')").fetchall()[0][0]
                assert got == expected_res
                assert calls == nat_calls
    finally:
        conn.execute("SET pivot_filter_threshold=20")


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
def test_pivot_float_labels_on_decimal_keys_and_scale_coercion(
    duckdb_output_session, qualify, registered
):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("Unregistered physical PIVOT qualification requires catalog on SQLGlot 30.24+")

    session = duckdb_output_session
    conn = session._conn
    conn.execute(
        "CREATE OR REPLACE TABLE t_d21 AS "
        "SELECT * FROM (VALUES (3, CAST(0.1 AS DECIMAL(2, 1))), (7, CAST(0.2 AS DECIMAL(2, 1)))) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_d21_neg AS "
        "SELECT * FROM (VALUES (3, CAST(-0.1 AS DECIMAL(2, 1))), (7, CAST(-0.2 AS DECIMAL(2, 1)))) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_d31_sign AS "
        "SELECT * FROM (VALUES (3, CAST(1.1 AS DECIMAL(3, 1))), (7, CAST(-1.1 AS DECIMAL(3, 1)))) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_d107 AS "
        "SELECT * FROM (VALUES (3, CAST(0.1000000 AS DECIMAL(10, 7))), (7, CAST(0.1000001 AS DECIMAL(10, 7)))) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_d109 AS "
        "SELECT * FROM (VALUES (3, CAST(0.100000000 AS DECIMAL(10, 9))), (7, CAST(0.100000001 AS DECIMAL(10, 9)))) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_d2018 AS "
        "SELECT * FROM (VALUES (3, CAST(0.100000000000000000 AS DECIMAL(20, 18))), "
        "(7, CAST(0.100000001490116120 AS DECIMAL(20, 18)))) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_d2018_one AS "
        "SELECT * FROM (VALUES (3, CAST(0.100000001490116120 AS DECIMAL(20, 18)))) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_d3818 AS "
        "SELECT * FROM (VALUES (3, CAST(0.100000001490116120 AS DECIMAL(38, 18))), "
        "(7, CAST(0.1 AS DECIMAL(38, 18)))) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_d3838 AS "
        "SELECT * FROM (VALUES (3, CAST(0.10000000149011612 AS DECIMAL(38, 38))), "
        "(7, CAST(-0.10000000149011612 AS DECIMAL(38, 38))), (9, CAST(0 AS DECIMAL(38, 38)))) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_d32 AS "
        "SELECT * FROM (VALUES (3, CAST(0.50 AS DECIMAL(3, 2))), (7, CAST(0.51 AS DECIMAL(3, 2)))) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_flt AS "
        "SELECT * FROM (VALUES (3, CAST(0.1 AS FLOAT)), (7, CAST(0.2 AS FLOAT))) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_dbl AS "
        "SELECT * FROM (VALUES (3, CAST(0.1 AS DOUBLE)), (7, CAST(0.10000000149011612 AS DOUBLE))) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_dbl_one AS "
        "SELECT * FROM (VALUES (3, CAST(0.10000000149011612 AS DOUBLE))) AS v(x, y)"
    )
    if registered:
        for tbl in (
            "t_d21",
            "t_d21_neg",
            "t_d31_sign",
            "t_d107",
            "t_d109",
            "t_d2018",
            "t_d2018_one",
            "t_d3818",
            "t_d3838",
            "t_d32",
            "t_flt",
            "t_dbl",
            "t_dbl_one",
        ):
            session.catalog.add_table(tbl, session.catalog.get_columns(tbl))

    def _assert_all(q, expected_rows, expected_schema, *, check_opt=True):
        df = session.sql(q, qualify=qualify)
        assert [tuple(r) for r in df.collect()] == expected_rows
        sqls = [df.sql(dialect="duckdb", optimize=False)]
        if check_opt and (SQLGLOT_VERSION < Version("30.24") or (registered and not qualify)):
            sqls.extend([df.sql(), df.sql(dialect="duckdb", optimize=True)])
        for sql in sqls:
            assert conn.execute(sql).fetchall() == expected_rows
            assert [
                (d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql}").fetchall()
            ] == expected_schema

    # Core review finding 1: FLOAT label on DECIMAL(2,1) + TRY_CAST + signs + COUNT/MAX + explicit projection
    _assert_all(
        "SELECT * FROM t_d21 PIVOT (MAX(x) FOR y IN (CAST(0.1 AS FLOAT) AS b))",
        [(3,)],
        [("b", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_d21 PIVOT (MAX(x) FOR y IN (TRY_CAST(0.1 AS FLOAT) AS b))",
        [(3,)],
        [("b", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_d21 PIVOT (COUNT(x) AS n, MAX(x) AS m FOR y IN (CAST(0.1 AS FLOAT) AS b))",
        [(1, 3)],
        [("b_n", "BIGINT"), ("b_m", "INTEGER")],
    )
    _assert_all(
        "SELECT b AS v FROM t_d21 PIVOT (MAX(x) FOR y IN (CAST(0.1 AS FLOAT) AS b))",
        [(3,)],
        [("v", "INTEGER")],
        check_opt=not (qualify and not registered),
    )
    _assert_all(
        "SELECT * FROM t_d21_neg PIVOT (MAX(x) FOR y IN (CAST(-0.1 AS FLOAT) AS b))",
        [(3,)],
        [("b", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_d21_neg PIVOT (MAX(x) FOR y IN (-0.15 AS a, CAST(-0.15 AS FLOAT) AS b, CAST(-0.15 AS DOUBLE) AS c))",
        [(7, 7, 7)],
        [("a", "INTEGER"), ("b", "INTEGER"), ("c", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_d31_sign PIVOT (MAX(x) FOR y IN (CAST(1.1 AS FLOAT) AS a, CAST(-1.1 AS FLOAT) AS b))",
        [(3, 7)],
        [("a", "INTEGER"), ("b", "INTEGER")],
    )

    # Scale-aware DECIMAL coercion up to precision 38 (matching Spark BigDecimal.valueOf(f.toDouble) HALF_UP)
    _assert_all(
        "SELECT * FROM t_d107 PIVOT (MAX(x) FOR y IN (CAST(0.1 AS FLOAT) AS b))",
        [(3,)],
        [("b", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_d109 PIVOT (MAX(x) FOR y IN (CAST(0.1 AS FLOAT) AS b))",
        [(7,)],
        [("b", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_d2018 PIVOT (MAX(x) FOR y IN (CAST(0.1 AS FLOAT) AS f, CAST(0.1 AS DOUBLE) AS d))",
        [(7, 3)],
        [("f", "INTEGER"), ("d", "INTEGER")],
    )
    # Asymmetric presence when FLOAT and DOUBLE share an alias on lower scales/VARCHAR
    _assert_all(
        "SELECT * FROM t_d2018_one PIVOT (MAX(x) FOR y IN (CAST(0.1 AS FLOAT) AS f, CAST(0.1 AS DOUBLE) AS d))",
        [(3, None)],
        [("f", "INTEGER"), ("d", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_d3818 PIVOT (MAX(x) FOR y IN (CAST(0.1 AS FLOAT) AS f, CAST(0.1 AS DOUBLE) AS d))",
        [(3, 7)],
        [("f", "INTEGER"), ("d", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_d3838 PIVOT (MAX(x) FOR y IN (CAST(0.1 AS FLOAT) AS a, CAST(-0.1 AS FLOAT) AS b, CAST(0.0 AS FLOAT) AS c))",
        [(3, 7, 9)],
        [("a", "INTEGER"), ("b", "INTEGER"), ("c", "INTEGER")],
    )
    # Rounding HALF_UP neighbor sensitivity: float32(0.505)=0.504999995... -> 0.50 vs double/dec 0.505 -> 0.51
    _assert_all(
        "SELECT * FROM t_d32 PIVOT (MAX(x) FOR y IN (CAST(0.501 AS FLOAT) AS a, CAST(0.505 AS FLOAT) AS b, CAST(0.506 AS FLOAT) AS c))",
        [(3, 3, 7)],
        [("a", "INTEGER"), ("b", "INTEGER"), ("c", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_d32 PIVOT (MAX(x) FOR y IN (CAST(0.501 AS DOUBLE) AS a, CAST(0.505 AS DOUBLE) AS b, CAST(0.506 AS DOUBLE) AS c))",
        [(3, 7, 7)],
        [("a", "INTEGER"), ("b", "INTEGER"), ("c", "INTEGER")],
    )

    # Equivalent typed labels in both orders + duplicates
    _assert_all(
        "SELECT * FROM t_d21 PIVOT (MAX(x) FOR y IN (CAST(0.1 AS FLOAT) AS a, CAST(0.1 AS DOUBLE) AS b, 0.1 AS c, '0.1' AS d))",
        [(3, 3, 3, 3)],
        [("a", "INTEGER"), ("b", "INTEGER"), ("c", "INTEGER"), ("d", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_d21 PIVOT (MAX(x) FOR y IN ('0.1' AS d, 0.1 AS c, CAST(0.1 AS DOUBLE) AS b, CAST(0.1 AS FLOAT) AS a))",
        [(3, 3, 3, 3)],
        [("d", "INTEGER"), ("c", "INTEGER"), ("b", "INTEGER"), ("a", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_d21 PIVOT (MAX(x) FOR y IN (CAST(0.1 AS FLOAT) AS a, CAST(0.1 AS FLOAT) AS b))",
        [(3, 3)],
        [("a", "INTEGER"), ("b", "INTEGER")],
    )

    # Reverse direction: DECIMAL / DOUBLE / STR labels on FLOAT keys, and FLOAT / DOUBLE labels on DOUBLE keys
    _assert_all(
        "SELECT * FROM t_flt PIVOT (MAX(x) FOR y IN (CAST(0.1 AS DECIMAL(2, 1)) AS a, CAST(0.1 AS DECIMAL(38, 18)) AS b, CAST(0.1 AS DOUBLE) AS c, '0.1' AS d))",
        [(3, 3, 3, 3)],
        [("a", "INTEGER"), ("b", "INTEGER"), ("c", "INTEGER"), ("d", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_dbl PIVOT (MAX(x) FOR y IN (CAST(0.1 AS FLOAT) AS f, CAST(0.1 AS DOUBLE) AS d))",
        [(7, 3)],
        [("f", "INTEGER"), ("d", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_dbl_one PIVOT (MAX(x) FOR y IN (CAST(0.1 AS FLOAT) AS f, CAST(0.1 AS DOUBLE) AS d))",
        [(3, None)],
        [("f", "INTEGER"), ("d", "INTEGER")],
    )

    # Late-bound table (SQL rendered before table exists) + zero source evaluation during render
    if not qualify and not registered:
        conn.execute("DROP TABLE IF EXISTS t_d21_late")
        df_late = session.sql(
            "SELECT * FROM t_d21_late PIVOT (MAX(x) FOR y IN (CAST(0.1 AS FLOAT) AS b))",
            qualify=False,
        )
        sql_late = df_late.sql(dialect="duckdb", optimize=False)
        conn.execute(
            "CREATE TABLE t_d21_late AS "
            "SELECT * FROM (VALUES (3, CAST(0.1 AS DECIMAL(2, 1))), (7, CAST(0.2 AS DECIMAL(2, 1)))) AS v(x, y)"
        )
        assert conn.execute(sql_late).fetchall() == [(3,)]
        assert [(d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql_late}").fetchall()] == [
            ("b", "INTEGER")
        ]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
def test_pivot_float_labels_on_text_keys_and_spark_names(
    duckdb_output_session, qualify, registered
):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("Unregistered physical PIVOT qualification requires catalog on SQLGlot 30.24+")

    session = duckdb_output_session
    conn = session._conn
    conn.execute(
        "CREATE OR REPLACE TABLE t_txt_f AS "
        "SELECT * FROM (VALUES (3, '0.1'), (7, '0.10000000149011612')) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_dec_f AS "
        "SELECT * FROM (VALUES (3, CAST(0.1 AS DECIMAL(2, 1))), (7, CAST(0.2 AS DECIMAL(2, 1)))) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_txt_fmt AS SELECT * FROM (VALUES "
        "(1, '0.0'), (2, '-0.1'), (3, '0.001'), (4, '1.0E-4'), (5, '1.0E-5'), "
        "(6, '1.4E-45'), (7, '1.0E7'), (8, '3.4028235E38'), (9, '0.10000001'), "
        "(10, '0.100000005'), (11, '9999999.5'), (12, '0.1')) AS v(x, y)"
    )
    if registered:
        for tbl in ("t_txt_f", "t_dec_f", "t_txt_fmt"):
            session.catalog.add_table(tbl, session.catalog.get_columns(tbl))

    def _assert_all(q, expected_rows, expected_schema, *, check_opt=True):
        df = session.sql(q, qualify=qualify)
        assert [tuple(r) for r in df.collect()] == expected_rows
        sqls = [df.sql(dialect="duckdb", optimize=False)]
        if check_opt and (SQLGLOT_VERSION < Version("30.24") or (registered and not qualify)):
            sqls.extend([df.sql(), df.sql(dialect="duckdb", optimize=True)])
        for sql in sqls:
            assert conn.execute(sql).fetchall() == expected_rows
            assert [
                (d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql}").fetchall()
            ] == expected_schema
        return df

    # Core review finding 2: distinct text keys in both orders
    _assert_all(
        "SELECT * FROM t_txt_f PIVOT (MAX(x) FOR y IN (CAST(0.1 AS FLOAT) AS b, '0.10000000149011612' AS c))",
        [(3, 7)],
        [("b", "INTEGER"), ("c", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_txt_f PIVOT (MAX(x) FOR y IN ('0.10000000149011612' AS c, CAST(0.1 AS FLOAT) AS b))",
        [(7, 3)],
        [("c", "INTEGER"), ("b", "INTEGER")],
    )

    # Unaliased FLOAT 0.1 exposes column name '0.1' (not '0.10000000149011612') in DuckDB AND Spark exports
    df_u_txt = _assert_all(
        "SELECT * FROM t_txt_f PIVOT (MAX(x) FOR y IN (CAST(0.1 AS FLOAT)))",
        [(3,)],
        [("0.1", "INTEGER")],
    )
    df_u_dec = _assert_all(
        "SELECT * FROM t_dec_f PIVOT (MAX(x) FOR y IN (CAST(0.1 AS FLOAT)))",
        [(3,)],
        [("0.1", "INTEGER")],
    )
    for df_u in (df_u_txt, df_u_dec):
        sp_raw = df_u.sql(dialect="spark", optimize=False)
        assert "0.10000000149011612" not in sp_raw
        if SQLGLOT_VERSION < Version("30.24") or (registered and not qualify):
            sp_opt = df_u.sql(dialect="spark", optimize=True)
            assert "0.10000000149011612" not in sp_opt
            if registered:
                assert "`0.1`" in sp_opt

    # Explicit backtick projection of unaliased FLOAT label
    _assert_all(
        "SELECT `0.1` AS b FROM t_txt_f PIVOT (MAX(x) FOR y IN (CAST(0.1 AS FLOAT)))",
        [(3,)],
        [("b", "INTEGER")],
        check_opt=not (qualify and not registered),
    )

    # Shortest Spark FLOAT vs DOUBLE formatting across exponents, signs, subnormals, and adjacent ULPs
    _assert_all(
        "SELECT * FROM t_txt_fmt PIVOT (MAX(x) FOR y IN ("
        "CAST(-0.0 AS FLOAT) AS a, CAST(-0.1 AS FLOAT) AS b, CAST(0.001 AS FLOAT) AS c, "
        "CAST(0.0001 AS FLOAT) AS d, CAST(1e-5 AS FLOAT) AS e, CAST(1.4e-45 AS FLOAT) AS f, "
        "CAST(1e7 AS FLOAT) AS g, CAST(3.4028235e38 AS FLOAT) AS h, CAST(0.10000001 AS FLOAT) AS i, "
        "CAST(0.100000005 AS FLOAT) AS j, CAST(0.100000005 AS DOUBLE) AS k, "
        "CAST(9999999.5 AS FLOAT) AS l, CAST(9999999.5 AS DOUBLE) AS m))",
        [(1, 2, 3, 4, 5, 6, 7, 8, 9, 12, 10, 7, 11)],
        [(c, "INTEGER") for c in "abcdefghijklm"],
    )
    # Unaliased exponent / adjacent FLOAT & DOUBLE column names (SQLFrame Spark input lowercases identifiers)
    _assert_all(
        "SELECT * FROM t_txt_fmt PIVOT (MAX(x) FOR y IN ("
        "CAST(0.0001 AS FLOAT), CAST(1e7 AS FLOAT), CAST(0.100000005 AS FLOAT), CAST(0.100000005 AS DOUBLE)))",
        [(4, 7, 12, 10)],
        [
            ("1.0e-4", "INTEGER"),
            ("1.0e7", "INTEGER"),
            ("0.1", "INTEGER"),
            ("0.100000005", "INTEGER"),
        ],
    )
    # Explicit backtick projection with Spark's uppercase scientific spelling works identically
    _assert_all(
        "SELECT `1.0E-4` AS a, `1.0E7` AS b FROM t_txt_fmt PIVOT (MAX(x) FOR y IN ("
        "CAST(0.0001 AS FLOAT), CAST(1e7 AS FLOAT)))",
        [(4, 7)],
        [("a", "INTEGER"), ("b", "INTEGER")],
        check_opt=not (qualify and not registered),
    )


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
def test_pivot_wide_count_preserves_bigint_schema(duckdb_output_session, qualify, registered):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("Unregistered physical PIVOT qualification requires catalog on SQLGlot 30.24+")

    session = duckdb_output_session
    conn = session._conn
    conn.execute(
        "CREATE OR REPLACE TABLE t_wc2 AS SELECT * FROM (VALUES (2, 9), (3, 10)) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_wc4 AS "
        "SELECT * FROM (VALUES (2, 9, 'r'), (3, 10, 'b'), (CAST(NULL AS INTEGER), 11, CAST(NULL AS VARCHAR))) AS v(x, y, s)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_wc21 AS SELECT * FROM (VALUES "
        + ", ".join(f"({i}, {i})" for i in range(1, 22))
        + ") AS v(x, y)"
    )
    if registered:
        for tbl in ("t_wc2", "t_wc4", "t_wc21"):
            session.catalog.add_table(tbl, session.catalog.get_columns(tbl))

    def _assert_all(q, expected_rows, expected_schema):
        df = session.sql(q, qualify=qualify)
        assert [tuple(r) for r in df.collect()] == expected_rows
        sqls = [df.sql(dialect="duckdb", optimize=False)]
        if SQLGLOT_VERSION < Version("30.24") or (registered and not qualify):
            sqls.extend([df.sql(), df.sql(dialect="duckdb", optimize=True)])
        for sql in sqls:
            assert conn.execute(sql).fetchall() == expected_rows
            assert [
                (d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql}").fetchall()
            ] == expected_schema

    try:
        conn.execute("SET pivot_filter_threshold=1")
        _assert_all(
            "SELECT * FROM t_wc2 PIVOT (COUNT(x) FOR y IN (9 AS a, 10 AS b))",
            [(1, 1)],
            [("a", "BIGINT"), ("b", "BIGINT")],
        )
        _assert_all(
            "SELECT * FROM (SELECT x, y FROM t_wc4) PIVOT (COUNT(x) FOR y IN (9 AS a, 10 AS b, 11 AS c, 12 AS d))",
            [(1, 1, 0, None)],
            [("a", "BIGINT"), ("b", "BIGINT"), ("c", "BIGINT"), ("d", "BIGINT")],
        )
        _assert_all(
            "SELECT * FROM (SELECT y FROM t_wc4) PIVOT (COUNT(*) FOR y IN (9 AS a, 10 AS b, 11 AS c, 12 AS d))",
            [(1, 1, 1, None)],
            [("a", "BIGINT"), ("b", "BIGINT"), ("c", "BIGINT"), ("d", "BIGINT")],
        )
        _assert_all(
            "SELECT * FROM (SELECT x, y FROM t_wc4) PIVOT (COUNT_IF(x > 2) FOR y IN (9 AS a, 10 AS b, 11 AS c, 12 AS d))",
            [(0, 1, 0, None)],
            [("a", "BIGINT"), ("b", "BIGINT"), ("c", "BIGINT"), ("d", "BIGINT")],
        )
        _assert_all(
            "SELECT * FROM (SELECT x, y FROM t_wc4) PIVOT (COUNT(x) FILTER (WHERE x > 2) FOR y IN (9 AS a, 10 AS b, 11 AS c, 12 AS d))",
            [(0, 1, 0, None)],
            [("a", "BIGINT"), ("b", "BIGINT"), ("c", "BIGINT"), ("d", "BIGINT")],
        )
        # Mixed PivotFirst (INT sibling) vs conditional-agg (VARCHAR sibling)
        _assert_all(
            "SELECT * FROM (SELECT x, y FROM t_wc4) PIVOT (COUNT(x) AS n, MAX(x) AS m FOR y IN (9 AS a, 10 AS b, 11 AS c, 12 AS d))",
            [(1, 2, 1, 3, 0, None, None, None)],
            [
                ("a_n", "BIGINT"),
                ("a_m", "INTEGER"),
                ("b_n", "BIGINT"),
                ("b_m", "INTEGER"),
                ("c_n", "BIGINT"),
                ("c_m", "INTEGER"),
                ("d_n", "BIGINT"),
                ("d_m", "INTEGER"),
            ],
        )
        _assert_all(
            "SELECT * FROM t_wc4 PIVOT (COUNT(x) AS n, MAX(s) AS m FOR y IN (9 AS a, 10 AS b, 11 AS c, 12 AS d))",
            [(1, "r", 1, "b", 0, None, 0, None)],
            [
                ("a_n", "BIGINT"),
                ("a_m", "VARCHAR"),
                ("b_n", "BIGINT"),
                ("b_m", "VARCHAR"),
                ("c_n", "BIGINT"),
                ("c_m", "VARCHAR"),
                ("d_n", "BIGINT"),
                ("d_m", "VARCHAR"),
            ],
        )
        _assert_all(
            "SELECT * FROM t_wc4 PIVOT (COUNT_IF(x > 2) AS n, MAX(s) AS m FOR y IN (9 AS a, 10 AS b, 11 AS c, 12 AS d))",
            [(0, "r", 1, "b", 0, None, 0, None)],
            [
                ("a_n", "BIGINT"),
                ("a_m", "VARCHAR"),
                ("b_n", "BIGINT"),
                ("b_m", "VARCHAR"),
                ("c_n", "BIGINT"),
                ("c_m", "VARCHAR"),
                ("d_n", "BIGINT"),
                ("d_m", "VARCHAR"),
            ],
        )
    finally:
        conn.execute("SET pivot_filter_threshold=20")

    # Default threshold=20 at widths 20 and 21 (all present and with absent bucket)
    for width in (20, 21):
        in_list = ", ".join(f"{i} AS c{i}" for i in range(1, width + 1))
        _assert_all(
            f"SELECT * FROM t_wc21 PIVOT (COUNT(x) FOR y IN ({in_list}))",
            [tuple(1 for _ in range(width))],
            [(f"c{i}", "BIGINT") for i in range(1, width + 1)],
        )
    in_list_abs = ", ".join(f"{i} AS c{i}" for i in range(1, 21)) + ", 99 AS c99"
    _assert_all(
        f"SELECT * FROM t_wc21 PIVOT (COUNT(x) FOR y IN ({in_list_abs}))",
        [tuple(1 for _ in range(20)) + (None,)],
        [(f"c{i}", "BIGINT") for i in range(1, 21)] + [("c99", "BIGINT")],
    )

    # Volatile COUNT argument preserves exact native evaluation count & BIGINT schema
    if not qualify:
        for thresh in (20, 1):
            try:
                conn.execute(f"SET pivot_filter_threshold={thresh}")
                conn.execute("CREATE OR REPLACE SEQUENCE sq_cnt_vol START 1")
                nat = conn.execute(
                    "SELECT * FROM (SELECT y FROM t_wc2) PIVOT (COUNT(NEXTVAL('sq_cnt_vol')) FOR y IN (9 AS a, 10 AS b))"
                ).fetchall()
                nat_calls = conn.execute("SELECT CURRVAL('sq_cnt_vol')").fetchall()[0][0]
                conn.execute("CREATE OR REPLACE SEQUENCE sq_cnt_vol START 1")
                df_v = session.sql(
                    "SELECT * FROM (SELECT y FROM t_wc2) PIVOT (COUNT(NEXTVAL('sq_cnt_vol')) FOR y IN (9 AS a, 10 AS b))",
                    qualify=False,
                )
                sql_v = df_v.sql(dialect="duckdb", optimize=False)
                assert conn.execute("SELECT NEXTVAL('sq_cnt_vol')").fetchall() == [(1,)]
                conn.execute("CREATE OR REPLACE SEQUENCE sq_cnt_vol START 1")
                assert conn.execute(sql_v).fetchall() == nat
                assert conn.execute("SELECT CURRVAL('sq_cnt_vol')").fetchall()[0][0] == nat_calls
                assert [(d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql_v}").fetchall()] == [
                    ("a", "BIGINT"),
                    ("b", "BIGINT"),
                ]
            finally:
                conn.execute("SET pivot_filter_threshold=20")


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
def test_pivot_nested_strict_cast_vs_inner_try_cast_underscores(
    duckdb_output_session, qualify, registered
):
    import duckdb

    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("Unregistered physical PIVOT qualification requires catalog on SQLGlot 30.24+")

    session = duckdb_output_session
    conn = session._conn
    conn.execute(
        "CREATE OR REPLACE TABLE t_nc AS SELECT * FROM (VALUES (3, CAST(NULL AS BIGINT)), (7, 1000)) AS v(x, y)"
    )
    if registered:
        session.catalog.add_table("t_nc", session.catalog.get_columns("t_nc"))

    # Strict casts nested inside strict CAST or outer TRY_CAST MUST raise conversion/range errors
    for expr in (
        "CAST(CAST('1_000' AS INT) AS BIGINT)",
        "TRY_CAST(CAST('1_000' AS INT) AS BIGINT)",
        "CAST(CAST('1_000' AS DECIMAL(38, 0)) AS BIGINT)",
        "CAST(CAST('abc' AS INT) AS BIGINT)",
        "CAST(CAST(CAST('1_000' AS INT) AS BIGINT) AS DECIMAL(38, 0))",
        "CAST(CAST(200 AS TINYINT) AS BIGINT)",
    ):
        df = session.sql(
            f"SELECT * FROM t_nc PIVOT (MAX(x) FOR y IN ({expr} AS b))",
            qualify=qualify,
        )
        with pytest.raises((duckdb.ConversionException, duckdb.OutOfRangeException)):
            df.collect()
        sql_raw = df.sql(dialect="duckdb", optimize=False)
        with pytest.raises((duckdb.ConversionException, duckdb.OutOfRangeException)):
            conn.execute(sql_raw).fetchall()
        # Spark export keeps original expression untouched
        sp_raw = df.sql(dialect="spark", optimize=False)
        assert "invalid Spark numeric literal" not in sp_raw

    # Nested strict cast inside arithmetic also fails (ConversionException on 2.0+, ParserException on 1.2)
    df_arith = session.sql(
        "SELECT * FROM t_nc PIVOT (MAX(x) FOR y IN (CAST(CAST('1_000' AS INT) + 1 AS BIGINT) AS b))",
        qualify=qualify,
    )
    duckdb_ver = tuple(int(p) for p in duckdb.__version__.split(".")[:2])
    expected_exc: tuple[type[Exception], ...] = (
        (duckdb.ConversionException, duckdb.OutOfRangeException)
        if duckdb_ver >= (2, 0)
        else (duckdb.ConversionException, duckdb.OutOfRangeException, duckdb.ParserException)
    )
    with pytest.raises(expected_exc):
        df_arith.collect()
    with pytest.raises(expected_exc):
        conn.execute(df_arith.sql(dialect="duckdb", optimize=False)).fetchall()

    # Genuine inner TRY_CAST folds to NULL and selects NULL-key row (3)
    for expr in (
        "CAST(TRY_CAST('1_000' AS INT) AS BIGINT)",
        "CAST(TRY_CAST('abc' AS INT) AS BIGINT)",
        "CAST(TRY_CAST(200 AS TINYINT) AS BIGINT)",
    ):
        df = session.sql(
            f"SELECT * FROM t_nc PIVOT (MAX(x) FOR y IN ({expr} AS b))",
            qualify=qualify,
        )
        assert [tuple(r) for r in df.collect()] == [(3,)]
        sql_raw = df.sql(dialect="duckdb", optimize=False)
        assert conn.execute(sql_raw).fetchall() == [(3,)]
        assert [(d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql_raw}").fetchall()] == [
            ("b", "INTEGER")
        ]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
def test_pivot_java17_scientific_notation_and_decimal_coercion(
    duckdb_output_session, qualify, registered
):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("Unregistered physical PIVOT qualification requires catalog on SQLGlot 30.24+")

    session = duckdb_output_session
    conn = session._conn
    conn.execute(
        "CREATE OR REPLACE TABLE t_sci_f_decoy AS SELECT * FROM (VALUES (7, '1.2345679E8')) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_sci_f AS "
        "SELECT * FROM (VALUES (3, '1.23456792E8'), (7, '1.2345679E8')) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_sci_f_neg_decoy AS "
        "SELECT * FROM (VALUES (7, '-1.2345679E8')) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_sci_f_neg AS "
        "SELECT * FROM (VALUES (3, '-1.23456792E8'), (7, '-1.2345679E8')) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_sci_min_decoy AS "
        "SELECT * FROM (VALUES (7, '1.1754944E-38')) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_sci_min AS "
        "SELECT * FROM (VALUES (3, '1.17549435E-38'), (7, '1.1754944E-38'), "
        "(5, '-1.17549435E-38'), (9, '-1.1754944E-38')) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_sci_d_decoy AS SELECT * FROM (VALUES (7, '1.0E23')) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_sci_d AS "
        "SELECT * FROM (VALUES (3, '9.999999999999999E22'), (7, '1.0E23'), "
        "(5, '-9.999999999999999E22'), (9, '-1.0E23'), (11, '1.0E22'), (13, '1.0E24')) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_sci_dec38 AS "
        "SELECT * FROM (VALUES "
        "(3, CAST(99999999999999990000000 AS DECIMAL(38, 0))), "
        "(7, CAST(100000000000000000000000 AS DECIMAL(38, 0)))) AS v(x, y)"
    )
    if registered:
        for tbl in (
            "t_sci_f_decoy",
            "t_sci_f",
            "t_sci_f_neg_decoy",
            "t_sci_f_neg",
            "t_sci_min_decoy",
            "t_sci_min",
            "t_sci_d_decoy",
            "t_sci_d",
            "t_sci_dec38",
        ):
            session.catalog.add_table(tbl, session.catalog.get_columns(tbl))

    def _assert_all(q, expected_rows, expected_schema, *, check_opt=True):
        df = session.sql(q, qualify=qualify)
        assert [tuple(r) for r in df.collect()] == expected_rows
        sqls = [df.sql(dialect="duckdb", optimize=False)]
        if check_opt and (SQLGLOT_VERSION < Version("30.24") or (registered and not qualify)):
            sqls.extend([df.sql(), df.sql(dialect="duckdb", optimize=True)])
        for sql in sqls:
            assert conn.execute(sql).fetchall() == expected_rows
            assert [
                (d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql}").fetchall()
            ] == expected_schema
        return df

    # Core finding A: Java 17 Float.toString(123456789f) == '1.23456792E8' (not '1.2345679E8')
    _assert_all(
        "SELECT * FROM t_sci_f_decoy PIVOT (MAX(x) FOR y IN (CAST(123456789 AS FLOAT) AS a))",
        [(None,)],
        [("a", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_sci_f PIVOT (MAX(x) FOR y IN (CAST(123456789 AS FLOAT) AS a))",
        [(3,)],
        [("a", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_sci_f PIVOT (MAX(x) FOR y IN (CAST(123456789 AS FLOAT) AS a, '1.2345679E8' AS b))",
        [(3, 7)],
        [("a", "INTEGER"), ("b", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_sci_f PIVOT (MAX(x) FOR y IN ('1.2345679E8' AS b, CAST(123456789 AS FLOAT) AS a))",
        [(7, 3)],
        [("b", "INTEGER"), ("a", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_sci_f PIVOT (MAX(x) FOR y IN (CAST(123456789 AS FLOAT) AS a, '1.23456792E8' AS b))",
        [(3, 3)],
        [("a", "INTEGER"), ("b", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_sci_f_neg_decoy PIVOT (MAX(x) FOR y IN (CAST(-123456789 AS FLOAT) AS a))",
        [(None,)],
        [("a", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_sci_f_neg PIVOT (MAX(x) FOR y IN (CAST(-123456789 AS FLOAT) AS a, '-1.2345679E8' AS b))",
        [(3, 7)],
        [("a", "INTEGER"), ("b", "INTEGER")],
    )

    # Minimum normal FLOAT (2^-126): Java 17 Float.toString == '1.17549435E-38' (not '1.1754944E-38')
    _assert_all(
        "SELECT * FROM t_sci_min_decoy PIVOT (MAX(x) FOR y IN (CAST(1.17549435e-38 AS FLOAT) AS a))",
        [(None,)],
        [("a", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_sci_min PIVOT (MAX(x) FOR y IN ("
        "CAST(1.17549435e-38 AS FLOAT) AS a, '1.1754944E-38' AS b, CAST(-1.17549435e-38 AS FLOAT) AS c))",
        [(3, 7, 5)],
        [("a", "INTEGER"), ("b", "INTEGER"), ("c", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_sci_min PIVOT (MAX(x) FOR y IN ('1.1754944E-38' AS b, CAST(1.17549435e-38 AS FLOAT) AS a))",
        [(7, 3)],
        [("b", "INTEGER"), ("a", "INTEGER")],
    )

    # DOUBLE 1e23: Java 17 Double.toString(1e23) == '9.999999999999999E22' (not '1.0E23'),
    # while Float.toString(1e23f) == '1.0E23' and 1e22/1e24 remain '1.0E22'/'1.0E24'
    _assert_all(
        "SELECT * FROM t_sci_d_decoy PIVOT (MAX(x) FOR y IN (CAST(1e23 AS DOUBLE) AS a))",
        [(None,)],
        [("a", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_sci_d PIVOT (MAX(x) FOR y IN ("
        "CAST(1e23 AS DOUBLE) AS a, '1.0E23' AS b, CAST(1e23 AS FLOAT) AS f, "
        "CAST(-1e23 AS DOUBLE) AS na, CAST(1e22 AS DOUBLE) AS e22, CAST(1e24 AS DOUBLE) AS e24))",
        [(3, 7, 7, 5, 11, 13)],
        [
            ("a", "INTEGER"),
            ("b", "INTEGER"),
            ("f", "INTEGER"),
            ("na", "INTEGER"),
            ("e22", "INTEGER"),
            ("e24", "INTEGER"),
        ],
    )
    _assert_all(
        "SELECT * FROM t_sci_d PIVOT (MAX(x) FOR y IN ('1.0E23' AS b, 1e23 AS a))",
        [(7, 3)],
        [("b", "INTEGER"), ("a", "INTEGER")],
    )
    # DECIMAL(38, 0) counterpart: Java 17 BigDecimal.valueOf(1e23) == 99999999999999990000000
    _assert_all(
        "SELECT * FROM t_sci_dec38 PIVOT (MAX(x) FOR y IN ("
        "CAST(1e23 AS DOUBLE) AS d, CAST(100000000000000000000000 AS DECIMAL(38, 0)) AS exact_dec))",
        [(3, 7)],
        [("d", "INTEGER"), ("exact_dec", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_sci_dec38 PIVOT (MAX(x) FOR y IN (CAST(CAST(1e23 AS DOUBLE) AS DECIMAL(38, 0)) AS d))",
        [(3,)],
        [("d", "INTEGER")],
    )

    # Unaliased names, explicit backtick projections, and registered Spark exports
    df_uf = _assert_all(
        "SELECT * FROM t_sci_f PIVOT (MAX(x) FOR y IN (CAST(123456789 AS FLOAT)))",
        [(3,)],
        [("1.23456792e8", "INTEGER")],
    )
    _assert_all(
        "SELECT `1.23456792E8` AS v FROM t_sci_f PIVOT (MAX(x) FOR y IN (CAST(123456789 AS FLOAT)))",
        [(3,)],
        [("v", "INTEGER")],
        check_opt=not (qualify and not registered),
    )
    df_ud = _assert_all(
        "SELECT * FROM t_sci_d PIVOT (MAX(x) FOR y IN (CAST(1e23 AS DOUBLE)))",
        [(3,)],
        [("9.999999999999999e22", "INTEGER")],
    )
    _assert_all(
        "SELECT `9.999999999999999E22` AS v FROM t_sci_d PIVOT (MAX(x) FOR y IN (CAST(1e23 AS DOUBLE)))",
        [(3,)],
        [("v", "INTEGER")],
        check_opt=not (qualify and not registered),
    )
    df_umin = _assert_all(
        "SELECT * FROM t_sci_min PIVOT (MAX(x) FOR y IN (CAST(1.17549435e-38 AS FLOAT)))",
        [(3,)],
        [("1.17549435e-38", "INTEGER")],
    )
    _assert_all(
        "SELECT `1.17549435E-38` AS v FROM t_sci_min PIVOT (MAX(x) FOR y IN (CAST(1.17549435e-38 AS FLOAT)))",
        [(3,)],
        [("v", "INTEGER")],
        check_opt=not (qualify and not registered),
    )
    if registered and (SQLGLOT_VERSION < Version("30.24") or not qualify):
        assert "`1.23456792e8`" in df_uf.sql(dialect="spark", optimize=True).lower()
        assert "1.2345679e8" not in df_uf.sql(dialect="spark", optimize=True).lower()
        assert "`9.999999999999999e22`" in df_ud.sql(dialect="spark", optimize=True).lower()
        assert "1.0e23" not in df_ud.sql(dialect="spark", optimize=True).lower()
        assert "`1.17549435e-38`" in df_umin.sql(dialect="spark", optimize=True).lower()
        assert "1.1754944e-38" not in df_umin.sql(dialect="spark", optimize=True).lower()

    # Late-bound table (SQL rendered before table exists) + native DuckDB control
    if not qualify and not registered:
        conn.execute("DROP TABLE IF EXISTS t_sci_late")
        df_late = session.sql(
            "SELECT * FROM t_sci_late PIVOT (MAX(x) FOR y IN (CAST(123456789 AS FLOAT) AS a))",
            qualify=False,
        )
        sql_late = df_late.sql(dialect="duckdb", optimize=False)
        conn.execute(
            "CREATE TABLE t_sci_late AS SELECT * FROM (VALUES (7, '1.2345679E8')) AS v(x, y)"
        )
        assert conn.execute(sql_late).fetchall() == [(None,)]

        df_nat = session.sql(
            "SELECT * FROM t_sci_f_decoy PIVOT (MAX(x) FOR y IN (CAST(123456789 AS FLOAT) AS a))",
            dialect="duckdb",
            qualify=False,
        )
        assert [tuple(r) for r in df_nat.collect()] == [(None,)]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
def test_pivot_negative_zero_sign_preservation(duckdb_output_session, qualify, registered):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("Unregistered physical PIVOT qualification requires catalog on SQLGlot 30.24+")

    session = duckdb_output_session
    conn = session._conn
    conn.execute(
        "CREATE OR REPLACE TABLE t_z_txt AS SELECT * FROM (VALUES (3, '-0.0'), (7, '0.0')) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_z_grp AS "
        "SELECT * FROM (VALUES (1, 3, '-0.0'), (1, 7, '0.0'), (2, 5, '-0.0')) AS v(g, x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_z_flt AS "
        "SELECT * FROM (VALUES (3, CAST('-0.0' AS FLOAT)), (7, CAST('0.0' AS FLOAT))) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_z_dbl AS "
        "SELECT * FROM (VALUES (3, CAST('-0.0' AS DOUBLE)), (7, CAST('0.0' AS DOUBLE))) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_z_dec AS "
        "SELECT * FROM (VALUES (3, CAST(0.0 AS DECIMAL(3, 1))), (7, CAST(1.0 AS DECIMAL(3, 1)))) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_z_int AS SELECT * FROM (VALUES (3, 0), (7, 1)) AS v(x, y)"
    )
    if registered:
        for tbl in ("t_z_txt", "t_z_grp", "t_z_flt", "t_z_dbl", "t_z_dec", "t_z_int"):
            session.catalog.add_table(tbl, session.catalog.get_columns(tbl))

    def _assert_all(q, expected_rows, expected_schema, *, check_opt=True, sort_rows=False):
        df = session.sql(q, qualify=qualify)
        got_c = [tuple(r) for r in df.collect()]
        assert (sorted(got_c) if sort_rows else got_c) == expected_rows
        sqls = [df.sql(dialect="duckdb", optimize=False)]
        if check_opt and (SQLGLOT_VERSION < Version("30.24") or (registered and not qualify)):
            sqls.extend([df.sql(), df.sql(dialect="duckdb", optimize=True)])
        for sql in sqls:
            got = conn.execute(sql).fetchall()
            assert (sorted(got) if sort_rows else got) == expected_rows
            assert [
                (d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql}").fetchall()
            ] == expected_schema
        return df

    # Core finding B: quoted negative zero preserves sign on text keys for FLOAT, DOUBLE, CAST & TRY_CAST
    for expr in (
        "CAST('-0.0' AS FLOAT)",
        "CAST('-0.0' AS DOUBLE)",
        "TRY_CAST('-0.0' AS FLOAT)",
        "TRY_CAST('-0.0' AS DOUBLE)",
        "CAST('-0' AS FLOAT)",
        "CAST('-0.00' AS FLOAT)",
        "CAST('-0e0' AS FLOAT)",
        "CAST(-0.0e0 AS FLOAT)",
        "CAST(-0.0e0 AS DOUBLE)",
        "-0.0e0",
        "-0e0",
        "-CAST(0.0 AS FLOAT)",
        "-CAST(0.0 AS DOUBLE)",
        "CAST(-1.0e0 * 0.0e0 AS FLOAT)",
        "CAST(CAST('-0.0' AS FLOAT) AS DOUBLE)",
        "CAST(CAST('-0.0' AS DOUBLE) AS FLOAT)",
    ):
        _assert_all(
            f"SELECT * FROM t_z_txt PIVOT (MAX(x) FOR y IN ({expr} AS a))",
            [(3,)],
            [("a", "INTEGER")],
        )

    # Unquoted decimal -0.0 and integer -0 collapse to positive '0.0' (matching Spark)
    for expr in (
        "CAST(-0.0 AS FLOAT)",
        "CAST(-0.0 AS DOUBLE)",
        "CAST(-0 AS FLOAT)",
        "CAST(-1.0 * 0.0 AS FLOAT)",
    ):
        _assert_all(
            f"SELECT * FROM t_z_txt PIVOT (MAX(x) FOR y IN ({expr} AS a))",
            [(7,)],
            [("a", "INTEGER")],
        )

    # Side-by-side signed string labels in both orders (FLOAT & DOUBLE) + genuine text labels
    _assert_all(
        "SELECT * FROM t_z_txt PIVOT (MAX(x) FOR y IN (CAST('-0.0' AS FLOAT) AS neg, CAST('0.0' AS FLOAT) AS pos))",
        [(3, 7)],
        [("neg", "INTEGER"), ("pos", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_z_txt PIVOT (MAX(x) FOR y IN (CAST('0.0' AS FLOAT) AS pos, CAST('-0.0' AS FLOAT) AS neg))",
        [(7, 3)],
        [("pos", "INTEGER"), ("neg", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_z_txt PIVOT (MAX(x) FOR y IN (CAST('-0.0' AS DOUBLE) AS neg, CAST('0.0' AS DOUBLE) AS pos))",
        [(3, 7)],
        [("neg", "INTEGER"), ("pos", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_z_txt PIVOT (MAX(x) FOR y IN (CAST('0.0' AS DOUBLE) AS pos, CAST('-0.0' AS DOUBLE) AS neg))",
        [(7, 3)],
        [("pos", "INTEGER"), ("neg", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_z_txt PIVOT (MAX(x) FOR y IN ('-0.0' AS neg, '0.0' AS pos))",
        [(3, 7)],
        [("neg", "INTEGER"), ("pos", "INTEGER")],
    )

    # Unaliased names, explicit backtick projection, derived source & grouped COUNT/MAX
    df_uz = _assert_all(
        "SELECT * FROM t_z_txt PIVOT (MAX(x) FOR y IN (CAST('-0.0' AS FLOAT)))",
        [(3,)],
        [("-0.0", "INTEGER")],
    )
    if registered and (SQLGLOT_VERSION < Version("30.24") or not qualify):
        assert "`-0.0`" in df_uz.sql(dialect="spark", optimize=True)
    _assert_all(
        "SELECT `-0.0` AS v FROM t_z_txt PIVOT (MAX(x) FOR y IN (CAST('-0.0' AS FLOAT)))",
        [(3,)],
        [("v", "INTEGER")],
        check_opt=not (qualify and not registered),
    )
    _assert_all(
        "SELECT * FROM t_z_txt PIVOT (MAX(x) FOR y IN (-0.0e0))",
        [(3,)],
        [("-0.0", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM t_z_txt PIVOT (MAX(x) FOR y IN (-0.0))",
        [(7,)],
        [("0.0", "INTEGER")],
    )
    _assert_all(
        "SELECT * FROM (SELECT g, x, y FROM t_z_grp) s PIVOT ("
        "COUNT(x) AS n, MAX(x) AS m FOR y IN (CAST('-0.0' AS FLOAT) AS neg, CAST('0.0' AS FLOAT) AS pos))",
        [(1, 1, 3, 1, 7), (2, 1, 5, None, None)],
        [
            ("g", "INTEGER"),
            ("neg_n", "BIGINT"),
            ("neg_m", "INTEGER"),
            ("pos_n", "BIGINT"),
            ("pos_m", "INTEGER"),
        ],
        sort_rows=True,
    )

    # Numeric-key zero equivalence stays intact across FLOAT, DOUBLE, DECIMAL, and INT keys
    for tbl, expected in (
        ("t_z_flt", [(2, 7, 2, 7)]),
        ("t_z_dbl", [(2, 7, 2, 7)]),
        ("t_z_dec", [(1, 3, 1, 3)]),
        ("t_z_int", [(1, 3, 1, 3)]),
    ):
        _assert_all(
            f"SELECT * FROM {tbl} PIVOT ("
            "COUNT(x) AS n, MAX(x) AS m FOR y IN (CAST('-0.0' AS FLOAT) AS neg, CAST('0.0' AS FLOAT) AS pos))",
            expected,
            [("neg_n", "BIGINT"), ("neg_m", "INTEGER"), ("pos_n", "BIGINT"), ("pos_m", "INTEGER")],
        )

    # Late-bound table + native DuckDB input control
    if not qualify and not registered:
        conn.execute("DROP TABLE IF EXISTS t_z_late")
        df_late = session.sql(
            "SELECT * FROM t_z_late PIVOT (MAX(x) FOR y IN (CAST('-0.0' AS FLOAT) AS a))",
            qualify=False,
        )
        sql_late = df_late.sql(dialect="duckdb", optimize=False)
        conn.execute(
            "CREATE TABLE t_z_late AS SELECT * FROM (VALUES (3, '-0.0'), (7, '0.0')) AS v(x, y)"
        )
        assert conn.execute(sql_late).fetchall() == [(3,)]

        df_nat = session.sql(
            "SELECT * FROM t_z_txt PIVOT (MAX(x) FOR y IN (CAST('-0.0' AS FLOAT) AS a))",
            dialect="duckdb",
            qualify=False,
        )
        assert [tuple(r) for r in df_nat.collect()] == [(3,)]
