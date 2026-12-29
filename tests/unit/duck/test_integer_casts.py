"""
The SQL of casts to whole numbers.

tests/integration/engines/duck/test_duckdb_integer_casts.py compares the values with PySpark.
"""

import duckdb
import pytest
import sqlglot
from packaging.version import Version
from sqlglot import exp, parse_one
from sqlglot.dialects import DuckDB
from sqlglot.errors import OptimizeError

from sqlframe.duckdb import DuckDBSession
from sqlframe.duckdb import functions as F

SQLGLOT_VERSION = Version(sqlglot.__version__)  # type: ignore


@pytest.fixture
def session():
    return DuckDBSession()


def cast_sql(session, value, target="INT"):
    """The SQL of a cast, before and after SQLFrame's own changes."""
    expression = parse_one(
        f"SELECT CAST({value} AS {target}) AS x FROM ("
        " SELECT CAST(a AS INT) AS i, CAST(a AS STRING) AS s, CAST(a AS DOUBLE) AS d,"
        " CAST(a AS DECIMAL(20, 5)) AS n, CAST(a AS ARRAY<DOUBLE>) AS l, a AS u FROM t) AS v",
        read="spark",
    )
    original = expression.copy()
    sql = session._to_sql(expression, quote_identifiers=False)

    assert expression == original
    return [query.split(" AS x FROM ")[0][7:] for query in (original.sql(dialect="duckdb"), sql)]


@pytest.mark.parametrize(
    "value",
    [
        "7",
        "'7'",
        "NULL",
        "i",
        "s",
        "i > 1.5",
        "-(i + 1) * 2",
        "COALESCE(i, 0)",
        "CASE WHEN d > 1 THEN i ELSE 0 END",
        "COUNT(d)",
        "SUM(i)",
        "MAX(i) OVER (PARTITION BY d)",
        "ROW_NUMBER() OVER (ORDER BY d)",
        "LENGTH(s)",
        "CAST(d AS DATE)",
        "CONCAT(s, '1')",
    ],
)
def test_cast_without_a_fraction_is_unchanged(session, value):
    before, after = cast_sql(session, value)

    assert after == before


@pytest.mark.parametrize(
    "value, target, expected",
    [
        ("d", "INT", "TRY_CAST(TRUNC(d) AS INT)"),
        ("d", "BIGINT", "TRY_CAST(TRUNC(d) AS BIGINT)"),
        ("n", "BIGINT", "TRY_CAST(TRUNC(n) AS BIGINT)"),
        # Spark casts a decimal to anything smaller than BIGINT through a double
        ("n", "INT", "TRY_CAST(TRUNC(CAST(CAST(n AS TEXT) AS DOUBLE)) AS INT)"),
        ("SQRT(i)", "INT", "TRY_CAST(TRUNC(SQRT(i)) AS INT)"),
        ("l", "ARRAY<INT>", "[TRY_CAST(TRUNC(e) AS INT) FOR e IN l]"),
        ("(SELECT SQRT(2))", "INT", "TRY_CAST(TRUNC((SELECT SQRT(2))) AS INT)"),
        (
            "(SELECT ARRAY(SQRT(2)))",
            "ARRAY<INT>",
            "[TRY_CAST(TRUNC(e) AS INT) FOR e IN (SELECT [SQRT(2)])]",
        ),
        ("d", "STRING", "TRY_CAST(d AS TEXT)"),
        ("d", "DECIMAL(10, 0)", "TRY_CAST(d AS DECIMAL(10, 0))"),
    ],
)
def test_cast_of_a_known_type(session, value, target, expected):
    assert cast_sql(session, value, target)[1] == expected


def test_cast_of_an_unknown_type(session):
    # Only DuckDB knows the types of a table
    session._conn.execute(
        "CREATE TABLE t AS SELECT 1.5::DOUBLE AS d, -2.7::DECIMAL(9, 2) AS n, '7' AS s, TRUE AS b,"
        " 9007199254740993 AS i, 0.75::DECIMAL(2, 2) AS f, [1.5, NULL] AS l"
    )
    session.table("t").createOrReplaceTempView("v")
    df = session.sql(
        "SELECT CAST(d AS INT) AS d, CAST(n AS INT) AS n, CAST(s AS INT) AS s, CAST(b AS INT) AS b,"
        " CAST(i AS BIGINT) AS i, CAST(f AS BIGINT) AS f, CAST(l AS ARRAY<INT>) AS l,"
        " CAST(SIGN(CAST(d AS INT)) AS INT) AS nested,"
        " CAST((SELECT MAX(d) FROM v) AS INT) AS subquery,"
        " CAST(SIGN(CAST((SELECT MAX(d) FROM v) AS INT)) AS INT) AS nested_subquery FROM v"
    )
    expected = (1, -2, 7, 1, 9007199254740993, 0, [1, None], 1, 1, 1)

    assert tuple(df.collect()[0]) == expected
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [expected]


def test_casts_of_subqueries_next_to_a_lambda(session):
    # With SQLGlot 30.2 and DuckDB 2, SQLFrame parses the exported SQL again to write the lambda
    df = session.sql(
        "SELECT TRANSFORM(ARRAY(1), x -> x + 1) AS a, CAST((SELECT 1.9D) AS INT) AS b,"
        " CAST(SIGN((SELECT 1.9D)) * 1.9D AS INT) AS c,"
        " CAST((SELECT ARRAY(1.9D)) AS ARRAY<INT>) AS d"
    )

    assert tuple(df.collect()[0]) == ([2], 1, 1, [1])
    for optimize in (True, False):
        sql = df.sql(dialect=DuckDB(version=duckdb.__version__), optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [([2], 1, 1, [1])]


@pytest.mark.parametrize("target", ["INT", "BIGINT", "ARRAY<INT>"])
@pytest.mark.parametrize(
    "value, mentions",
    [
        # DuckDB runs these once, even if they are mentioned for every type that they could have
        ("seed", 5),
        ("SUM(seed)", 5),
        # But it can run these for every mention
        ("(SELECT seed)", 1),
        ("(SELECT MAX(seed) FROM u)", 1),
        ("(SELECT MAX(seed) FROM u WHERE u.k = t.k)", 1),
        ("SUM(seed) OVER (PARTITION BY k)", 1),
        ("EXPLODE(seed)", 1),
        ("MACRO_WITH_A_WINDOW(seed)", 1),
    ],
)
def test_sql_stays_short_when_casts_are_nested(session, value, mentions, target):
    for _ in range(5):
        value = f"CAST(SIGN({value}) AS {target})"

    sql = session._to_sql(parse_one(f"SELECT {value} AS a FROM t", read="spark"))

    assert sql.count("seed") == mentions
    assert len(sql) < 5 * 600


@pytest.mark.parametrize(
    "value, mentions",
    [("i", 5), ("SUM(i)", 5), ("CAST(i AS INT)", 1), ("SUM(i) OVER ()", 1), ("EXPLODE(i) + 1", 1)],
)
def test_cast_of_an_alias(session, value, mentions):
    # DuckDB puts the value in the place of an alias, for every mention
    query = (
        f"SELECT {value} AS v, v + 1 AS alias, CAST(alias AS INT) AS a FROM t"
        " ORDER BY CAST(alias AS INT)"
    )

    sql = session._to_sql(parse_one(query, read="spark"))

    assert sql.count("alias") == 1 + 2 * mentions


def test_cast_of_a_column_that_is_also_an_alias(session):
    # The value of the alias shows that there is a column too, which DuckDB prefers
    sql = session._to_sql(parse_one("SELECT CAST(c AS INT) AS c, CAST(c AS INT) AS d FROM t"))
    assert "LIST_PACK" not in sql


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
    assert session._conn.execute(df.sql(dialect="duckdb", optimize=False)).fetchall() == [(7, 9)]
    is_old = SQLGLOT_VERSION < Version("30.33")
    if is_old and "(y, x)" in table and source == "view" and not qualify:
        pytest.skip("SQLGlot can't merge these queries")
    assert session._conn.execute(df.sql(dialect="duckdb")).fetchall() == [(7, 9)]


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
@pytest.mark.parametrize("source", ["cte", "view"])
@pytest.mark.parametrize(
    "table, name", [("src", "src"), ("src AS p", "p"), ("src AS src(z, y, x)", "src")]
)
def test_filter_next_to_a_pivot(session, table, name, source, qualify):
    query = f"SELECT n FROM {table} PIVOT (SUM(x) FOR y IN (9 AS n)) WHERE {name}.z = 1"
    if source == "view":
        session.sql("SELECT 1 AS z, 7 AS x, 9 AS y").createOrReplaceTempView("src")
    elif name == "p" and qualify and SQLGLOT_VERSION < Version("30.24"):
        pytest.skip("SQLGlot can't qualify a pivoted CTE with another name")
    else:
        query = f"WITH src AS (SELECT 1 AS z, 7 AS x, 9 AS y) {query}"

    df = session.sql(query, qualify=qualify)

    # Spark finds this column, but DuckDB only if SQLGlot moves the filter to the source
    if not qualify:
        spark = parse_one(df.sql(dialect="spark", optimize=False), read="spark")
        names = {node.alias_or_name for node in spark.find_all(exp.Table, exp.Subquery)}
        assert {column.table for column in spark.find_all(exp.Column)} <= {"", *names}
    if "(" not in table:
        assert session._conn.execute(df.sql(dialect="duckdb")).fetchall() == [(7,)]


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


def test_star_of_a_pivoted_view_in_an_unqualified_query(session):
    session.sql("SELECT 7 AS x, 1 AS z").createOrReplaceTempView("a")

    df = session.sql("SELECT a.* FROM a PIVOT (SUM(x) FOR z IN (1 AS n))", qualify=False)

    # Spark and DuckDB don't agree on the columns of this star
    with pytest.raises(duckdb.BinderException):
        df.collect()
    with pytest.raises(OptimizeError):
        df.sql()


@pytest.mark.parametrize("source", ["cte", "view"])
@pytest.mark.parametrize(
    "query, expected",
    [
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
def test_columns_next_to_the_star_of_an_unknown_table(session, qualify):
    session._conn.execute("CREATE TABLE o AS SELECT 5 AS y")
    session.sql("SELECT 7 AS x, 9 AS z").createOrReplaceTempView("a")
    query = "SELECT p.n, o.* FROM a AS q PIVOT (SUM(x) FOR z IN (9 AS n)) AS p CROSS JOIN o"

    df = session.sql(query, qualify=qualify)

    assert df.collect() == [(7, 5)]
    # Newer versions of SQLGlot can't optimize this
    for optimize in {False, SQLGLOT_VERSION < Version("30.21")}:
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == [(7, 5)]


def test_outer_table_in_a_database_with_the_name_of_a_view(session):
    session._conn.execute("CREATE SCHEMA a")
    session._conn.execute("CREATE TABLE a.t AS SELECT 7 AS s")
    session.sql("SELECT 1 AS t").createOrReplaceTempView("a")
    query = "SELECT s FROM a.t WHERE EXISTS (SELECT 1 FROM a WHERE a.t.s = 7)"

    # SQLGlot can't optimize this
    assert session.sql(query, qualify=False).collect() == [(7,)]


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


@pytest.mark.parametrize("dialect", ["spark", "databricks", "bigquery", "postgres", "snowflake"])
def test_other_dialects_are_unchanged(session, dialect):
    df = session.createDataFrame([(1.5, [1.5])], "a double, l array<double>")
    df = df.select(F.col("a").cast("int").alias("a"), F.col("l").cast("array<int>").alias("l"))

    for optimize in (True, False):
        sql = df.sql(dialect=dialect, optimize=optimize)
        assert "TRUNC" not in sql and "TYPEOF" not in sql
