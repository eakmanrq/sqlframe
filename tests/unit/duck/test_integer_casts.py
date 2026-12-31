"""
The SQL of casts to whole numbers.

tests/integration/engines/duck/test_duckdb_integer_casts.py compares the values with PySpark.
"""

import duckdb
import pytest
from sqlglot import parse_one
from sqlglot.dialects import DuckDB

from sqlframe.duckdb import DuckDBSession
from sqlframe.duckdb import functions as F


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


@pytest.mark.parametrize("dialect", ["spark", "databricks", "bigquery", "postgres", "snowflake"])
def test_other_dialects_are_unchanged(session, dialect):
    df = session.createDataFrame([(1.5, [1.5])], "a double, l array<double>")
    df = df.select(F.col("a").cast("int").alias("a"), F.col("l").cast("array<int>").alias("l"))

    for optimize in (True, False):
        sql = df.sql(dialect=dialect, optimize=optimize)
        assert "TRUNC" not in sql and "TYPEOF" not in sql


@pytest.mark.parametrize("cast_kw", ["CAST", "TRY_CAST"])
@pytest.mark.parametrize("agg_fn", ["MAX", "MIN", "SUM"])
@pytest.mark.parametrize("source_kind", ["cte_decimal", "cte_double", "cte_int", "physical"])
def test_pivot_integer_cast_evaluates_aggregate_once(session, cast_kw, agg_fn, source_kind):
    if source_kind == "cte_decimal":
        query = (
            f"WITH t AS (SELECT 1.9 AS x, 9 AS y) "
            f"SELECT * FROM t PIVOT ({cast_kw}({agg_fn}(x) AS INT) FOR y IN (9 AS b))"
        )
    elif source_kind == "cte_double":
        query = (
            f"WITH t AS (SELECT 1.9D AS x, 9 AS y) "
            f"SELECT * FROM t PIVOT ({cast_kw}({agg_fn}(x) AS INT) FOR y IN (9 AS b))"
        )
    elif source_kind == "cte_int":
        query = (
            f"WITH t AS (SELECT 42 AS x, 9 AS y) "
            f"SELECT * FROM t PIVOT ({cast_kw}({agg_fn}(x) AS INT) FOR y IN (9 AS b))"
        )
    else:
        query = f"SELECT * FROM physical_t PIVOT ({cast_kw}({agg_fn}(x) AS INT) FOR y IN (9 AS b))"

    sql = session._to_sql(parse_one(query, read="spark"), quote_identifiers=False)
    assert sql.upper().count(f"{agg_fn}(") == 1, sql
    if source_kind == "cte_int":
        assert "TRUNC" not in sql.upper() and "TYPEOF" not in sql.upper(), sql


def test_pivot_integer_cast_with_adjacent_count_evaluates_aggregate_once(session):
    query = (
        "SELECT * FROM physical_t "
        "PIVOT (CAST(MAX(x) AS INT) AS m, COUNT(x) AS n FOR y IN (7 AS a, 9 AS b))"
    )
    sql = session._to_sql(parse_one(query, read="spark"), quote_identifiers=False)
    # Preserves native PIVOT with 1 aggregate per expression (never 5) and no synthetic _sqlframe_c
    assert "PIVOT(" in sql.upper() or "PIVOT (" in sql.upper(), sql
    assert sql.upper().count("MAX(") == 1, sql
    assert sql.upper().count("COUNT(") == 1, sql
    assert "_sqlframe_c" not in sql.lower(), sql


def test_pivot_integer_cast_declined_expression_never_emits_multiple_aggregates(session):
    from sqlframe.base.exceptions import UnsupportedOperationError

    # Genuine non-constant / volatile unaliased buckets cannot be lifted safely; must raise rather
    # than falling through and emitting 5 aggregates inside exp.Pivot.
    for query in (
        "SELECT * FROM physical_t PIVOT (CAST(MAX(x) AS INT) FOR y IN (my_opaque_fn(1)))",
        "SELECT * FROM physical_t PIVOT (TRY_CAST(SUM(x) AS INT) FOR y IN (NEXTVAL('sq')))",
    ):
        with pytest.raises(UnsupportedOperationError):
            session._to_sql(parse_one(query, read="spark"), quote_identifiers=False)


def test_pivot_integer_cast_keeps_filter_within_group_and_folds_bucket_cast(session):
    sql_flt = session._to_sql(
        parse_one(
            "SELECT * FROM physical_t PIVOT (CAST(MAX(x) FILTER (WHERE x < 4) AS INT) FOR y IN (9 AS b))",
            read="spark",
        ),
        quote_identifiers=False,
    )
    assert sql_flt.upper().count("MAX(") == 1, sql_flt
    assert "FILTER (WHERE" not in sql_flt.upper().split("PIVOT(")[0], sql_flt

    sql_wg = session._to_sql(
        parse_one(
            "SELECT * FROM physical_t PIVOT (CAST(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY x) AS INT) FOR y IN (9 AS b))",
            read="spark",
        ),
        quote_identifiers=False,
    )
    assert "PIVOT(" in sql_wg.upper(), sql_wg
    outer_before_pivot = sql_wg.upper().split("PIVOT(")[0]
    assert "WITHIN GROUP" not in outer_before_pivot, sql_wg
    assert "QUANTILE_CONT" in sql_wg.upper() or "APPROX_QUANTILE" in sql_wg.upper(), sql_wg

    sql_bin = session._to_sql(
        parse_one(
            "SELECT * FROM physical_t PIVOT (SUM(x) FOR y IN (CAST(9.8 AS INT) AS b))",
            read="spark",
        ),
        quote_identifiers=False,
    )
    assert "TRUNC(" not in sql_bin.upper(), sql_bin
    assert "CAST(9 AS INT)" in sql_bin.upper(), sql_bin

    # Nested FLOAT32 rounds 8.9999999 -> 9.0 before INT truncation; DOUBLE truncates to 8
    sql_f32 = session._to_sql(
        parse_one(
            "SELECT * FROM physical_t PIVOT (MAX(x) FOR y IN (CAST(CAST(8.9999999 AS FLOAT) AS INT) AS b))",
            read="spark",
        ),
        quote_identifiers=False,
    )
    assert "CAST(9 AS INT)" in sql_f32.upper(), sql_f32

    sql_f64 = session._to_sql(
        parse_one(
            "SELECT * FROM physical_t PIVOT (MAX(x) FOR y IN (CAST(CAST(8.9999999 AS DOUBLE) AS INT) AS b))",
            read="spark",
        ),
        quote_identifiers=False,
    )
    assert "CAST(8 AS INT)" in sql_f64.upper(), sql_f64

    # Deterministic ABS(-9) unaliased bucket lifts cleanly with single aggregate evaluation
    sql_abs = session._to_sql(
        parse_one(
            "SELECT * FROM physical_t PIVOT (CAST(MAX(x) AS INT) FOR y IN (ABS(-9)))",
            read="spark",
        ),
        quote_identifiers=False,
    )
    assert sql_abs.upper().count("MAX(") == 1, sql_abs
    assert 'AS "9"' in sql_abs or "AS 9" in sql_abs, sql_abs
