"""
Spark cuts off the fraction when it casts to a whole number, while DuckDB rounds.

The expected values come from PySpark 4.3.0.
"""

import typing as t

import pytest

from sqlframe.duckdb import DuckDBSession, Window
from sqlframe.duckdb import functions as F

pytest_plugins = ["tests.common_fixtures"]


def rows(session: DuckDBSession, df) -> t.List[t.Tuple]:
    """Collect a DataFrame, and check that its exported DuckDB SQL returns the same rows."""
    result = [tuple(row) for row in df.collect()]
    for optimize in (True, False):
        sql = df.sql(dialect="duckdb", optimize=optimize)
        assert session._conn.execute(sql).fetchall() == result, sql
    return result


@pytest.fixture(params=["known", "unknown"])
def stored(request, duckdb_session: DuckDBSession):
    """Return a DataFrame as it is, or as a table whose column types only DuckDB knows."""

    def store(df):
        if request.param == "known":
            return df
        df.write.saveAsTable("stored")
        return duckdb_session.table("stored")

    return store


def column(session: DuckDBSession, dtype: str, *values: t.Optional[str]):
    df = session.createDataFrame([(value,) for value in values], "a string")
    return df.select(F.col("a").cast(dtype).alias("a"))


@pytest.mark.parametrize("target", ["tinyint", "smallint", "int", "bigint", "long"])
@pytest.mark.parametrize("source", ["float", "double", "decimal(10,2)", "decimal(38,18)"])
def test_cast_cuts_off_the_fraction(duckdb_session: DuckDBSession, stored, source, target):
    df = stored(column(duckdb_session, source, "1.5", "-1.5", "2.5", "2.7", "-0.5", "3", None))

    result = df.select(F.col("a").cast(target).alias("a"))

    assert rows(duckdb_session, result) == [(1,), (-1,), (2,), (2,), (0,), (3,), (None,)]
    assert result.schema.fields[0].dataType.simpleString() == target.replace("long", "bigint")


@pytest.mark.parametrize(
    "value, source, target, expected",
    [
        ("127.9", "double", "tinyint", 127),
        ("-128.9", "double", "tinyint", -128),
        ("2147483647.9", "double", "int", 2147483647),
        ("-2147483648.9", "double", "int", -2147483648),
        ("9223372036854774784", "double", "bigint", 9223372036854774784),
        ("12345678901234567.9999999999", "decimal(38,10)", "bigint", 12345678901234567),
        ("9223372036854775807.99", "decimal(38,2)", "bigint", 9223372036854775807),
        ("-9223372036854775808.99", "decimal(38,2)", "bigint", -9223372036854775808),
        # Spark casts a long decimal to INT through a double, which can't tell this from 3
        ("2.999999999999999997", "decimal(38,18)", "int", 3),
        ("2.999999999999999997", "decimal(38,18)", "bigint", 2),
        ("-0.99999999999999999999", "decimal(38,20)", "bigint", 0),
        # A double can't hold these
        ("9007199254740993", "bigint", "bigint", 9007199254740993),
        ("9007199254740993", "decimal(38,0)", "bigint", 9007199254740993),
        ("9007199254740993", "string", "bigint", 9007199254740993),
        ("7", "string", "int", 7),
        (" -7 ", "string", "bigint", -7),
        ("true", "boolean", "int", 1),
        ("false", "boolean", "bigint", 0),
    ],
)
def test_cast_is_exact(duckdb_session: DuckDBSession, stored, value, source, target, expected):
    df = stored(column(duckdb_session, source, value, None))

    result = df.select(F.col("a").cast(target).alias("a"))

    assert rows(duckdb_session, result) == [(expected,), (None,)]


@pytest.mark.parametrize("sql", ["CAST(a AS INT)", "int(a)", "a::int", "TRY_CAST(a AS LONG)"])
def test_cast_in_sql_text(duckdb_session: DuckDBSession, stored, sql):
    df = stored(column(duckdb_session, "double", "1.5", "-1.5", "2.7", None))
    df.createOrReplaceTempView("v")

    for result, expected in [
        (df.select(F.expr(sql).alias("a")), [(1,), (-1,), (2,), (None,)]),
        (duckdb_session.sql(f"SELECT {sql} AS a FROM v"), [(1,), (-1,), (2,), (None,)]),
        (duckdb_session.sql(f"SELECT (SELECT MAX({sql}) FROM v) AS a"), [(2,)]),
    ]:
        assert rows(duckdb_session, result) == expected


def test_cast_of_a_subquery(duckdb_session: DuckDBSession, stored):
    df = duckdb_session.createDataFrame([(1.5, [2.7])], "a double, l array<double>")
    stored(df).createOrReplaceTempView("v")

    result = duckdb_session.sql(
        "SELECT CAST((SELECT MAX(a) FROM v) AS INT) AS a,"
        " CAST(COALESCE((SELECT MAX(a) FROM v), 0) + a AS BIGINT) AS b,"
        " CAST((SELECT COUNT(*) FROM v) AS INT) AS c FROM v"
    )

    assert rows(duckdb_session, result) == [(1, 3, 1)]


def test_cast_of_literals(duckdb_session: DuckDBSession):
    df = duckdb_session.sql(
        "SELECT CAST(1.5 AS INT) AS a, CAST(-2.7D AS BIGINT) AS b, CAST(1e2 AS INT) AS c,"
        " CAST(CAST(2.5 AS INT) + 0.5 AS INT) AS d"
    )

    assert rows(duckdb_session, df) == [(1, -2, 100, 2)]


@pytest.mark.parametrize("source", ["float", "double", "decimal(38,10)", "string", "bigint"])
def test_cast_of_lists(duckdb_session: DuckDBSession, stored, source):
    numbers = ["1", "-2", None] if source in ("string", "bigint") else ["1.5", "-2.7", None]
    df = duckdb_session.createDataFrame([(numbers,), ([],), (None,)], "a array<string>")
    df = stored(df.select(F.col("a").cast(f"array<{source}>").alias("a")))

    result = df.select(F.col("a").cast("array<int>").alias("a"))

    assert rows(duckdb_session, result) == [([1, -2, None],), ([],), (None,)]


def test_cast_of_nested_lists(duckdb_session: DuckDBSession, stored):
    df = duckdb_session.createDataFrame([([[1.5, None], [], None],)], "a array<array<double>>")

    result = stored(df).select(F.col("a").cast("array<array<int>>").alias("a"))

    assert rows(duckdb_session, result) == [([[1, None], [], None],)]


def test_cast_of_expressions(duckdb_session: DuckDBSession, stored):
    df = duckdb_session.createDataFrame(
        [(1.9, 3, "1.9", [2.5])], "a double, i int, t string, l array<double>"
    )
    df = stored(df.select("*", F.struct("a").alias("s"), F.create_map(F.lit("k"), "a").alias("m")))
    a, i = F.col("a"), F.col("i")
    cases = [
        (F.array(F.lit(1.5))[0], 1),
        (a + i, 4),
        (i / 2, 1),
        (i * 1.5, 4),
        (-a, -1),
        (F.round("a"), 2),
        (F.round("a", 1), 1),
        (F.sqrt(i), 1),
        (F.coalesce("a", F.lit(0)), 1),
        (F.when(i > 1, a).otherwise(0), 1),
        (F.greatest("a", "i") + a, 4),
        (F.element_at("l", 1), 2),
        (F.col("l")[0], 2),
        (F.col("s.a"), 1),
        (F.col("m")["k"], 1),
        (F.col("t").cast("double"), 1),
        (a.cast("int") + F.lit(0.9), 1),
        (F.element_at(F.array(F.element_at("l", 1).cast("int") + F.lit(0.9)), 1), 2),
    ]

    result = df.select(*[value.cast("int").alias(f"c{n}") for n, (value, _) in enumerate(cases)])

    assert rows(duckdb_session, result) == [tuple(expected for _, expected in cases)]


def test_cast_in_every_clause(duckdb_session: DuckDBSession, stored):
    df = duckdb_session.createDataFrame(
        [(1.5, 1), (1.2, 2), (2.7, 3), (None, 4)], "a double, i int"
    )
    df = stored(df)
    names = duckdb_session.createDataFrame([(1, "one"), (2, "two")], "k int, name string")
    a = F.col("a").cast("int")
    total = F.sum(a).over(Window.partitionBy("i"))

    for result, expected in [
        (df.where(a == 1).select("i"), [(1,), (2,)]),
        (df.agg(F.sum(a), F.max(a), F.countDistinct(a)), [(4, 2, 2)]),
        (df.groupBy(a.alias("a")).count().orderBy("a"), [(None, 1), (1, 2), (2, 1)]),
        (df.orderBy(a.desc(), "i").select("i"), [(3,), (1,), (2,), (4,)]),
        (df.select("i", total.alias("n")).orderBy("i"), [(1, 1), (2, 1), (3, 2), (4, None)]),
        (
            df.join(names, a == names.k).select("i", "name").orderBy("i"),
            [(1, "one"), (2, "one"), (3, "two")],
        ),
    ]:
        assert rows(duckdb_session, result) == expected


def test_equal_casts_stay_equal(duckdb_session: DuckDBSession, stored):
    stored(column(duckdb_session, "double", "1.5", "1.2", "2.7")).createOrReplaceTempView("v")

    # DuckDB rejects these when the casts of a query are no longer the same
    grouped = duckdb_session.sql(
        "SELECT CAST(a AS INT) AS a, COUNT(*) AS n FROM v"
        " GROUP BY CAST(a AS INT) HAVING CAST(a AS INT) > 0"
    )
    distinct = duckdb_session.sql(
        "SELECT DISTINCT CAST(a AS INT) AS a FROM v ORDER BY CAST(a AS INT)"
    )
    ranked = duckdb_session.sql("SELECT RANK() OVER (ORDER BY CAST(a AS INT)) AS a FROM v")

    assert rows(duckdb_session, grouped.orderBy("a")) == [(1, 2), (2, 1)]
    assert rows(duckdb_session, distinct.orderBy("a")) == [(1,), (2,)]
    assert rows(duckdb_session, ranked.orderBy("a")) == [(1,), (1,), (3,)]


def test_cast_of_a_replaced_column(duckdb_session: DuckDBSession, stored):
    df = stored(duckdb_session.createDataFrame([(7.5, "7")], "a double, t string"))
    a = F.col("a").cast("int").alias("a")

    assert rows(duckdb_session, df.select(a)) == [(7,)]
    assert rows(duckdb_session, df.withColumn("a", F.col("t")).select(a)) == [(7,)]
    assert rows(duckdb_session, df.select(F.col("t").alias("a")).select(a)) == [(7,)]
    union = df.select(F.lit(3).alias("a")).union(df.select("a"))
    assert rows(duckdb_session, union.select(a)) == [(3,), (7,)]


def test_cast_in_a_lambda(duckdb_session: DuckDBSession, stored):
    # The parameter has the same name as a column of another type
    df = stored(duckdb_session.createDataFrame([([1.5, -2.7], "7")], "a array<double>, x string"))

    result = df.select(F.transform("a", lambda x: x.cast("int")).alias("a"))

    assert [row.a for row in result.collect()] == [[1, -2]]


def test_functions_that_cast_to_a_whole_number(duckdb_session: DuckDBSession):
    times = ["2020-01-01 00:00:01.1", "2020-01-01 00:00:01.9", "1969-12-31 23:59:58.1", None]
    df = duckdb_session.createDataFrame([(time,) for time in times], "s string")
    df = df.withColumn("t", F.col("s").cast("timestamp"))

    for seconds in (F.unix_timestamp("t"), F.to_unix_timestamp("t")):
        assert rows(duckdb_session, df.select(seconds.alias("t"))) == [
            (1577836801,),
            (1577836801,),
            (-1,),
            (None,),
        ]
    assert rows(duckdb_session, duckdb_session.range(1).select(F.factorial(F.lit(5.7)))) == [(120,)]


def test_cast_in_an_update(duckdb_session: DuckDBSession):
    duckdb_session._conn.execute("CREATE TABLE target AS SELECT 1.5::DOUBLE AS a, 0 AS i")
    table = duckdb_session.table("target")

    table.update(set_={"i": table["i"] + 1}, where=table["a"].cast("int") == 1).execute()

    assert duckdb_session._conn.execute("SELECT * FROM target").fetchall() == [(1.5, 1)]


def test_sql_of_another_dialect_keeps_its_rounding(duckdb_session: DuckDBSession):
    query = "SELECT CAST(1.5 AS INT) AS a"
    df = duckdb_session.sql(query, dialect="duckdb")

    assert rows(duckdb_session, df) == [(2,)]
    assert rows(duckdb_session, df.select((F.col("a") + 0.5).cast("int").alias("a"))) == [(2,)]
    # The same text means something else in Spark
    assert rows(duckdb_session, df.union(duckdb_session.sql(query))) == [(2,), (1,)]


def test_cast_with_the_duckdb_input_dialect():
    session = DuckDBSession.builder.config("sqlframe.input.dialect", "duckdb").getOrCreate()
    df = session.createDataFrame([(1.5,)], ["a"])

    # The input dialect decides what SQL text means, but not what the methods of PySpark do
    assert rows(session, df.select(F.expr("CAST(a AS INT)").alias("a"))) == [(2,)]
    assert rows(session, session.sql("SELECT CAST(1.5 AS INT) AS a")) == [(2,)]
    assert rows(session, session.sql("SELECT CAST(1.5 AS INT) AS a", dialect="spark")) == [(1,)]
    assert rows(session, df.select(F.col("a").cast("int").alias("a"))) == [(1,)]
