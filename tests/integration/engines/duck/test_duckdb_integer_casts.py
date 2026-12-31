"""
Spark cuts off the fraction when it casts to a whole number, while DuckDB rounds.

The expected values come from PySpark 4.3.0.
"""

import typing as t

import pytest
import sqlglot
from packaging.version import Version

from sqlframe.duckdb import DuckDBSession, Window
from sqlframe.duckdb import functions as F

SQLGLOT_VERSION = Version(sqlglot.__version__)  # type: ignore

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


@pytest.mark.parametrize("target", ["tinyint", "smallint", "int", "bigint"])
def test_cast_of_a_decimal_next_to_a_whole_number(duckdb_session: DuckDBSession, stored, target):
    values = ["64.999999999999992896", "0.999999999999999944"]
    values += [f"-{value}" for value in values]
    # Spark casts to BIGINT exactly, and to the smaller types through the nearest double
    expected = [64, 0, -64, 0] if target == "bigint" else [65, 0, -65, 0]
    df = stored(column(duckdb_session, "decimal(38,18)", *values))
    df.createOrReplaceTempView("v")

    for result in (
        df.select(F.col("a").cast(target).alias("a")),
        duckdb_session.sql(f"SELECT TRY_CAST(a AS {target}) AS a FROM v"),
    ):
        assert rows(duckdb_session, result) == [(value,) for value in expected]
    lists = df.select(F.array("a").alias("a")).select(F.col("a").cast(f"array<{target}>"))
    assert rows(duckdb_session, lists) == [([value],) for value in expected]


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


@pytest.mark.parametrize(
    "value, expected",
    [
        ("(SELECT 1.9D)", [1, 1]),
        ("(SELECT MIN(a) FROM v)", [-1, -1]),
        ("(SELECT SUM(w.a) FROM v AS w WHERE w.i = v.i)", [1, -1]),
        ("SUM(a) OVER (PARTITION BY i)", [1, -1]),
    ],
)
def test_nested_casts(duckdb_session: DuckDBSession, stored, value, expected):
    df = duckdb_session.createDataFrame([(1.9, 1), (-2.9, 2)], "a double, i int")
    stored(df).createOrReplaceTempView("v")
    for _ in range(5):
        value = f"CAST(SIGN({value}) * 1.9D AS INT)"

    result = duckdb_session.sql(f"SELECT i, {value} AS a FROM v").orderBy("i").select("a")

    assert rows(duckdb_session, result) == [(number,) for number in expected]


@pytest.mark.parametrize("target", ["INT", "BIGINT"])
@pytest.mark.parametrize(
    "value, expected",
    [
        ("NEXTVAL('calls')", [1, 2, 3]),
        ("SUM(NEXTVAL('calls'))", [6]),
        ("SUM(NEXTVAL('calls')) OVER ()", [6, 6, 6]),
        ("SUM(NEXTVAL('calls')) OVER (ORDER BY i)", [1, 3, 6]),
        ("(SELECT SUM(NEXTVAL('calls')) FROM VALUES (1), (2), (3))", [6, 6, 6]),
        ("EXPLODE(ARRAY(NEXTVAL('calls')))", [1, 2, 3]),
        ("WINDOW_SUM(NEXTVAL('calls'))", [6, 6, 6]),
    ],
)
def test_cast_runs_its_input_once(duckdb_session: DuckDBSession, value, target, expected):
    df = duckdb_session.sql(
        f"SELECT CAST({value} AS {target}) AS a FROM VALUES (1), (2), (3) AS v(i)"
    )
    run = duckdb_session._conn.execute
    run("CREATE MACRO window_sum(x) AS SUM(x) OVER ()")

    for result in (
        df.collect,
        lambda: run(df.sql(dialect="duckdb", optimize=True)).fetchall(),
        lambda: run(df.sql(dialect="duckdb", optimize=False)).fetchall(),
    ):
        run("CREATE OR REPLACE SEQUENCE calls")
        assert [row[0] for row in result()] == expected
        assert run("SELECT CURRVAL('calls')").fetchone() == (3,)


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


def test_cast_of_a_list_from_a_subquery(duckdb_session: DuckDBSession, stored):
    df = duckdb_session.createDataFrame([(1.9, 1), (-2.9, 2)], "a double, i int")
    stored(df).createOrReplaceTempView("v")

    result = duckdb_session.sql(
        "SELECT i, CAST((SELECT ARRAY(1.9D, -2.9D)) AS ARRAY<INT>) AS a,"
        " CAST(ARRAY((SELECT MIN(a) FROM v)) AS ARRAY<INT>) AS b,"
        " CAST((SELECT COLLECT_LIST(w.a) FROM v AS w WHERE w.i = v.i) AS ARRAY<BIGINT>) AS c FROM v"
    )

    assert rows(duckdb_session, result.orderBy("i")) == [
        (1, [1, -2], [-2], [1]),
        (2, [1, -2], [-2], [-2]),
    ]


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


@pytest.mark.parametrize(
    "target, wider",
    [("tinyint", "int"), ("smallint", "int"), ("int", "bigint"), ("bigint", "hugeint")],
)
def test_recast_keeps_the_rounding_of_duckdb(target, wider):
    session = DuckDBSession.builder.config("sqlframe.input.dialect", "duckdb").getOrCreate()
    df = session.createDataFrame([(1.9,), (-1.9,)], "a double")
    natives = [F.expr(f"CAST(a AS {target})"), F.expr(f"TRY_CAST(a AS {target})")]
    spark = F.col("a").cast(target)

    def recasts(value, suffix=""):
        same = value.cast(target + suffix)
        return [value, same, same.cast(target + suffix), value.cast(wider + suffix), value]

    values = [value for native in natives for value in recasts(native)] + recasts(spark)
    lists = recasts(F.expr(f"CAST([a] AS {target}[])"), "[]")
    lists += recasts(F.array("a").cast(f"{target}[]"), "[]")

    for columns, expected in [
        (values, [(2,) * 10 + (1,) * 5, (-2,) * 10 + (-1,) * 5]),
        (lists, [([2],) * 5 + ([1],) * 5, ([-2],) * 5 + ([-1],) * 5]),
    ]:
        result = df.select(*[value.alias(f"c{n}") for n, value in enumerate(columns)])
        assert rows(session, result) == expected


def test_only_the_casts_of_a_reader_keep_the_rounding_of_duckdb(
    duckdb_session: DuckDBSession, tmp_path
):
    df = duckdb_session.createDataFrame([(1.9,)], "a double")
    df.write.parquet(str(tmp_path / "a.parquet"))
    df.createOrReplaceTempView("v")

    read = duckdb_session.read.load(str(tmp_path / "a.parquet"), format="parquet", schema="a int")
    query = duckdb_session.sql(
        "SELECT CAST(_sqlframe_source.a AS INT) AS a FROM v AS _sqlframe_source"
    )

    assert rows(duckdb_session, read) == [(2,)]
    assert rows(duckdb_session, query) == [(1,)]


def test_reader_and_query_of_the_same_file(duckdb_session: DuckDBSession, tmp_path):
    path = str(tmp_path / "a.parquet")
    duckdb_session.createDataFrame([(1.9,)], "a double").write.parquet(path)

    def read():
        return duckdb_session.read.load(path, format="parquet", schema="a int")

    reader = read()
    query = duckdb_session.sql(
        "SELECT CAST(_sqlframe_source.a AS INT) AS a"
        f" FROM read_parquet(['{path}']) AS _sqlframe_source"
    )
    assert reader.sql() == query.sql()  # So only the rounding tells them apart
    assert rows(duckdb_session, reader) == [(2,)]
    assert rows(duckdb_session, query) == [(1,)]

    for first, second in ((reader, query), (query, reader)):
        assert rows(duckdb_session, first.union(second).orderBy("a")) == [(1,), (2,)]
    labeled = [
        df.select(F.lit(label).alias("label"), "a")
        for label, df in (("reader", reader), ("query", query))
    ]
    for first, second in (labeled, reversed(labeled)):
        union = first.union(second).orderBy("label")
        assert rows(duckdb_session, union) == [("query", 1), ("reader", 2)]

    reader.createOrReplaceTempView("r")
    query.createOrReplaceTempView("q")
    for sources in ("r CROSS JOIN q", "q CROSS JOIN r"):
        df = duckdb_session.sql(f"SELECT r.a AS r, q.a AS q FROM {sources}")
        assert rows(duckdb_session, df) == [(2, 1)]

    # The SQL has the file of a reader only once, even if the reader is used twice
    read().createOrReplaceTempView("again")
    df = duckdb_session.sql("SELECT r.a AS r, again.a AS again FROM r CROSS JOIN again")
    assert rows(duckdb_session, df) == [(2, 2)]
    assert df.sql(optimize=False).count(path) == 1


@pytest.mark.parametrize("cast", ["CAST", "TRY_CAST"])
@pytest.mark.parametrize("value, native, spark", [("1.9", 2, 1), ("-1.9", -2, -1)])
@pytest.mark.parametrize(
    "names, other_names",
    [
        (("src", "dep"), ("src", "dep")),
        (("a", "b"), ("a", "b")),  # These are also the names of the columns
        (("src", "dep"), ("other_src", "other_dep")),
    ],
)
def test_queries_with_the_same_cte_names(
    duckdb_session: DuckDBSession, cast, value, native, spark, names, other_names
):
    def query(src, dep):
        return (
            f"WITH {src} AS (SELECT {cast}({value} AS INT) AS a),"
            f" {dep} AS (SELECT {src}.a * 10 AS a FROM {src})"
            f" SELECT {src}.a, {dep}.a AS b FROM {src} CROSS JOIN {dep}"
        )

    n = duckdb_session.sql(query(*names), dialect="duckdb")
    s = duckdb_session.sql(query(*other_names), dialect="spark")
    n.createOrReplaceTempView("n")
    s.createOrReplaceTempView("s")

    for sources in ("n CROSS JOIN s", "s CROSS JOIN n"):
        df = duckdb_session.sql(f"SELECT n.a AS a, n.b AS b, s.a AS c, s.b AS d FROM {sources}")
        assert rows(duckdb_session, df) == [(native, native * 10, spark, spark * 10)]
    for union in (n.union(s), s.union(n)):
        expected = sorted([(native, native * 10), (spark, spark * 10)])
        assert rows(duckdb_session, union.orderBy("a")) == expected


def test_queries_with_a_cte_named_like_their_table(duckdb_session: DuckDBSession):
    duckdb_session._conn.execute("CREATE TABLE t AS SELECT 1.9::DOUBLE AS a")
    query = "WITH t AS (SELECT CAST(t.a AS INT) AS a FROM t) SELECT t.a FROM t"
    n = duckdb_session.sql(query, dialect="duckdb")
    s = duckdb_session.sql(query)
    n.createOrReplaceTempView("n")
    s.createOrReplaceTempView("s")

    for union in (n.union(s), s.union(n)):
        assert rows(duckdb_session, union.orderBy("a")) == [(1,), (2,)]
    for sources in ("n, s, t", "t, s, n"):
        df = duckdb_session.sql(f"SELECT n.a AS n, s.a AS s, t.a AS t FROM {sources}")
        assert rows(duckdb_session, df) == [(2, 1, 1.9)]
    # The name of the CTE can still be used
    assert rows(duckdb_session, s.where("t.a = 1").select("t.a")) == [(1,)]


def test_hint_with_the_name_of_a_cte(duckdb_session: DuckDBSession):
    duckdb_session._conn.execute("CREATE TABLE t AS SELECT 1 AS a")
    query = (
        "WITH c AS (SELECT t.a FROM t) SELECT /*+ BROADCAST(c) */ c.a FROM t JOIN c ON c.a = t.a"
    )
    sql = duckdb_session.sql(query).sql(dialect="spark")
    assert "BROADCAST(`t_2`)" in sql and "JOIN `t` AS `t_2`" in sql


def test_pivot_of_a_cte(duckdb_session: DuckDBSession):
    select = "SELECT 'a' AS k, CAST(1.9 AS INT) AS x"
    duckdb_session.sql(select).createOrReplaceTempView("v")
    for query in (f"WITH c AS ({select}) SELECT * FROM c", "SELECT * FROM v"):
        df = duckdb_session.sql(f"{query} PIVOT (SUM(x) FOR k IN ('a'))")
        assert rows(duckdb_session, df) == [(1,)]


@pytest.mark.parametrize("source", ["cte", "view"])
@pytest.mark.parametrize(
    "table, query, expected",
    [
        (
            "SELECT r.g, r.x, r.y FROM VALUES (1, 7, 9), (2, 9, 7) AS r(g, x, y)",
            "SELECT g, CAST(a / 5 AS INT) AS v FROM t AS p "
            "PIVOT (SUM(x) FOR y IN (7 AS a, 9 AS b)) ORDER BY g",
            [(1, None), (2, 1)],
        ),
        ("SELECT STRUCT(1.9D AS z) AS s", "SELECT CAST(t.s.z AS INT) AS y FROM t", [(1,)]),
    ],
)
def test_cast_in_an_unqualified_query(
    duckdb_session: DuckDBSession, table, query, expected, source
):
    if source == "view":
        duckdb_session.sql(table).createOrReplaceTempView("t")
    else:
        query = f"WITH t AS ({table}) {query}"

    df = duckdb_session.sql(query, qualify=False)

    assert rows(duckdb_session, df) == expected


def test_union_of_queries_with_a_field_named_like_a_cte(duckdb_session: DuckDBSession):
    query = "WITH a AS (SELECT {} AS s) SELECT a.s.a FROM a"
    n = duckdb_session.sql(query.format("{'a': CAST(1.9 AS INT)}"), dialect="duckdb")
    s = duckdb_session.sql(query.format("STRUCT(CAST(1.9 AS INT) AS a)"))

    for union in (n.union(s), s.union(n)):
        assert rows(duckdb_session, union.orderBy("a")) == [(1,), (2,)]


def test_exported_sql_next_to_its_view(duckdb_session: DuckDBSession):
    native = duckdb_session.sql("SELECT CAST(1.9 AS INT) AS a", dialect="duckdb")
    native.createOrReplaceTempView("n")
    # This has the CTE names of the view, but its cast is one of Spark
    exported = duckdb_session.table("n").sql(dialect="spark", optimize=False, pretty=False)
    duckdb_session.sql(exported).createOrReplaceTempView("s")
    ctes, _, name = exported.rpartition(" SELECT `a` FROM ")

    for query in (
        "SELECT n.a AS n, s.a AS s FROM n CROSS JOIN s",
        "SELECT n.a AS n, s.a AS s FROM s CROSS JOIN n",
        f"{ctes} SELECT n.a AS n, s.a AS s FROM n CROSS JOIN {name} AS s",
        f"{ctes} SELECT n.a AS n, s.a AS s FROM {name} AS s CROSS JOIN n",
    ):
        assert rows(duckdb_session, duckdb_session.sql(query)) == [(2, 1)]


def test_query_with_the_cte_names_of_a_view(duckdb_session: DuckDBSession):
    query = "WITH src AS (SELECT CAST(1.9 AS INT) AS a) SELECT src.a FROM src"
    duckdb_session.sql(query, dialect="duckdb").createOrReplaceTempView("n")
    duckdb_session.sql(query.replace("1.9", "7.9")).createOrReplaceTempView("s")

    df = duckdb_session.sql(
        "WITH src AS (SELECT CAST(1.9 AS INT) AS a), own AS (SELECT src.a + n.a AS a FROM src, n)"
        " SELECT n.a AS n, s.a AS s, src.a AS src, own.a FROM n, s, src, own"
    )

    assert rows(duckdb_session, df) == [(2, 7, 1, 3)]
    # The names of the query itself can still be used
    assert rows(duckdb_session, df.select("own.a")) == [(3,)]


@pytest.mark.parametrize(
    "view_dialect, dialect, view, own", [("spark", "duckdb", 1, 2), ("duckdb", "spark", 2, 1)]
)
def test_query_with_a_cte_named_like_a_view(
    duckdb_session: DuckDBSession, view_dialect, dialect, view, own
):
    query = "SELECT CAST(1.9 AS INT) AS a"
    duckdb_session.sql(query, dialect=view_dialect).createOrReplaceTempView("src")

    # A CTE hides the view from what comes after it, but not from itself or the CTEs before it
    df = duckdb_session.sql(
        f"WITH dep AS (SELECT src.a FROM src), src AS ({query})"
        " SELECT dep.a AS dep, src.a AS src FROM dep CROSS JOIN src",
        dialect=dialect,
    )
    same_name = duckdb_session.sql(
        "WITH src AS (SELECT src.a + 10 AS a FROM src) SELECT a FROM src"
    )

    assert rows(duckdb_session, df) == [(view, own)]
    assert rows(duckdb_session, same_name) == [(view + 10,)]

    # The table that an INSERT writes to is neither of them
    duckdb_session._conn.execute("CREATE TABLE src (a INT)")
    insert = f"WITH src AS ({query}) INSERT INTO src SELECT src.a FROM src"
    duckdb_session.sql(insert, dialect=dialect).collect()
    assert duckdb_session._conn.execute("SELECT a FROM src").fetchall() == [(own,)]


@pytest.mark.parametrize("with_", ["WITH", "WITH RECURSIVE"])
def test_queries_that_read_a_replaced_view(duckdb_session: DuckDBSession, with_):
    for name, dialect in (("n", "duckdb"), ("s", "spark")):
        view = duckdb_session.sql("SELECT CAST(1.9 AS INT) AS a", dialect=dialect)
        view.createOrReplaceTempView("v")
        query = duckdb_session.sql(f"{with_} src AS (SELECT v.a FROM v) SELECT src.a FROM src")
        query.createOrReplaceTempView(name)

    for sources in ("n CROSS JOIN s", "s CROSS JOIN n"):
        df = duckdb_session.sql(f"SELECT n.a AS n, s.a AS s FROM {sources}")
        assert rows(duckdb_session, df) == [(2, 1)]


def test_views_share_equal_ctes(duckdb_session: DuckDBSession):
    query = "WITH src AS (SELECT CAST(1.9 AS INT) AS a) SELECT src.a FROM src"
    duckdb_session.sql(query).createOrReplaceTempView("v")
    duckdb_session.sql(query + " WHERE src.a = 1").createOrReplaceTempView("w")
    duckdb_session.sql(query, dialect="duckdb").createOrReplaceTempView("n")

    same = duckdb_session.sql("SELECT v.a AS v, w.a AS w FROM v CROSS JOIN w")
    own = duckdb_session.sql(query.replace("src.a FROM src", "src.a, v.a AS b FROM src, v"))
    other = duckdb_session.sql("SELECT v.a AS v, n.a AS n, w.a AS w FROM v, n, w")

    for df in (same, own):
        assert rows(duckdb_session, df) == [(1, 1)]
        assert df.sql(optimize=False).count("1.9") == 1
    assert rows(duckdb_session, other) == [(1, 2, 1)]
    assert other.sql(optimize=False).count("1.9") == 2


def test_optimizer_keeps_casts_apart(duckdb_session: DuckDBSession):
    duckdb_session.createDataFrame([(1.9,)], "a double").createOrReplaceTempView("t")
    query = "SELECT t.a, CAST(t.a AS INT) AS n FROM t"
    native = duckdb_session.sql(query, dialect="duckdb")
    native.createOrReplaceTempView("v")

    # SQLGlot turns equal subqueries into one, and drops a condition that follows from another one
    subquery = duckdb_session.sql(f"SELECT v.n, s.n AS s FROM v CROSS JOIN ({query}) AS s")
    spark = F.col("a").cast("int")
    condition = native.where((F.col("n") == 2) & ((spark == 2) | (F.col("a") > 5)))

    assert rows(duckdb_session, subquery) == [(2, 1)]
    assert rows(duckdb_session, condition) == []


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("cast_kw", ["CAST", "TRY_CAST"])
@pytest.mark.parametrize("agg_fn", ["MAX", "MIN", "SUM"])
@pytest.mark.parametrize(
    "val_expr, expected_spark, expected_duck",
    [
        ("1.9", 1, 2),
        ("-1.9", -1, -2),
        ("1.9D", 1, 2),
        ("-1.9D", -1, -2),
        ("42", 42, 42),
    ],
)
def test_cast_of_pivot_aggregate_cte(
    duckdb_session: DuckDBSession,
    qualify,
    cast_kw,
    agg_fn,
    val_expr,
    expected_spark,
    expected_duck,
):
    query = (
        f"WITH t AS (SELECT {val_expr} AS x, 9 AS y) "
        f"SELECT * FROM t PIVOT ({cast_kw}({agg_fn}(x) AS INT) FOR y IN (9 AS b))"
    )
    df_spark = duckdb_session.sql(query, qualify=qualify)
    assert rows(duckdb_session, df_spark) == [(expected_spark,)]
    assert df_spark.collect()[0].__fields__ == ["b"]
    for optimize in (True, False):
        sql = df_spark.sql(dialect="duckdb", optimize=optimize)
        assert sql.upper().count(f"{agg_fn}(") == 1, sql
        res = duckdb_session._conn.execute(sql)
        assert [c[0] for c in res.description] == ["b"]

    duck_val = val_expr[:-1] + "::DOUBLE" if val_expr.endswith("D") else val_expr
    duck_query = (
        f"WITH t AS (SELECT {duck_val} AS x, 9 AS y) "
        f"SELECT * FROM t PIVOT ({cast_kw}({agg_fn}(x) AS INT) FOR y IN (9 AS b))"
    )
    df_duck = duckdb_session.sql(duck_query, dialect="duckdb", qualify=qualify)
    assert rows(duckdb_session, df_duck) == [(expected_duck,)]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("use_physical", [False, True])
def test_cast_of_pivot_sum_truncates_after_aggregation(
    duckdb_session: DuckDBSession, qualify, use_physical
):
    if use_physical:
        duckdb_session._conn.execute(
            "CREATE OR REPLACE TABLE p_sum AS SELECT * FROM (VALUES (0.6, 9), (0.6, 9), (0.6, 9)) AS v(x, y)"
        )
        query = "SELECT * FROM p_sum PIVOT (CAST(SUM(x) AS INT) FOR y IN (9 AS b))"
    else:
        query = (
            "WITH t AS (SELECT * FROM VALUES (0.6, 9), (0.6, 9), (0.6, 9) AS v(x, y)) "
            "SELECT * FROM t PIVOT (CAST(SUM(x) AS INT) FOR y IN (9 AS b))"
        )
    if use_physical and qualify and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")

    # SUM = 1.8: Spark truncates after SUM -> 1 (not truncating inputs -> 0; DuckDB rounds -> 2)
    df_spark = duckdb_session.sql(query, qualify=qualify)
    assert [tuple(r) for r in df_spark.collect()] == [(1,)]
    raw_sql = df_spark.sql(dialect="duckdb", optimize=False)
    assert raw_sql.upper().count("SUM(") == 1, raw_sql
    assert duckdb_session._conn.execute(raw_sql).fetchall() == [(1,)]
    if not use_physical:
        opt_sql = df_spark.sql(dialect="duckdb", optimize=True)
        assert opt_sql.upper().count("SUM(") == 1, opt_sql
        assert duckdb_session._conn.execute(opt_sql).fetchall() == [(1,)]

    df_duck = duckdb_session.sql(query, dialect="duckdb", qualify=qualify)
    assert [tuple(r) for r in df_duck.collect()] == [(2,)]
    assert duckdb_session._conn.execute(
        df_duck.sql(dialect="duckdb", optimize=False)
    ).fetchall() == [(2,)]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("use_physical", [False, True])
def test_cast_of_pivot_grouped_signed_null_missing_and_adjacent_count(
    duckdb_session: DuckDBSession, qualify, use_physical
):
    if use_physical and qualify and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")

    if use_physical:
        duckdb_session._conn.execute(
            "CREATE OR REPLACE TABLE p_grp AS "
            "SELECT * FROM (VALUES (1, 1.9::DOUBLE, 9), (2, -1.9::DOUBLE, 9), "
            "(3, NULL::DOUBLE, 9), (4, 1.9::DOUBLE, 7)) AS v(g, x, y)"
        )
        src = "p_grp"
    else:
        src = (
            "(SELECT * FROM VALUES (1, 1.9D, 9), (2, -1.9D, 9), "
            "(3, CAST(NULL AS DOUBLE), 9), (4, 1.9D, 7) AS v(g, x, y))"
        )

    q_grp = f"SELECT * FROM {src} PIVOT (CAST(MAX(x) AS INT) FOR y IN (9 AS b)) ORDER BY g"
    df_grp = duckdb_session.sql(q_grp, qualify=qualify)
    expected_grp = [(1, 1), (2, -1), (3, None), (4, None)]
    assert [tuple(r) for r in df_grp.collect()] == expected_grp
    assert df_grp.collect()[0].__fields__ == ["g", "b"]
    check_opts = (
        (False,)
        if use_physical and (qualify or SQLGLOT_VERSION >= Version("30.24"))
        else (True, False)
    )
    for opt in check_opts:
        sql = df_grp.sql(dialect="duckdb", optimize=opt)
        assert sql.upper().count("MAX(") == 1, sql
        res = duckdb_session._conn.execute(sql)
        assert res.fetchall() == expected_grp
        assert [c[0] for c in res.description] == ["g", "b"]

    # Adjacent COUNT(x) alongside CAST(MAX(x) AS INT)
    q_adj = (
        f"SELECT * FROM {src} "
        "PIVOT (CAST(MAX(x) AS INT) AS m, COUNT(x) AS n FOR y IN (7 AS a, 9 AS b)) ORDER BY g"
    )
    df_adj = duckdb_session.sql(q_adj, qualify=qualify)
    expected_adj = [
        (1, None, None, 1, 1),
        (2, None, None, -1, 1),
        (3, None, None, None, 0),
        (4, 1, 1, None, None),
    ]
    assert [tuple(r) for r in df_adj.collect()] == expected_adj
    assert df_adj.collect()[0].__fields__ == ["g", "a_m", "a_n", "b_m", "b_n"]
    for opt in check_opts:
        sql = df_adj.sql(dialect="duckdb", optimize=opt)
        assert sql.upper().count("MAX(") in (1, 2), sql
        assert "_sqlframe_" not in sql.lower(), sql
        res = duckdb_session._conn.execute(sql)
        assert res.fetchall() == expected_adj
        assert [c[0] for c in res.description] == ["g", "a_m", "a_n", "b_m", "b_n"]

    # Physical table with unknown text sibling MAX(z) so #812 TYPEOF and #800 cast lifting compose
    if use_physical and not qualify:
        duckdb_session._conn.execute(
            "CREATE OR REPLACE TABLE p_mix AS SELECT 1.9 AS x, 'red' AS z, 9 AS y"
        )
        q_mix = (
            "SELECT * FROM p_mix "
            "PIVOT (COUNT(x) AS n, CAST(MAX(x) AS INT) AS m, MAX(z) AS s FOR y IN (7 AS a, 9 AS b))"
        )
        df_mix = duckdb_session.sql(q_mix, qualify=False)
        expected_mix = [(0, None, None, 1, 1, "red")]
        assert [tuple(r) for r in df_mix.collect()] == expected_mix
        assert df_mix.collect()[0].__fields__ == ["a_n", "a_m", "a_s", "b_n", "b_m", "b_s"]
        raw_mix = df_mix.sql(dialect="duckdb", optimize=False)
        assert raw_mix.upper().count('MAX("X")') == 1, raw_mix
        assert "_sqlframe_" not in raw_mix.lower(), raw_mix
        res_mix = duckdb_session._conn.execute(raw_mix)
        assert res_mix.fetchall() == expected_mix
        assert [c[0] for c in res_mix.description] == ["a_n", "a_m", "a_s", "b_n", "b_m", "b_s"]


@pytest.mark.parametrize(
    "group_col",
    [
        "b__sqlframe_c0",
        "a__sqlframe_c0",
        "b__sqlframe_c1",
        "B__SQLFRAME_C0",
        "b__sqlframe_c0_1",
        "e",
    ],
)
@pytest.mark.parametrize("cast_kw", ["CAST", "TRY_CAST"])
@pytest.mark.parametrize("val_sql", ["1.9", "1"])
def test_pivot_integer_cast_immune_to_generated_name_collisions(
    duckdb_session: DuckDBSession, group_col, cast_kw, val_sql
):
    conn = duckdb_session._conn
    conn.execute(
        f'CREATE OR REPLACE TABLE t_col AS SELECT {val_sql} AS x, 9 AS y, 57 AS "{group_col}"'
    )

    q_proj = f"SELECT a, b FROM t_col PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN (7 AS a, 9 AS b))"
    q_star = f"SELECT * FROM t_col PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN (7 AS a, 9 AS b))"
    q_key = (
        f"SELECT `{group_col}`, a, b FROM t_col "
        f"PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN (7 AS a, 9 AS b))"
    )

    check_opts = (False,) if SQLGLOT_VERSION >= Version("30.24") else (True, False)
    for query, exp_rows, exp_cols, case_insensitive_cols in (
        (q_proj, [(None, 1)], ["a", "b"], False),
        (q_star, [(57, None, 1)], [group_col, "a", "b"], False),
        (q_key, [(57, None, 1)], [group_col, "a", "b"], True),
    ):
        df = duckdb_session.sql(query, qualify=False)
        rows = df.collect()
        assert [tuple(r) for r in rows] == exp_rows
        got_fields = list(rows[0].__fields__)
        if case_insensitive_cols:
            assert [c.lower() for c in got_fields] == [c.lower() for c in exp_cols]
        else:
            assert got_fields == exp_cols
        for opt in check_opts:
            sql = df.sql(dialect="duckdb", optimize=opt)
            res = conn.execute(sql)
            assert res.fetchall() == exp_rows
            got_cols = [c[0] for c in res.description]
            if case_insensitive_cols:
                assert [c.lower() for c in got_cols] == [c.lower() for c in exp_cols]
            else:
                assert got_cols == exp_cols


@pytest.mark.parametrize(
    "group_col",
    ["a__sqlframe_c0", "b__sqlframe_c0", "a__sqlframe_c1", "b__sqlframe_c1", "b__sqlframe_c2", "e"],
)
def test_pivot_integer_cast_mixed_slots_and_sum_truncation_with_colliding_keys(
    duckdb_session: DuckDBSession, group_col
):
    conn = duckdb_session._conn
    # Mixed COUNT + CAST(SUM(x) AS INT) (0.6*3 = 1.8 -> 1, not 0) + unknown text MAX(z)
    conn.execute(
        f"CREATE OR REPLACE TABLE t_mix_col AS "
        f"SELECT * FROM (VALUES (0.6, 'red', 9, 57), (0.6, 'red', 9, 57), (0.6, 'red', 9, 57)) "
        f'AS v(x, z, y, "{group_col}")'
    )
    q_star = (
        "SELECT * FROM t_mix_col "
        "PIVOT (COUNT(x) AS n, CAST(SUM(x) AS INT) AS m, MAX(z) AS s FOR y IN (7 AS a, 9 AS b))"
    )
    q_proj = (
        f"SELECT `{group_col}`, a_n, b_n, b_m, b_s FROM t_mix_col "
        "PIVOT (COUNT(x) AS n, CAST(SUM(x) AS INT) AS m, MAX(z) AS s FOR y IN (7 AS a, 9 AS b))"
    )
    check_opts = (False,) if SQLGLOT_VERSION >= Version("30.24") else (True, False)
    for query, exp_rows, exp_cols in (
        (
            q_star,
            [(57, 0, None, None, 3, 1, "red")],
            [group_col, "a_n", "a_m", "a_s", "b_n", "b_m", "b_s"],
        ),
        (
            q_proj,
            [(57, 0, 3, 1, "red")],
            [group_col, "a_n", "b_n", "b_m", "b_s"],
        ),
    ):
        df = duckdb_session.sql(query, qualify=False)
        rows = df.collect()
        assert [tuple(r) for r in rows] == exp_rows
        assert list(rows[0].__fields__) == exp_cols
        for opt in check_opts:
            sql = df.sql(dialect="duckdb", optimize=opt)
            res = conn.execute(sql)
            assert res.fetchall() == exp_rows
            assert [c[0] for c in res.description] == exp_cols


def test_pivot_integer_cast_late_binding_derived_names_and_volatile_count(
    duckdb_session: DuckDBSession,
):
    from sqlglot import exp, parse_one

    conn = duckdb_session._conn
    q_proj = "SELECT a, b FROM late_c PIVOT (CAST(MAX(x) AS INT) FOR y IN (7 AS a, 9 AS b))"
    q_star = "SELECT * FROM late_c PIVOT (CAST(MAX(x) AS INT) FOR y IN (7 AS a, 9 AS b))"
    df_proj = duckdb_session.sql(q_proj, qualify=False)
    df_star = duckdb_session.sql(q_star, qualify=False)
    rendered_proj = df_proj.sql(dialect="duckdb", optimize=False)
    rendered_star = df_star.sql(dialect="duckdb", optimize=False)

    parsed = parse_one(rendered_star, read="duckdb")
    derived = {
        ident.name
        for ident in parsed.find_all(exp.Identifier)
        if ident.name.lower() not in {"late_c", "x", "y", "a", "b"}
        and not ident.name.lower().startswith("t")
    }
    derived.update({"a__sqlframe_c0", "b__sqlframe_c0", "B__SQLFRAME_C0", "e"})

    for gname in sorted(derived):
        conn.execute(f'CREATE OR REPLACE TABLE late_c AS SELECT 1.9 AS x, 9 AS y, 57 AS "{gname}"')
        res = conn.execute(rendered_proj)
        assert res.fetchall() == [(None, 1)], f"failed for derived key {gname}: {rendered_proj}"
        assert [c[0] for c in res.description] == ["a", "b"]
        res_star = conn.execute(rendered_star)
        assert res_star.fetchall() == [(57, None, 1)]
        assert [c[0] for c in res_star.description] == [gname, "a", "b"]

    # Struct column named e also preserves field values and cast result
    conn.execute("CREATE OR REPLACE TABLE late_c AS SELECT 1.9 AS x, 9 AS y, {k: 57} AS e")
    res_struct_e = conn.execute(rendered_star)
    assert res_struct_e.fetchall() == [({"k": 57}, None, 1)]
    assert [c[0] for c in res_struct_e.description] == ["e", "a", "b"]

    # Single aggregate evaluation per bucket: sequence advances match native PIVOT, zero on render
    conn.execute("CREATE SEQUENCE s_cast_nat; CREATE SEQUENCE s_cast_sf;")
    conn.execute(
        "CREATE OR REPLACE TABLE t_seq AS SELECT * FROM (VALUES (1.9, 9), (2.9, 7)) AS v(x, y)"
    )
    conn.execute(
        "SELECT * FROM t_seq PIVOT (MAX(NEXTVAL('s_cast_nat') + x) FOR y IN (7 AS a, 9 AS b))"
    ).fetchall()
    nat_calls = conn.execute("SELECT CURRVAL('s_cast_nat')").fetchone()[0]

    df_seq = duckdb_session.sql(
        "SELECT * FROM t_seq PIVOT (CAST(MAX(NEXTVAL('s_cast_sf') + x) AS INT) FOR y IN (7 AS a, 9 AS b))",
        qualify=False,
    )
    sql_seq = df_seq.sql(dialect="duckdb", optimize=False)
    # Sequence must not advance during rendering alone
    with pytest.raises(Exception):
        conn.execute("SELECT CURRVAL('s_cast_sf')")
    res_seq = conn.execute(sql_seq).fetchall()
    assert len(res_seq) == 1
    assert conn.execute("SELECT CURRVAL('s_cast_sf')").fetchone()[0] == nat_calls


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("mode", ["unregistered", "registered", "late_bound"])
@pytest.mark.parametrize("cast_kw", ["CAST", "TRY_CAST"])
@pytest.mark.parametrize("label_sql", ["9 AS b", "'9' AS b"])
@pytest.mark.parametrize("signed_val, expected_val", [("3.9", 3), ("-3.9", -3)])
def test_pivot_integer_cast_preserves_key_type(
    duckdb_session: DuckDBSession,
    qualify,
    mode,
    cast_kw,
    label_sql,
    signed_val,
    expected_val,
):
    if qualify and mode != "registered" and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")

    conn = duckdb_session._conn
    setup_sql = (
        "CREATE OR REPLACE TABLE tk_cast AS SELECT * FROM "
        f"(VALUES (8.9, '09'), ({signed_val}, '9'), (1.9, 'other'), (2.9, ' 9 '), (4.9, '9.0')) "
        "AS v(x, y)"
    )
    if mode != "late_bound":
        conn.execute(setup_sql)
        if mode == "registered":
            duckdb_session.catalog.add_table(
                "tk_cast", duckdb_session.catalog.get_columns("tk_cast")
            )

    query = f"SELECT * FROM tk_cast PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN ({label_sql}))"
    df = duckdb_session.sql(query, qualify=qualify)
    sqls = [df.sql(dialect="duckdb", optimize=False)]
    if SQLGLOT_VERSION < Version("30.24") or (mode == "registered" and not qualify):
        sqls.extend([df.sql(dialect="duckdb"), df.sql(dialect="duckdb", optimize=True)])

    if mode == "late_bound":
        conn.execute(setup_sql)

    got = df.collect()
    assert [tuple(r) for r in got] == [(expected_val,)]
    assert list(got[0].__fields__) == ["b"]
    for sql in sqls:
        res = conn.execute(sql)
        assert res.fetchall() == [(expected_val,)]
        assert [c[0] for c in res.description] == ["b"]
    spark_sql = df.sql(dialect="spark", optimize=False)
    assert "PIVOT" in spark_sql.upper() and "TYPEOF" not in spark_sql.upper()


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("cast_kw", ["CAST", "TRY_CAST"])
@pytest.mark.parametrize(
    "setup_sql, in_clause, expected_rows, expected_cols",
    [
        (
            "CREATE OR REPLACE TABLE tn_c AS SELECT * FROM (VALUES (3.9, NULL::INT), (5.9, 9)) AS v(x, y)",
            "CAST(NULL AS INT) AS z",
            [(3,)],
            ["z"],
        ),
        (
            "CREATE OR REPLACE TABLE tn_c AS SELECT * FROM (VALUES (3.9, NULL::INT), (5.9, 9)) AS v(x, y)",
            "NULL AS z",
            [(3,)],
            ["z"],
        ),
        (
            "CREATE OR REPLACE TABLE tn_c AS SELECT * FROM (VALUES (5.9, 9)) AS v(x, y)",
            "9 AS b, CAST(NULL AS INT) AS z",
            [(5, None)],
            ["b", "z"],
        ),
        (
            "CREATE OR REPLACE TABLE tn_c AS SELECT * FROM (VALUES (NULL::DOUBLE, NULL::INT)) AS v(x, y)",
            "9 AS b, CAST(NULL AS INT) AS z",
            [(None, None)],
            ["b", "z"],
        ),
        (
            "CREATE OR REPLACE TABLE tn_c AS SELECT * FROM "
            "(VALUES (8.9, '09'), (3.9, '9'), (-2.9, NULL), (1.9, 'other')) AS v(x, y)",
            "9 AS b, CAST(NULL AS VARCHAR) AS z",
            [(3, -2)],
            ["b", "z"],
        ),
    ],
)
def test_pivot_integer_cast_typed_null_and_key_coercion(
    duckdb_session: DuckDBSession,
    qualify,
    cast_kw,
    setup_sql,
    in_clause,
    expected_rows,
    expected_cols,
):
    if qualify and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")

    conn = duckdb_session._conn
    conn.execute(setup_sql)
    query = f"SELECT * FROM tn_c PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN ({in_clause}))"
    df = duckdb_session.sql(query, qualify=qualify)
    got = df.collect()
    assert [tuple(r) for r in got] == expected_rows
    assert list(got[0].__fields__) == expected_cols
    sqls = [df.sql(dialect="duckdb", optimize=False)]
    if SQLGLOT_VERSION < Version("30.24"):
        sqls.extend([df.sql(dialect="duckdb"), df.sql(dialect="duckdb", optimize=True)])
    for sql in sqls:
        res = conn.execute(sql)
        assert res.fetchall() == expected_rows
        assert [c[0] for c in res.description] == expected_cols


@pytest.mark.parametrize("with_group", [False, True])
@pytest.mark.parametrize("cast_kw", ["CAST", "TRY_CAST"])
@pytest.mark.parametrize(
    "threshold, num_buckets",
    [
        (None, 20),
        (None, 21),
        (1, 1),
        (1, 2),
    ],
)
def test_pivot_integer_cast_wide_and_threshold_matches_native_sequence_evaluations(
    duckdb_session: DuckDBSession, with_group, cast_kw, threshold, num_buckets
):
    conn = duckdb_session._conn
    if threshold is not None:
        conn.execute(f"SET pivot_filter_threshold = {threshold}")
    try:
        if with_group:
            conn.execute(
                "CREATE OR REPLACE TABLE t_w_c AS SELECT * FROM "
                '(VALUES (57, 1, 0.9), (57, 2, 0.9), (57, 3, 0.9)) AS v("b__sqlframe_c0", y, x)'
            )
            conn.execute(
                "CREATE OR REPLACE TABLE t_w_c_nat AS SELECT * FROM "
                '(VALUES (57, 1, 0), (57, 2, 0), (57, 3, 0)) AS v("b__sqlframe_c0", y, x)'
            )
        else:
            conn.execute(
                "CREATE OR REPLACE TABLE t_w_c AS SELECT * FROM "
                "(VALUES (1, 0.9), (2, 0.9), (3, 0.9)) AS v(y, x)"
            )
            conn.execute(
                "CREATE OR REPLACE TABLE t_w_c_nat AS SELECT * FROM "
                "(VALUES (1, 0), (2, 0), (3, 0)) AS v(y, x)"
            )
        in_list = ", ".join(f"{i} AS k{i}" for i in range(1, num_buckets + 1))

        def reset_seq(name: str) -> None:
            conn.execute(f"DROP SEQUENCE IF EXISTS {name}")
            conn.execute(f"CREATE SEQUENCE {name} START 1")

        # Native baseline (x=0 so truncated Spark MAX(NEXTVAL + 0.9) matches native MAX(NEXTVAL + 0))
        reset_seq("sq_cnat")
        nat_sql = (
            f"SELECT * FROM t_w_c_nat PIVOT (MAX(NEXTVAL('sq_cnat') + x) FOR y IN ({in_list}))"
        )
        nat_rows = conn.execute(nat_sql).fetchall()
        nat_calls = conn.execute("SELECT CURRVAL('sq_cnat')").fetchone()[0]

        query = (
            f"SELECT * FROM t_w_c "
            f"PIVOT ({cast_kw}(MAX(NEXTVAL('sq_csf') + x) AS INT) FOR y IN ({in_list}))"
        )
        reset_seq("sq_csf")
        df = duckdb_session.sql(query, qualify=False)
        raw_sql = df.sql(dialect="duckdb", optimize=False)
        sqls = [raw_sql]
        if SQLGLOT_VERSION < Version("30.24"):
            sqls.extend([df.sql(dialect="duckdb"), df.sql(dialect="duckdb", optimize=True)])
        # Zero sequence evaluation during render
        with pytest.raises(Exception):
            conn.execute("SELECT CURRVAL('sq_csf')")

        reset_seq("sq_csf")
        got = [tuple(r) for r in df.collect()]
        assert got == nat_rows
        assert conn.execute("SELECT CURRVAL('sq_csf')").fetchone()[0] == nat_calls
        assert raw_sql.upper().count("MAX(") == 1, raw_sql

        for sql in sqls:
            reset_seq("sq_csf")
            res = conn.execute(sql).fetchall()
            assert res == nat_rows
            assert conn.execute("SELECT CURRVAL('sq_csf')").fetchone()[0] == nat_calls
    finally:
        if threshold is not None:
            conn.execute("RESET pivot_filter_threshold")


def test_pivot_integer_cast_wide_mixed_count_and_typeof_composition(
    duckdb_session: DuckDBSession,
):
    conn = duckdb_session._conn
    conn.execute(
        "CREATE OR REPLACE TABLE t_w_mix AS SELECT * FROM "
        "(VALUES (57, 1, 0.9, 'red'), (57, 2, 0.9, 'red'), (57, 3, 0.9, 'red')) "
        'AS v("b__sqlframe_c0", y, x, z)'
    )
    in_list = ", ".join(f"{i} AS k{i}" for i in range(1, 22))
    conn.execute("DROP SEQUENCE IF EXISTS sq_wmix; CREATE SEQUENCE sq_wmix START 1")
    query = (
        "SELECT * FROM t_w_mix PIVOT ("
        "COUNT(x) AS n, CAST(MAX(NEXTVAL('sq_wmix') + x) AS INT) AS m, MAX(z) AS s "
        f"FOR y IN ({in_list}))"
    )
    df = duckdb_session.sql(query, qualify=False)
    raw_sql = df.sql(dialect="duckdb", optimize=False)
    with pytest.raises(Exception):
        conn.execute("SELECT CURRVAL('sq_wmix')")

    # NEXTVAL produces 1, 2, 3 (3 total calls); + 0.9 truncates under Spark to 1, 2, 3 (not 2, 3, 4)
    expected_head = (57, 1, 1, "red", 1, 2, "red", 1, 3, "red", 0, None, None)
    conn.execute("DROP SEQUENCE IF EXISTS sq_wmix; CREATE SEQUENCE sq_wmix START 1")
    got = [tuple(r) for r in df.collect()]
    assert got[0][: len(expected_head)] == expected_head
    assert conn.execute("SELECT CURRVAL('sq_wmix')").fetchone()[0] == 3

    conn.execute("DROP SEQUENCE IF EXISTS sq_wmix; CREATE SEQUENCE sq_wmix START 1")
    res = conn.execute(raw_sql).fetchall()
    assert res[0][: len(expected_head)] == expected_head
    assert conn.execute("SELECT CURRVAL('sq_wmix')").fetchone()[0] == 3


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
@pytest.mark.parametrize("cast_kw", ["CAST", "TRY_CAST"])
@pytest.mark.parametrize(
    "setup_sql, in_clause, expected_rows, expected_cols, explicit_col",
    [
        (
            "CREATE OR REPLACE TABLE tb_c AS SELECT * FROM (VALUES (3.9, NULL::INT), (5.9, 9)) AS v(x, y)",
            "NULL",
            [(3,)],
            ["null"],
            "`null`",
        ),
        (
            "CREATE OR REPLACE TABLE tb_c AS SELECT * FROM (VALUES (3.9, NULL::INT), (5.9, 9)) AS v(x, y)",
            "9, NULL",
            [(5, 3)],
            ["9", "null"],
            "`null`",
        ),
        (
            "CREATE OR REPLACE TABLE tb_c AS SELECT * FROM (VALUES (3.9, TRUE), (5.9, FALSE)) AS v(x, y)",
            "TRUE, FALSE",
            [(3, 5)],
            ["true", "false"],
            "`true`",
        ),
        (
            "CREATE OR REPLACE TABLE tb_c AS SELECT * FROM (VALUES (3.9, TRUE), (5.9, FALSE)) AS v(x, y)",
            "TRUE AS t, FALSE AS f",
            [(3, 5)],
            ["t", "f"],
            "t",
        ),
        (
            "CREATE OR REPLACE TABLE tb_c AS SELECT * FROM (VALUES (3.9, DATE '2020-03-18')) AS v(x, y)",
            "DATE '2020-03-18'",
            [(3,)],
            ["2020-03-18"],
            "`2020-03-18`",
        ),
        (
            "CREATE OR REPLACE TABLE tb_c AS SELECT * FROM (VALUES (3.9, DATE '2020-03-18')) AS v(x, y)",
            "DATE '2020-03-18' AS d1, DATE '2020-03-19' AS d2",
            [(3, None)],
            ["d1", "d2"],
            "d2",
        ),
        (
            "CREATE OR REPLACE TABLE tb_c AS SELECT * FROM (VALUES (3.9, 9)) AS v(x, y)",
            "CAST(9 AS INT)",
            [(3,)],
            ["9"],
            "`9`",
        ),
        (
            "CREATE OR REPLACE TABLE tb_c AS SELECT * FROM (VALUES (3.9, NULL::INT), (5.9, 9)) AS v(x, y)",
            "CAST(NULL AS INT)",
            [(3,)],
            ["null"],
            "`null`",
        ),
    ],
)
def test_pivot_integer_cast_unaliased_standard_constant_buckets(
    duckdb_session: DuckDBSession,
    qualify,
    registered,
    cast_kw,
    setup_sql,
    in_clause,
    expected_rows,
    expected_cols,
    explicit_col,
):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")
    is_unaliased_bool = in_clause == "TRUE, FALSE"
    if registered and is_unaliased_bool and qualify:
        pytest.skip("SQLGlot expands registered unaliased boolean PIVOT names as _n/_m on qualify")
    if registered and qualify and "null" in expected_cols:
        pytest.skip(
            "Pre-existing main behavior: qualify=True expands bare 'null' column as SQL NULL literal"
        )

    conn = duckdb_session._conn
    conn.execute(setup_sql)
    if registered:
        duckdb_session.catalog.add_table("tb_c", duckdb_session.catalog.get_columns("tb_c"))

    q_star = f"SELECT * FROM tb_c PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN ({in_clause}))"
    df = duckdb_session.sql(q_star, qualify=qualify)
    got = df.collect()
    assert [tuple(r) for r in got] == expected_rows
    assert [c.lower() for c in got[0].__fields__] == [c.lower() for c in expected_cols]

    sqls = [df.sql(dialect="duckdb", optimize=False)]
    if (SQLGLOT_VERSION < Version("30.24") and not (registered and is_unaliased_bool)) or (
        registered and not qualify and not is_unaliased_bool
    ):
        sqls.extend([df.sql(dialect="duckdb"), df.sql(dialect="duckdb", optimize=True)])
    for sql in sqls:
        res = conn.execute(sql)
        assert res.fetchall() == expected_rows
        assert [c[0].lower() for c in res.description] == [c.lower() for c in expected_cols]

    # Explicit projection of a generated column (aliased so qualify=True avoids main's bare-null
    # outer-CTE projection bug; also check bare projection whenever not hitting that main bug)
    exp_idx = [c.lower() for c in expected_cols].index(explicit_col.strip("`").lower())
    proj_queries = [
        f"SELECT {explicit_col} AS picked FROM tb_c PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN ({in_clause}))"
    ]
    if not (qualify and explicit_col.strip("`").lower() == "null"):
        proj_queries.append(
            f"SELECT {explicit_col} FROM tb_c PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN ({in_clause}))"
        )
    for q_proj in proj_queries:
        df_p = duckdb_session.sql(q_proj, qualify=qualify)
        assert [tuple(r) for r in df_p.collect()] == [(expected_rows[0][exp_idx],)]
        p_sqls = [df_p.sql(dialect="duckdb", optimize=False)]
        if (
            SQLGLOT_VERSION < Version("30.24")
            and not qualify
            and not (registered and is_unaliased_bool)
        ) or (registered and not qualify and not is_unaliased_bool):
            p_sqls.extend([df_p.sql(dialect="duckdb"), df_p.sql(dialect="duckdb", optimize=True)])
        for sql in p_sqls:
            assert conn.execute(sql).fetchall() == [(expected_rows[0][exp_idx],)]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("mode", ["unregistered", "registered", "late_bound"])
@pytest.mark.parametrize("cast_kw", ["CAST", "TRY_CAST"])
@pytest.mark.parametrize(
    "setup_sql, query_tmpl, expected_rows, expected_cols",
    [
        (
            "SELECT 57 AS k, 3.9 AS __g_k, 9 AS y",
            "SELECT * FROM t_cp1 PIVOT ({cast_kw}(MAX(__g_k) AS INT) FOR y IN (9 AS b))",
            [(57, 3)],
            ["k", "b"],
        ),
        (
            "SELECT 3.9 AS __g_k, 9 AS y, 57 AS k",
            "SELECT b FROM t_cp1 PIVOT ({cast_kw}(MAX(__g_k) AS INT) FOR y IN (9 AS b)) WHERE b = 3",
            [(3,)],
            ["b"],
        ),
        (
            'SELECT 57 AS k, 3.9 AS "__G_K", 9 AS y',
            "SELECT * FROM t_cp1 PIVOT ({cast_kw}(MAX(`__G_K`) AS INT) FOR y IN (9 AS b))",
            [(57, 3)],
            ["k", "b"],
        ),
        (
            "SELECT * FROM (VALUES (7, 1.9, 9), (7, 2.9, 9), (8, 3.9, 9)) AS v(k, __g_k, y)",
            "SELECT * FROM t_cp1 PIVOT ({cast_kw}(MAX(__g_k) AS INT) FOR y IN (9 AS b)) ORDER BY k",
            [(7, 2), (8, 3)],
            ["k", "b"],
        ),
        (
            "SELECT 57 AS k, 3.9 AS x, 9 AS __g_k",
            "SELECT * FROM t_cp1 PIVOT ({cast_kw}(MAX(x) AS INT) FOR __g_k IN (9 AS b))",
            [(57, 3)],
            ["k", "b"],
        ),
        (
            "SELECT 57 AS k, 3.9 AS __g0_k, 9 AS y",
            "SELECT * FROM t_cp1 PIVOT ({cast_kw}(MAX(__g0_k) AS INT) FOR y IN (9 AS __g_b))",
            [(57, 3)],
            ["k", "__g_b"],
        ),
        (
            "SELECT 57 AS k, 3.9 AS __g0_k, 'red' AS z, 9 AS __g1_y",
            "SELECT * FROM t_cp1 PIVOT ("
            "COUNT(__g0_k) AS n, {cast_kw}(MAX(__g0_k) AS INT) AS m, MAX(z) AS s "
            "FOR __g1_y IN (7 AS a, 9 AS __g_b))",
            [(57, 0, None, None, 1, 3, "red")],
            ["k", "a_n", "a_m", "a_s", "__g_b_n", "__g_b_m", "__g_b_s"],
        ),
    ],
)
def test_pivot_integer_cast_grouping_prefix_reserves_referenced_inputs(
    duckdb_session: DuckDBSession,
    qualify,
    mode,
    cast_kw,
    setup_sql,
    query_tmpl,
    expected_rows,
    expected_cols,
):
    if qualify and mode != "registered" and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")
    query = query_tmpl.format(cast_kw=cast_kw)
    has_outer_clause = "WHERE " in query or "ORDER BY " in query

    conn = duckdb_session._conn
    if mode != "late_bound":
        conn.execute(f"CREATE OR REPLACE TABLE t_cp1 AS {setup_sql}")
        if mode == "registered":
            duckdb_session.catalog.add_table("t_cp1", duckdb_session.catalog.get_columns("t_cp1"))

    df = duckdb_session.sql(query, qualify=qualify)
    sqls = [df.sql(dialect="duckdb", optimize=False)]
    if (
        SQLGLOT_VERSION < Version("30.24")
        and not (mode != "registered" and qualify and has_outer_clause)
    ) or (mode == "registered" and not qualify):
        sqls.extend([df.sql(dialect="duckdb"), df.sql(dialect="duckdb", optimize=True)])

    if mode == "late_bound":
        conn.execute(f"CREATE OR REPLACE TABLE t_cp1 AS {setup_sql}")

    got = df.collect()
    assert [tuple(r) for r in got] == expected_rows
    assert [c.lower() for c in got[0].__fields__] == [c.lower() for c in expected_cols]
    for sql in sqls:
        res = conn.execute(sql)
        assert res.fetchall() == expected_rows
        assert [c[0].lower() for c in res.description] == [c.lower() for c in expected_cols]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
@pytest.mark.parametrize("cast_kw", ["CAST", "TRY_CAST"])
@pytest.mark.parametrize(
    "setup_sql, in_clause, expected_col",
    [
        ("SELECT 3.9 AS x, 9 AS y", "CAST('09' AS INT)", "9"),
        ("SELECT 3.9 AS x, -9 AS y", "CAST(' -09 ' AS INT)", "-9"),
        ("SELECT 3.9 AS x, 9.0::DECIMAL(4, 1) AS y", "CAST(9 AS DECIMAL(4, 1))", "9.0"),
        ("SELECT 3.9 AS x, (-9.80)::DECIMAL(4, 2) AS y", "CAST(-9.8 AS DECIMAL(4, 2))", "-9.80"),
        ("SELECT 3.9 AS x, 9 AS y", "TRY_CAST('09' AS INT)", "9"),
        ("SELECT 3.9 AS x, NULL::INT AS y", "TRY_CAST('abc' AS INT)", "null"),
        ("SELECT 3.9 AS x, 9 AS y", "CAST('09' AS INT) AS custom", "custom"),
        ("SELECT 3.9 AS x, 3 AS y", "1 + 2", "3"),
        ("SELECT 3.9 AS x, 3 AS y", "1 + 2 AS b", "b"),
        ("SELECT 3.9 AS x, -3 AS y", "-(1 + 2)", "-3"),
        ("SELECT 3.9 AS x, 4 AS y", "10 - 3 * 2", "4"),
        ("SELECT 3.9 AS x, 4.0::DECIMAL(3, 1) AS y", "1.5 + 2.5", "4.0"),
    ],
)
def test_pivot_integer_cast_typed_constant_and_arithmetic_buckets(
    duckdb_session: DuckDBSession, qualify, registered, cast_kw, setup_sql, in_clause, expected_col
):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")
    if registered and qualify and expected_col == "null":
        pytest.skip(
            "Pre-existing main behavior: qualify=True expands bare 'null' column as SQL NULL literal"
        )

    conn = duckdb_session._conn
    conn.execute(f"CREATE OR REPLACE TABLE t_ccn AS {setup_sql}")
    if registered:
        duckdb_session.catalog.add_table("t_ccn", duckdb_session.catalog.get_columns("t_ccn"))

    q_star = f"SELECT * FROM t_ccn PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN ({in_clause}))"
    df = duckdb_session.sql(q_star, qualify=qualify)
    got = df.collect()
    assert [tuple(r) for r in got] == [(3,)]
    assert list(got[0].__fields__) == [expected_col]

    sqls = [df.sql(dialect="duckdb", optimize=False)]
    if SQLGLOT_VERSION < Version("30.24") or (registered and not qualify):
        sqls.extend([df.sql(dialect="duckdb"), df.sql(dialect="duckdb", optimize=True)])
    for sql in sqls:
        res = conn.execute(sql)
        assert res.fetchall() == [(3,)]
        assert [c[0] for c in res.description] == [expected_col]

    q_proj = (
        f"SELECT `{expected_col}` AS picked FROM t_ccn "
        f"PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN ({in_clause}))"
    )
    df_p = duckdb_session.sql(q_proj, qualify=qualify)
    assert [tuple(r) for r in df_p.collect()] == [(3,)]
    p_sqls = [df_p.sql(dialect="duckdb", optimize=False)]
    if (SQLGLOT_VERSION < Version("30.24") and not qualify) or (registered and not qualify):
        p_sqls.extend([df_p.sql(dialect="duckdb"), df_p.sql(dialect="duckdb", optimize=True)])
    for sql in p_sqls:
        assert conn.execute(sql).fetchall() == [(3,)]


@pytest.mark.parametrize("cast_kw", ["CAST", "TRY_CAST"])
def test_pivot_integer_cast_preserves_filter_and_aggregate_modifiers(
    duckdb_session: DuckDBSession, cast_kw
):
    conn = duckdb_session._conn
    conn.execute(
        "CREATE OR REPLACE TABLE t_cflt AS SELECT * FROM "
        "(VALUES (1, 8.9, 10, 'r', 9), (1, 2.9, 1, 'r', 9), (1, 3.9, 2, 'r', 9), "
        "(2, 8.9, 10, 'b', 9), (3, NULL::DOUBLE, 1, 'g', 9)) AS v(g, x, z, s, y)"
    )

    # Simple single-column FILTER (true, partial)
    conn.execute(
        "CREATE OR REPLACE TABLE t_cflt_simple AS "
        "SELECT * FROM (VALUES (8.9, 9), (2.9, 9), (3.9, 9)) AS v(x, y)"
    )
    q_simple = (
        f"SELECT * FROM t_cflt_simple "
        f"PIVOT ({cast_kw}(MAX(x) FILTER (WHERE x < 4) AS INT) FOR y IN (9 AS b))"
    )
    df_s = duckdb_session.sql(q_simple, qualify=False)
    assert [tuple(r) for r in df_s.collect()] == [(3,)]
    raw_s = df_s.sql(dialect="duckdb", optimize=False)
    assert raw_s.upper().count("MAX(") == 1, raw_s
    assert conn.execute(raw_s).fetchall() == [(3,)]

    # Known-type CTE with FILTER (must also preserve filter rows on DuckDB 1.2)
    q_cte = (
        "WITH t AS ("
        "SELECT 1 AS g, 8.9 AS x, 10 AS z, 9 AS y "
        "UNION ALL SELECT 1, 2.9, 1, 9 "
        "UNION ALL SELECT 1, 3.9, 2, 9 "
        "UNION ALL SELECT 2, 8.9, 10, 9"
        ") "
        f"SELECT * FROM t PIVOT ({cast_kw}(MAX(x) FILTER (WHERE z < 4) AS INT) FOR y IN (7 AS a, 9 AS b)) "
        "ORDER BY g"
    )
    df_cte = duckdb_session.sql(q_cte, qualify=False)
    assert rows(duckdb_session, df_cte) == [(1, None, 3), (2, None, None)]

    # Filtered SUM preserves truncation AFTER summing (2.9 + 3.9 = 6.8 -> 6, not 2 + 3 = 5)
    q_sum = (
        f"SELECT * FROM t_cflt "
        f"PIVOT ({cast_kw}(SUM(x) FILTER (WHERE z < 4) AS INT) FOR y IN (7 AS a, 9 AS b)) ORDER BY g"
    )
    df_sum = duckdb_session.sql(q_sum, qualify=False)
    assert [tuple(r) for r in df_sum.collect()] == [
        (1, "r", None, 6),
        (2, "b", None, None),
        (3, "g", None, None),
    ]

    # Second-column predicate z < 4 must not introduce z as a grouping column
    conn.execute("CREATE OR REPLACE TABLE t_cflt_gz AS SELECT g, x, z, y FROM t_cflt")
    q_gz = (
        f"SELECT * FROM t_cflt_gz "
        f"PIVOT ({cast_kw}(MAX(x) FILTER (WHERE z < 4) AS INT) FOR y IN (7 AS a, 9 AS b)) ORDER BY g"
    )
    df_gz = duckdb_session.sql(q_gz, qualify=False)
    got_gz = df_gz.collect()
    assert [tuple(r) for r in got_gz] == [(1, None, 3), (2, None, None), (3, None, None)]
    assert list(got_gz[0].__fields__) == ["g", "a", "b"]
    assert conn.execute(df_gz.sql(dialect="duckdb", optimize=False)).fetchall() == [
        (1, None, 3),
        (2, None, None),
        (3, None, None),
    ]

    # Mixed COUNT + filtered CAST(MAX) + text sibling MAX(s)
    q_mix = (
        f"SELECT * FROM t_cflt "
        f"PIVOT (COUNT(x) AS n, {cast_kw}(MAX(x) FILTER (WHERE z < 4) AS INT) AS m, MAX(s) AS t "
        f"FOR y IN (7 AS a, 9 AS b)) ORDER BY g"
    )
    df_mix = duckdb_session.sql(q_mix, qualify=False)
    expected_mix = [
        (1, 0, None, None, 3, 3, "r"),
        (2, 0, None, None, 1, None, "b"),
        (3, 0, None, None, 0, None, "g"),
    ]
    got_mix = df_mix.collect()
    assert [tuple(r) for r in got_mix] == expected_mix
    assert list(got_mix[0].__fields__) == ["g", "a_n", "a_m", "a_t", "b_n", "b_m", "b_t"]
    assert conn.execute(df_mix.sql(dialect="duckdb", optimize=False)).fetchall() == expected_mix

    # Mixed filtered COUNT + filtered CAST(MAX) + text sibling MAX(s) (double-wrapped #812 + #800)
    q_mix_f = (
        f"SELECT * FROM t_cflt "
        f"PIVOT (COUNT(x) FILTER (WHERE z < 4) AS n, "
        f"{cast_kw}(MAX(x) FILTER (WHERE z < 4) AS INT) AS m, MAX(s) AS t "
        f"FOR y IN (7 AS a, 9 AS b)) ORDER BY g"
    )
    df_mix_f = duckdb_session.sql(q_mix_f, qualify=False)
    expected_mix_f = [
        (1, 0, None, None, 2, 3, "r"),
        (2, 0, None, None, 0, None, "b"),
        (3, 0, None, None, 0, None, "g"),
    ]
    got_mix_f = df_mix_f.collect()
    assert [tuple(r) for r in got_mix_f] == expected_mix_f
    assert list(got_mix_f[0].__fields__) == ["g", "a_n", "a_m", "a_t", "b_n", "b_m", "b_t"]
    assert conn.execute(df_mix_f.sql(dialect="duckdb", optimize=False)).fetchall() == expected_mix_f

    # Double-wrapped #812 + #800 with grouping column k colliding with referenced input __g_k
    conn.execute(
        "CREATE OR REPLACE TABLE t_cflt_dbl AS SELECT * FROM "
        "(VALUES (57, 3.9::DOUBLE, 'r', 9), (58, 1.9::DOUBLE, 'b', 9)) AS v(k, __g_k, s, y)"
    )
    q_dbl = (
        f"SELECT * FROM t_cflt_dbl "
        f"PIVOT (COUNT(__g_k) AS n, {cast_kw}(MAX(__g_k) AS INT) AS m, MAX(s) AS t "
        f"FOR y IN (7 AS a, 9 AS b)) ORDER BY k"
    )
    df_dbl = duckdb_session.sql(q_dbl, qualify=False)
    got_dbl = df_dbl.collect()
    assert [tuple(r) for r in got_dbl] == [
        (57, 0, None, None, 1, 3, "r"),
        (58, 0, None, None, 1, 1, "b"),
    ]
    assert list(got_dbl[0].__fields__) == ["k", "a_n", "a_m", "a_t", "b_n", "b_m", "b_t"]

    # Native DuckDB input keeps native DuckDB semantics (rounding 3.9 -> 4 on DuckDB >= 2.0.1,
    # where DuckDB's native PIVOT honors FILTER clauses)
    import re

    import duckdb

    dk_ver = tuple(int(p) for p in re.findall(r"\d+", duckdb.__version__)[:3])
    if dk_ver >= (2, 0, 1):
        df_nat = duckdb_session.sql(q_simple, dialect="duckdb", qualify=False)
        assert [tuple(r) for r in df_nat.collect()] == [(4,)]

    # Related aggregate modifiers: WITHIN GROUP (ORDER BY x) and IGNORE NULLS stay attached
    conn.execute(
        "CREATE OR REPLACE TABLE t_cwg AS "
        "SELECT * FROM (VALUES (1.9::DOUBLE, 9), (1.9::DOUBLE, 9), (1.9::DOUBLE, 9)) AS v(x, y)"
    )
    q_wg = (
        f"SELECT * FROM t_cwg "
        f"PIVOT ({cast_kw}(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY x) AS INT) FOR y IN (9 AS b))"
    )
    df_wg = duckdb_session.sql(q_wg, qualify=False)
    assert [tuple(r) for r in df_wg.collect()] == [(1,)]
    assert conn.execute(df_wg.sql(dialect="duckdb", optimize=False)).fetchall() == [(1,)]

    conn.execute(
        "CREATE OR REPLACE TABLE t_cig AS "
        "SELECT * FROM (VALUES (NULL::DOUBLE, 9), (3.9::DOUBLE, 9)) AS v(x, y)"
    )
    q_ig = f"SELECT * FROM t_cig PIVOT ({cast_kw}(FIRST(x) IGNORE NULLS AS INT) FOR y IN (9 AS b))"
    df_ig = duckdb_session.sql(q_ig, qualify=False)
    assert [tuple(r) for r in df_ig.collect()] == [(3,)]
    assert conn.execute(df_ig.sql(dialect="duckdb", optimize=False)).fetchall() == [(3,)]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("cast_kw", ["CAST", "TRY_CAST"])
@pytest.mark.parametrize(
    "setup_sql, in_clause, expected_cols, expected_mix, expected_cast",
    [
        # 9.1 parses on DuckDB 1.2 even without an aggregate cast
        (
            "SELECT * FROM (VALUES (3.9::DOUBLE, 9), (7.9::DOUBLE, 10)) AS v(x, y)",
            "{cast_kw}(9.1 AS INT) AS b",
            ["b_n", "b_m"],
            [(1, 3.9)],
            [(3,)],
        ),
        # +9.8 truncates to 9 (picking 3.9, not 7.9 at 10)
        (
            "SELECT * FROM (VALUES (3.9::DOUBLE, 9), (7.9::DOUBLE, 10)) AS v(x, y)",
            "{cast_kw}(9.8 AS INT) AS b",
            ["b_n", "b_m"],
            [(1, 3.9)],
            [(3,)],
        ),
        # -9.8 truncates to -9 (picking 3.9, not 7.9 at -10)
        (
            "SELECT * FROM (VALUES (3.9::DOUBLE, -9), (7.9::DOUBLE, -10)) AS v(x, y)",
            "{cast_kw}(-9.8 AS INT) AS b",
            ["b_n", "b_m"],
            [(1, 3.9)],
            [(3,)],
        ),
        # Unaliased +9.8 produces column name "9" and matches 9
        (
            "SELECT * FROM (VALUES (3.9::DOUBLE, 9), (7.9::DOUBLE, 10)) AS v(x, y)",
            "{cast_kw}(9.8 AS INT)",
            ["9_n", "9_m"],
            [(1, 3.9)],
            [(3,)],
        ),
        # Unaliased -9.8 produces column name "-9" and matches -9
        (
            "SELECT * FROM (VALUES (3.9::DOUBLE, -9), (7.9::DOUBLE, -10)) AS v(x, y)",
            "{cast_kw}(-9.8 AS INT)",
            ["-9_n", "-9_m"],
            [(1, 3.9)],
            [(3,)],
        ),
        # Arithmetic over truncating cast: CAST(9.8 AS INT) + 1 == 10
        (
            "SELECT * FROM (VALUES (3.9::DOUBLE, 9), (7.9::DOUBLE, 10)) AS v(x, y)",
            "{cast_kw}(9.8 AS INT) + 1",
            ["10_n", "10_m"],
            [(1, 7.9)],
            [(7,)],
        ),
    ],
)
def test_pivot_in_bucket_integer_cast_truncates_and_parses_on_floor(
    duckdb_session: DuckDBSession,
    qualify,
    cast_kw,
    setup_sql,
    in_clause,
    expected_cols,
    expected_mix,
    expected_cast,
):
    if qualify and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")

    conn = duckdb_session._conn
    conn.execute(f"CREATE OR REPLACE TABLE t_bin AS {setup_sql}")
    in_sql = in_clause.format(cast_kw=cast_kw)

    # Query WITHOUT an aggregate cast (only bucket cast)
    q_mix = f"SELECT * FROM t_bin PIVOT (COUNT(x) AS n, MAX(x) AS m FOR y IN ({in_sql}))"
    df_mix = duckdb_session.sql(q_mix, qualify=qualify)
    got_mix = df_mix.collect()
    assert [tuple(r) for r in got_mix] == expected_mix
    assert list(got_mix[0].__fields__) == expected_cols
    sqls_mix = [df_mix.sql(dialect="duckdb", optimize=False)]
    if SQLGLOT_VERSION < Version("30.24"):
        sqls_mix.extend([df_mix.sql(dialect="duckdb"), df_mix.sql(dialect="duckdb", optimize=True)])
    for sql in sqls_mix:
        res = conn.execute(sql)
        assert res.fetchall() == expected_mix
        assert [c[0] for c in res.description] == expected_cols

    # Query WITH an aggregate cast
    q_cast = f"SELECT * FROM t_bin PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN ({in_sql}))"
    df_cast = duckdb_session.sql(q_cast, qualify=qualify)
    got_cast = df_cast.collect()
    cast_col = expected_cols[0].rsplit("_", 1)[0]
    assert [tuple(r) for r in got_cast] == expected_cast
    assert list(got_cast[0].__fields__) == [cast_col]
    sqls_cast = [df_cast.sql(dialect="duckdb", optimize=False)]
    if SQLGLOT_VERSION < Version("30.24"):
        sqls_cast.extend(
            [df_cast.sql(dialect="duckdb"), df_cast.sql(dialect="duckdb", optimize=True)]
        )
    for sql in sqls_cast:
        res = conn.execute(sql)
        assert res.fetchall() == expected_cast
        assert [c[0] for c in res.description] == [cast_col]

    # Native DuckDB control for +9.8 AS b still rounds 9.8 -> 10 (picking 7.9 -> 8)
    if in_clause == "{cast_kw}(9.8 AS INT) AS b" and not qualify:
        df_nat = duckdb_session.sql(q_mix, dialect="duckdb", qualify=False)
        assert [tuple(r) for r in df_nat.collect()] == [(1, 7.9)]


def test_pivot_integer_cast_adversarial_derived_prefix(duckdb_session: DuckDBSession):
    import re

    conn = duckdb_session._conn
    probe_df = duckdb_session.sql(
        "SELECT * FROM t_cadv PIVOT (CAST(MAX(x) AS INT) FOR y IN (9 AS b))",
        qualify=False,
    )
    m = re.search(r'AS "([^"]+)\\0"', probe_df.sql(dialect="duckdb", optimize=False))
    assert m is not None
    p1 = m.group(1)

    # First-step adversarial pair: grouping column k + referenced arg <p1>k
    col1 = f"{p1}k"
    conn.execute(f'CREATE OR REPLACE TABLE t_cadv AS SELECT 57 AS k, 3.9 AS "{col1}", 9 AS y')
    df1 = duckdb_session.sql(
        f"SELECT * FROM t_cadv PIVOT (CAST(MAX(`{col1}`) AS INT) FOR y IN (9 AS b))",
        qualify=False,
    )
    got1 = df1.collect()
    assert [tuple(r) for r in got1] == [(57, 3)]
    assert list(got1[0].__fields__) == ["k", "b"]

    # Second-step adversarial pair: inspect the fallback prefix chosen when <p1> is taken
    m2 = re.search(r'AS "([^"]+)\\0"', df1.sql(dialect="duckdb", optimize=False))
    assert m2 is not None
    p2 = m2.group(1)
    assert p2 != p1
    col2 = f"{p2}k"
    conn.execute(f'CREATE OR REPLACE TABLE t_cadv2 AS SELECT 57 AS k, 3.9 AS "{col2}", 9 AS y')
    df2 = duckdb_session.sql(
        f"SELECT * FROM t_cadv2 PIVOT (CAST(MAX(`{col2}`) AS INT) FOR y IN (9 AS `{p1}b`))",
        qualify=False,
    )
    got2 = df2.collect()
    assert [tuple(r) for r in got2] == [(57, 3)]
    assert list(got2[0].__fields__) == ["k", f"{p1}b"]

    # Pivot-key collision with derived prefix
    conn.execute(f'CREATE OR REPLACE TABLE t_cadv3 AS SELECT 57 AS k, 3.9 AS x, 9 AS "{col1}"')
    df3 = duckdb_session.sql(
        f"SELECT * FROM t_cadv3 PIVOT (CAST(MAX(x) AS INT) FOR `{col1}` IN (9 AS b))",
        qualify=False,
    )
    got3 = df3.collect()
    assert [tuple(r) for r in got3] == [(57, 3)]
    assert list(got3[0].__fields__) == ["k", "b"]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
@pytest.mark.parametrize("cast_kw", ["CAST", "TRY_CAST"])
@pytest.mark.parametrize(
    "rows_sql, inner_val, inner_type, expected_row",
    [
        # E: FLOAT32 rounds 8.9999999 -> 9.0 before INT truncation (both signs and boundaries)
        ("(3, 9), (7, 8)", "8.9999999", "FLOAT", [(3,)]),
        ("(3, -9), (7, -8)", "-8.9999999", "FLOAT", [(3,)]),
        ("(3, 9), (7, 8)", "8.9999996", "FLOAT", [(3,)]),
        ("(3, 9), (7, 8)", "8.9999995", "FLOAT", [(7,)]),
        ("(3, -9), (7, -8)", "-8.9999996", "FLOAT", [(3,)]),
        ("(3, -9), (7, -8)", "-8.9999995", "FLOAT", [(7,)]),
        # DOUBLE preserves 8.9999999 -> truncates to 8 (both signs)
        ("(3, 9), (7, 8)", "8.9999999", "DOUBLE", [(7,)]),
        ("(3, -9), (7, -8)", "-8.9999999", "DOUBLE", [(7,)]),
    ],
)
def test_pivot_in_nested_float32_vs_double_integer_cast_truncation(
    duckdb_session: DuckDBSession,
    qualify,
    registered,
    cast_kw,
    rows_sql,
    inner_val,
    inner_type,
    expected_row,
):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")

    conn = duckdb_session._conn
    conn.execute(f"CREATE OR REPLACE TABLE t_f32 AS SELECT * FROM (VALUES {rows_sql}) AS v(x, y)")
    if registered:
        duckdb_session.catalog.add_table("t_f32", duckdb_session.catalog.get_columns("t_f32"))

    bucket = f"{cast_kw}({cast_kw}({inner_val} AS {inner_type}) AS INT)"
    query = f"SELECT * FROM t_f32 PIVOT (MAX(x) FOR y IN ({bucket} AS b))"
    df = duckdb_session.sql(query, qualify=qualify)

    # Spark exports must preserve the original expression untouched (SQLGlot's optimizer may elide
    # a redundant inner DOUBLE cast on a float-annotated literal, but never folds the INT cast)
    spark_raw = df.sql(dialect="spark", optimize=False)
    assert f"AS {inner_type})" in spark_raw, spark_raw
    if SQLGLOT_VERSION < Version("30.24") or (registered and not qualify):
        spark_opt = df.sql(dialect="spark", optimize=True)
        if inner_type == "FLOAT":
            assert f"AS {inner_type})" in spark_opt, spark_opt
        else:
            assert inner_val in spark_opt, spark_opt

    assert [tuple(r) for r in df.collect()] == expected_row
    sqls = [df.sql(dialect="duckdb", optimize=False)]
    if SQLGLOT_VERSION < Version("30.24") or (registered and not qualify):
        sqls.extend([df.sql(dialect="duckdb"), df.sql(dialect="duckdb", optimize=True)])
    for sql in sqls:
        assert conn.execute(sql).fetchall() == expected_row

    # Native DuckDB control for DOUBLE 8.9999999 rounds to 9 (picking 3, not 7)
    if inner_type == "DOUBLE" and inner_val == "8.9999999" and not qualify and not registered:
        import duckdb

        if tuple(map(int, duckdb.__version__.split(".")[:2])) >= (2, 0):
            df_nat = duckdb_session.sql(query, dialect="duckdb", qualify=False)
            assert [tuple(r) for r in df_nat.collect()] == [(3,)]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
@pytest.mark.parametrize("cast_kw", ["CAST", "TRY_CAST"])
@pytest.mark.parametrize(
    "rows_sql, bucket_sql, expected_col",
    [
        ("(3.9::DOUBLE, 9), (7.9::DOUBLE, 1)", "ABS(-9)", "9"),
        ("(3.9::DOUBLE, 9), (7.9::DOUBLE, 1)", "ABS(1 - 10)", "9"),
        ("(3.9::DOUBLE, 9::BIGINT), (7.9::DOUBLE, 1::BIGINT)", "ABS(CAST(-9 AS BIGINT))", "9"),
    ],
)
def test_pivot_integer_cast_unaliased_abs_bucket_and_filter_aggregates(
    duckdb_session: DuckDBSession, qualify, registered, cast_kw, rows_sql, bucket_sql, expected_col
):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")

    conn = duckdb_session._conn
    conn.execute(f"CREATE OR REPLACE TABLE t_cabs AS SELECT * FROM (VALUES {rows_sql}) AS v(x, y)")
    if registered:
        duckdb_session.catalog.add_table("t_cabs", duckdb_session.catalog.get_columns("t_cabs"))

    q_star = f"SELECT * FROM t_cabs PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN ({bucket_sql}))"
    df = duckdb_session.sql(q_star, qualify=qualify)
    assert "ABS(" in df.sql(dialect="spark", optimize=False).upper()
    got = df.collect()
    assert [tuple(r) for r in got] == [(3,)]
    assert list(got[0].__fields__) == [expected_col]

    sqls = [df.sql(dialect="duckdb", optimize=False)]
    if SQLGLOT_VERSION < Version("30.24") or (registered and not qualify):
        sqls.extend([df.sql(dialect="duckdb"), df.sql(dialect="duckdb", optimize=True)])
    for sql in sqls:
        res = conn.execute(sql)
        assert res.fetchall() == [(3,)]
        assert [c[0] for c in res.description] == [expected_col]

    q_proj = (
        f"SELECT `{expected_col}` AS picked FROM t_cabs "
        f"PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN ({bucket_sql}))"
    )
    df_p = duckdb_session.sql(q_proj, qualify=qualify)
    assert "ABS(" in df_p.sql(dialect="spark", optimize=False).upper()
    assert [tuple(r) for r in df_p.collect()] == [(3,)]


def test_pivot_integer_cast_legacy_duckdb_first_stddev_median_filters(
    duckdb_session: DuckDBSession,
):
    conn = duckdb_session._conn
    conn.execute(
        "CREATE OR REPLACE TABLE t_cflt_ext AS SELECT * FROM "
        "(VALUES (8.9::DOUBLE, 10, 9), (2.9::DOUBLE, 1, 9), (3.9::DOUBLE, 2, 9)) AS v(x, z, y)"
    )
    df_f = duckdb_session.sql(
        "SELECT * FROM t_cflt_ext PIVOT (CAST(FIRST(x) FILTER (WHERE z < 5) AS INT) FOR y IN (9 AS b))",
        qualify=False,
    )
    assert [tuple(r) for r in df_f.collect()] == [(2,)]
    assert conn.execute(df_f.sql(dialect="duckdb", optimize=False)).fetchall() == [(2,)]

    conn.execute(
        "CREATE OR REPLACE TABLE t_cflt_fn AS SELECT * FROM "
        "(VALUES (8.9::DOUBLE, 10, 9), (NULL::DOUBLE, 1, 9), (3.9::DOUBLE, 2, 9)) AS v(x, z, y)"
    )
    df_fn = duckdb_session.sql(
        "SELECT * FROM t_cflt_fn PIVOT (CAST(FIRST(x) FILTER (WHERE z < 5) AS INT) FOR y IN (9 AS b))",
        qualify=False,
    )
    assert [tuple(r) for r in df_fn.collect()] == [(None,)]

    conn.execute(
        "CREATE OR REPLACE TABLE t_cflt_stat AS SELECT * FROM "
        "(VALUES (8.0::DOUBLE, 10, 9), (2.0::DOUBLE, 1, 9), (4.0::DOUBLE, 2, 9)) AS v(x, z, y)"
    )
    df_std = duckdb_session.sql(
        "SELECT * FROM t_cflt_stat PIVOT (CAST(STDDEV_POP(x) FILTER (WHERE z < 5) AS INT) FOR y IN (9 AS b))",
        qualify=False,
    )
    assert [tuple(r) for r in df_std.collect()] == [(1,)]
    assert conn.execute(df_std.sql(dialect="duckdb", optimize=False)).fetchall() == [(1,)]

    df_med = duckdb_session.sql(
        "SELECT * FROM t_cflt_stat PIVOT (CAST(MEDIAN(x) FILTER (WHERE z < 5) AS INT) FOR y IN (9 AS b))",
        qualify=False,
    )
    assert [tuple(r) for r in df_med.collect()] == [(3,)]
    assert conn.execute(df_med.sql(dialect="duckdb", optimize=False)).fetchall() == [(3,)]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
@pytest.mark.parametrize("cast_kw", ["CAST", "TRY_CAST"])
@pytest.mark.parametrize(
    "rows_sql, bucket_sql, expected_row",
    [
        (
            "(3.9::DOUBLE, CAST(0.333333 AS DECIMAL(17, 16))), "
            "(7.9::DOUBLE, CAST(0.3333333333333333 AS DECIMAL(17, 16))), "
            "(11.9::DOUBLE, CAST(NULL AS DECIMAL(17, 16)))",
            "1.0 / 3.0",
            [(3,)],
        ),
        ("(3.9::DOUBLE, 0.5), (7.9::DOUBLE, 0.4)", "1.0 / 2.0", [(3,)]),
        (
            "(3.9::DOUBLE, CAST(0.5 AS DOUBLE)), (7.9::DOUBLE, CAST(0.4 AS DOUBLE))",
            "1.0 / 2.0",
            [(3,)],
        ),
        (
            "(-3.9::DOUBLE, CAST(-0.25 AS DECIMAL(3, 2))), (7.9::DOUBLE, CAST(0.25 AS DECIMAL(3, 2)))",
            "-1.0 / 4.0",
            [(-3,)],
        ),
    ],
)
def test_pivot_integer_cast_with_decimal_pivot_keys(
    duckdb_session: DuckDBSession, qualify, registered, cast_kw, rows_sql, bucket_sql, expected_row
):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")

    conn = duckdb_session._conn
    conn.execute(f"CREATE OR REPLACE TABLE t_cdec AS SELECT * FROM (VALUES {rows_sql}) AS v(x, y)")
    if registered:
        duckdb_session.catalog.add_table("t_cdec", duckdb_session.catalog.get_columns("t_cdec"))

    query = f"SELECT * FROM t_cdec PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN ({bucket_sql} AS b))"
    df = duckdb_session.sql(query, qualify=qualify)
    assert bucket_sql in df.sql(dialect="spark", optimize=False)
    assert [tuple(r) for r in df.collect()] == expected_row
    sqls = [df.sql(dialect="duckdb", optimize=False)]
    if SQLGLOT_VERSION < Version("30.24") or (registered and not qualify):
        sqls.extend([df.sql(dialect="duckdb"), df.sql(dialect="duckdb", optimize=True)])
    for sql in sqls:
        assert conn.execute(sql).fetchall() == expected_row
        assert [(d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql}").fetchall()] == [
            ("b", "INTEGER")
        ]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
def test_pivot_integer_cast_first_ignore_nulls_and_wide_threshold_strategies(
    duckdb_session: DuckDBSession, qualify, registered
):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")

    conn = duckdb_session._conn
    conn.execute(
        "CREATE OR REPLACE TABLE t_cf5 AS SELECT * FROM "
        "(VALUES (8.9::DOUBLE, 10, 9), (CAST(NULL AS DOUBLE), 1, 9), "
        "(3.9::DOUBLE, 1, 9), (5.9::DOUBLE, 3, 9)) AS v(x, z, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_cf6 AS SELECT * FROM "
        "(VALUES (8.9::DOUBLE, 9), (2.9::DOUBLE, 9), (3.9::DOUBLE, 9)) AS v(x, y)"
    )
    if registered:
        duckdb_session.catalog.add_table("t_cf5", duckdb_session.catalog.get_columns("t_cf5"))
        duckdb_session.catalog.add_table("t_cf6", duckdb_session.catalog.get_columns("t_cf6"))

    # Finding 5 lifted cast: FIRST(x) FILTER (WHERE z < 5) IGNORE NULLS truncates 3.9 -> 3
    q_ign = (
        "SELECT * FROM t_cf5 PIVOT ("
        "CAST(FIRST(x) FILTER (WHERE z < 5) IGNORE NULLS AS INT) FOR y IN (9 AS b, 7 AS a))"
    )
    df_ign = duckdb_session.sql(q_ign, qualify=qualify)
    assert "IGNORE NULLS" in df_ign.sql(dialect="spark", optimize=False).upper()
    assert [tuple(r) for r in df_ign.collect()] == [(3, None)]
    sql_ign = df_ign.sql(dialect="duckdb", optimize=False)
    assert conn.execute(sql_ign).fetchall() == [(3, None)]
    assert [(d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql_ign}").fetchall()] == [
        ("b", "INTEGER"),
        ("a", "INTEGER"),
    ]

    # Ordinary FIRST (RESPECT NULLS) retains leading matching NULL with INTEGER schema
    q_res = (
        "SELECT * FROM t_cf5 PIVOT ("
        "CAST(FIRST(x) FILTER (WHERE z < 5) AS INT) FOR y IN (9 AS b, 7 AS a))"
    )
    df_res = duckdb_session.sql(q_res, qualify=qualify)
    assert [tuple(r) for r in df_res.collect()] == [(None, None)]
    sql_res = df_res.sql(dialect="duckdb", optimize=False)
    assert [(d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql_res}").fetchall()] == [
        ("b", "INTEGER"),
        ("a", "INTEGER"),
    ]

    # Finding 6 lifted cast across pivot_filter_threshold=1 and widths 20/21
    try:
        conn.execute("SET pivot_filter_threshold=1")
        df_t1 = duckdb_session.sql(
            "SELECT * FROM t_cf6 PIVOT ("
            "CAST(FIRST(x) FILTER (WHERE x < 4) AS INT) FOR y IN (9 AS k9, 10 AS k10))",
            qualify=qualify,
        )
        assert [tuple(r) for r in df_t1.collect()] == [(2, None)]
        sql_t1 = df_t1.sql(dialect="duckdb", optimize=False)
        assert conn.execute(sql_t1).fetchall() == [(2, None)]
        assert [(d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql_t1}").fetchall()] == [
            ("k9", "INTEGER"),
            ("k10", "INTEGER"),
        ]
    finally:
        conn.execute("SET pivot_filter_threshold=20")

    for width in (20, 21):
        in_list = ", ".join(f"{i} AS k{i}" for i in range(9, 9 + width))
        expected_vals = (2,) + (None,) * (width - 1)
        expected_nulls = (None,) * width
        expected_schema = [(f"k{i}", "INTEGER") for i in range(9, 9 + width)]

        df_w = duckdb_session.sql(
            f"SELECT * FROM t_cf6 PIVOT (CAST(FIRST(x) FILTER (WHERE x < 4) AS INT) FOR y IN ({in_list}))",
            qualify=qualify,
        )
        assert [tuple(r) for r in df_w.collect()] == [expected_vals]
        sql_w = df_w.sql(dialect="duckdb", optimize=False)
        assert conn.execute(sql_w).fetchall() == [expected_vals]
        assert [
            (d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql_w}").fetchall()
        ] == expected_schema

        df_wn = duckdb_session.sql(
            f"SELECT * FROM t_cf5 PIVOT (CAST(FIRST(x) FILTER (WHERE z < 5) AS INT) FOR y IN ({in_list}))",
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
@pytest.mark.parametrize("cast_kw", ["CAST", "TRY_CAST"])
def test_pivot_integer_cast_decimal_string_alias_and_float32_precision(
    duckdb_session: DuckDBSession, qualify, registered, cast_kw
):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")

    conn = duckdb_session._conn
    conn.execute(
        "CREATE OR REPLACE TABLE t_cdec_str AS SELECT * FROM "
        "(VALUES (3.9::DOUBLE, CAST(0.50 AS DECIMAL(3, 2))), "
        "(7.8::DOUBLE, CAST(0.20 AS DECIMAL(3, 2)))) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_ctxt_dist AS SELECT * FROM "
        "(VALUES (3.9::DOUBLE, '0.5'), (7.8::DOUBLE, '0.50')) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_cflt AS SELECT * FROM "
        "(VALUES (3.9::DOUBLE, CAST(0.1 AS FLOAT)), (7.8::DOUBLE, CAST(0.2 AS FLOAT))) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_cdbl AS SELECT * FROM "
        "(VALUES (3.9::DOUBLE, CAST(0.1 AS DOUBLE)), (7.8::DOUBLE, CAST(0.2 AS DOUBLE))) AS v(x, y)"
    )
    if registered:
        for tbl in ("t_cdec_str", "t_ctxt_dist", "t_cflt", "t_cdbl"):
            duckdb_session.catalog.add_table(tbl, duckdb_session.catalog.get_columns(tbl))

    for tbl, in_clause, expected, cols in (
        (
            "t_cdec_str",
            "'0.50' AS a, 0.20 AS b",
            [(3, 7)],
            [("a", "INTEGER"), ("b", "INTEGER")],
        ),
        (
            "t_cdec_str",
            "0.5 AS a, 0.50 AS b",
            [(3, 3)],
            [("a", "INTEGER"), ("b", "INTEGER")],
        ),
        (
            "t_ctxt_dist",
            "0.5 AS a, 0.50 AS b",
            [(3, 7)],
            [("a", "INTEGER"), ("b", "INTEGER")],
        ),
        (
            "t_cflt",
            "1.0 / 10.0 AS b",
            [(3,)],
            [("b", "INTEGER")],
        ),
        (
            "t_cflt",
            "0.1 AS a, 0.10 AS b, 0.10000000894069672 AS c",
            [(3, 3, None)],
            [("a", "INTEGER"), ("b", "INTEGER"), ("c", "INTEGER")],
        ),
        (
            "t_cdbl",
            "CAST(0.1 AS FLOAT) AS f, 1.0 / 10.0 AS d",
            [(None, 3)],
            [("f", "INTEGER"), ("d", "INTEGER")],
        ),
    ):
        q = f"SELECT * FROM {tbl} PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN ({in_clause}))"
        df = duckdb_session.sql(q, qualify=qualify)
        assert [tuple(r) for r in df.collect()] == expected
        sqls = [df.sql(dialect="duckdb", optimize=False)]
        if SQLGLOT_VERSION < Version("30.24") or (registered and not qualify):
            sqls.extend([df.sql(dialect="duckdb"), df.sql(dialect="duckdb", optimize=True)])
        for sql in sqls:
            assert conn.execute(sql).fetchall() == expected
            assert [(d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql}").fetchall()] == cols


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
@pytest.mark.parametrize("cast_kw", ["CAST", "TRY_CAST"])
def test_pivot_integer_cast_coalesce_first_filter_presence_separation(
    duckdb_session: DuckDBSession, qualify, registered, cast_kw
):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")

    conn = duckdb_session._conn
    conn.execute(
        "CREATE OR REPLACE TABLE t_ccf AS SELECT * FROM "
        "(VALUES (2.9::DOUBLE, 9), (3.9::DOUBLE, 9)) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_ccf3 AS SELECT * FROM "
        "(VALUES (CAST(NULL AS DOUBLE), 9), (6.9::DOUBLE, 10)) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_ccfg AS SELECT * FROM "
        "(VALUES (1, 2.9::DOUBLE, 9), (2, CAST(NULL AS DOUBLE), 9), (2, 6.9::DOUBLE, 10)) "
        "AS v(g, x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_ccfs AS SELECT * FROM "
        "(VALUES (2.9::DOUBLE, 'a', 9), (3.9::DOUBLE, 'b', 9)) AS v(x, s, y)"
    )
    if registered:
        for tbl in ("t_ccf", "t_ccf3", "t_ccfg", "t_ccfs"):
            duckdb_session.catalog.add_table(tbl, duckdb_session.catalog.get_columns(tbl))

    try:
        conn.execute("SET pivot_filter_threshold=1")
        df = duckdb_session.sql(
            f"SELECT * FROM t_ccf PIVOT ("
            f"{cast_kw}(COALESCE(FIRST(x) FILTER (WHERE x < 4), -1.9) AS INT) "
            "FOR y IN (9 AS k9, 10 AS k10))",
            qualify=qualify,
        )
        assert [tuple(r) for r in df.collect()] == [(2, None)]
        sql_raw = df.sql(dialect="duckdb", optimize=False)
        assert conn.execute(sql_raw).fetchall() == [(2, None)]
        assert [(d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql_raw}").fetchall()] == [
            ("k9", "INTEGER"),
            ("k10", "INTEGER"),
        ]

        df3 = duckdb_session.sql(
            f"SELECT * FROM t_ccf3 PIVOT ("
            f"{cast_kw}(COALESCE(FIRST(x) FILTER (WHERE x < 4), -1.9) AS INT) "
            "FOR y IN (9 AS k9, 10 AS k10, 11 AS k11))",
            qualify=qualify,
        )
        assert [tuple(r) for r in df3.collect()] == [(-1, -1, None)]

        df_g = duckdb_session.sql(
            f"SELECT * FROM t_ccfg PIVOT ("
            f"{cast_kw}(COALESCE(FIRST(x) FILTER (WHERE x < 4), -1.9) AS INT) "
            "FOR y IN (9 AS k9, 10 AS k10, 11 AS k11)) ORDER BY g",
            qualify=qualify,
        )
        assert [tuple(r) for r in df_g.collect()] == [(1, 2, None, None), (2, -1, -1, None)]

        df_s = duckdb_session.sql(
            f"SELECT * FROM t_ccfs PIVOT ("
            f"{cast_kw}(COALESCE(FIRST(x) FILTER (WHERE x < 4), -1.9) AS INT) AS c1, "
            "MAX(s) AS m FOR y IN (9 AS k9, 10 AS k10))",
            qualify=qualify,
        )
        assert [tuple(r) for r in df_s.collect()] == [(2, "b", -1, None)]
    finally:
        conn.execute("SET pivot_filter_threshold=20")


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
@pytest.mark.parametrize("cast_kw", ["CAST", "TRY_CAST"])
def test_pivot_integer_cast_float_labels_and_wide_count_bigint(
    duckdb_session: DuckDBSession, qualify, registered, cast_kw
):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")

    conn = duckdb_session._conn
    conn.execute(
        "CREATE OR REPLACE TABLE t_cfd21 AS SELECT * FROM "
        "(VALUES (3.9::DOUBLE, CAST(0.1 AS DECIMAL(2, 1))), (7.9::DOUBLE, CAST(0.2 AS DECIMAL(2, 1)))) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_cfd2018 AS SELECT * FROM "
        "(VALUES (3.9::DOUBLE, CAST(0.100000000000000000 AS DECIMAL(20, 18))), "
        "(7.9::DOUBLE, CAST(0.100000001490116120 AS DECIMAL(20, 18)))) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_cftxt AS SELECT * FROM "
        "(VALUES (3.9::DOUBLE, '0.1'), (7.9::DOUBLE, '0.10000000149011612')) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_cfwc AS SELECT * FROM "
        "(VALUES (2.9::DOUBLE, 9), (3.9::DOUBLE, 10), (CAST(NULL AS DOUBLE), 11)) AS v(x, y)"
    )
    if registered:
        for tbl in ("t_cfd21", "t_cfd2018", "t_cftxt", "t_cfwc"):
            duckdb_session.catalog.add_table(tbl, duckdb_session.catalog.get_columns(tbl))

    def _assert_all(q, expected, cols):
        df = duckdb_session.sql(q, qualify=qualify)
        assert [tuple(r) for r in df.collect()] == expected
        sqls = [df.sql(dialect="duckdb", optimize=False)]
        if SQLGLOT_VERSION < Version("30.24") or (registered and not qualify):
            sqls.extend([df.sql(dialect="duckdb"), df.sql(dialect="duckdb", optimize=True)])
        for sql in sqls:
            assert conn.execute(sql).fetchall() == expected
            assert [(d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql}").fetchall()] == cols

    # FLOAT label on DECIMAL(2,1) and DECIMAL(20,18) with lifted truncating integer cast
    _assert_all(
        f"SELECT * FROM t_cfd21 PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN (CAST(0.1 AS FLOAT) AS b))",
        [(3,)],
        [("b", "INTEGER")],
    )
    _assert_all(
        f"SELECT * FROM t_cfd21 PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN (TRY_CAST(0.1 AS FLOAT) AS b))",
        [(3,)],
        [("b", "INTEGER")],
    )
    _assert_all(
        f"SELECT * FROM t_cfd2018 PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN (CAST(0.1 AS FLOAT) AS f, CAST(0.1 AS DOUBLE) AS d))",
        [(7, 3)],
        [("f", "INTEGER"), ("d", "INTEGER")],
    )
    # FLOAT label vs long text key + unaliased '0.1' name with lifted truncating integer cast
    _assert_all(
        f"SELECT * FROM t_cftxt PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN (CAST(0.1 AS FLOAT) AS b, '0.10000000149011612' AS c))",
        [(3, 7)],
        [("b", "INTEGER"), ("c", "INTEGER")],
    )
    _assert_all(
        f"SELECT * FROM t_cftxt PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN (CAST(0.1 AS FLOAT)))",
        [(3,)],
        [("0.1", "INTEGER")],
    )
    # Wide COUNT + lifted truncating integer cast preserves BIGINT for COUNT and INTEGER for CAST
    try:
        conn.execute("SET pivot_filter_threshold=1")
        _assert_all(
            f"SELECT * FROM t_cfwc PIVOT (COUNT(x) AS n, {cast_kw}(MAX(x) AS INT) AS m "
            "FOR y IN (9 AS a, 10 AS b, 11 AS c, 12 AS d))",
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
    finally:
        conn.execute("SET pivot_filter_threshold=20")


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("registered", [False, True])
@pytest.mark.parametrize("cast_kw", ["CAST", "TRY_CAST"])
def test_pivot_integer_cast_scientific_notation_and_negative_zero(
    duckdb_session: DuckDBSession, qualify, registered, cast_kw
):
    if qualify and not registered and SQLGLOT_VERSION >= Version("30.24"):
        pytest.skip("SQLGlot 30.24+ rejects unregistered PIVOT during qualification")

    conn = duckdb_session._conn
    conn.execute(
        "CREATE OR REPLACE TABLE t_r12_f_decoy AS "
        "SELECT * FROM (VALUES (7.9::DOUBLE, '1.2345679E8')) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_r12_f AS "
        "SELECT * FROM (VALUES (3.9::DOUBLE, '1.23456792E8'), (7.9::DOUBLE, '1.2345679E8')) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_r12_min AS "
        "SELECT * FROM (VALUES (3.9::DOUBLE, '1.17549435E-38'), (7.9::DOUBLE, '1.1754944E-38')) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_r12_d AS "
        "SELECT * FROM (VALUES (3.9::DOUBLE, '9.999999999999999E22'), (7.9::DOUBLE, '1.0E23')) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_r12_dec38 AS SELECT * FROM (VALUES "
        "(3.9::DOUBLE, CAST(99999999999999990000000 AS DECIMAL(38, 0))), "
        "(7.9::DOUBLE, CAST(100000000000000000000000 AS DECIMAL(38, 0)))) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_r12_z_txt AS "
        "SELECT * FROM (VALUES (3.9::DOUBLE, '-0.0'), (7.9::DOUBLE, '0.0')) AS v(x, y)"
    )
    conn.execute(
        "CREATE OR REPLACE TABLE t_r12_z_flt AS "
        "SELECT * FROM (VALUES (3.9::DOUBLE, CAST('-0.0' AS FLOAT)), (7.9::DOUBLE, CAST('0.0' AS FLOAT))) AS v(x, y)"
    )
    if registered:
        for tbl in (
            "t_r12_f_decoy",
            "t_r12_f",
            "t_r12_min",
            "t_r12_d",
            "t_r12_dec38",
            "t_r12_z_txt",
            "t_r12_z_flt",
        ):
            duckdb_session.catalog.add_table(tbl, duckdb_session.catalog.get_columns(tbl))

    def _assert_all(q, expected, cols):
        df = duckdb_session.sql(q, qualify=qualify)
        assert [tuple(r) for r in df.collect()] == expected
        sqls = [df.sql(dialect="duckdb", optimize=False)]
        if SQLGLOT_VERSION < Version("30.24") or (registered and not qualify):
            sqls.extend([df.sql(dialect="duckdb"), df.sql(dialect="duckdb", optimize=True)])
        for sql in sqls:
            assert conn.execute(sql).fetchall() == expected
            assert [(d[0], d[1]) for d in conn.execute(f"DESCRIBE {sql}").fetchall()] == cols

    # Issue A with lifted truncating integer casts
    _assert_all(
        f"SELECT * FROM t_r12_f_decoy PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN (CAST(123456789 AS FLOAT) AS a))",
        [(None,)],
        [("a", "INTEGER")],
    )
    _assert_all(
        f"SELECT * FROM t_r12_f PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN (CAST(123456789 AS FLOAT) AS a, '1.2345679E8' AS b))",
        [(3, 7)],
        [("a", "INTEGER"), ("b", "INTEGER")],
    )
    _assert_all(
        f"SELECT * FROM t_r12_min PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN (CAST(1.17549435e-38 AS FLOAT) AS a, '1.1754944E-38' AS b))",
        [(3, 7)],
        [("a", "INTEGER"), ("b", "INTEGER")],
    )
    _assert_all(
        f"SELECT * FROM t_r12_d PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN (CAST(1e23 AS DOUBLE) AS a, '1.0E23' AS b))",
        [(3, 7)],
        [("a", "INTEGER"), ("b", "INTEGER")],
    )
    _assert_all(
        f"SELECT * FROM t_r12_dec38 PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN ("
        "CAST(1e23 AS DOUBLE) AS d, CAST(100000000000000000000000 AS DECIMAL(38, 0)) AS exact_dec))",
        [(3, 7)],
        [("d", "INTEGER"), ("exact_dec", "INTEGER")],
    )

    # Issue B with lifted truncating integer casts
    _assert_all(
        f"SELECT * FROM t_r12_z_txt PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN ({cast_kw}('-0.0' AS FLOAT) AS a))",
        [(3,)],
        [("a", "INTEGER")],
    )
    _assert_all(
        f"SELECT * FROM t_r12_z_txt PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN ({cast_kw}('-0.0' AS DOUBLE) AS a))",
        [(3,)],
        [("a", "INTEGER")],
    )
    _assert_all(
        f"SELECT * FROM t_r12_z_txt PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN ("
        f"{cast_kw}('-0.0' AS FLOAT) AS neg, {cast_kw}('0.0' AS FLOAT) AS pos))",
        [(3, 7)],
        [("neg", "INTEGER"), ("pos", "INTEGER")],
    )
    _assert_all(
        f"SELECT * FROM t_r12_z_txt PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN ("
        f"{cast_kw}('0.0' AS FLOAT) AS pos, {cast_kw}('-0.0' AS FLOAT) AS neg))",
        [(7, 3)],
        [("pos", "INTEGER"), ("neg", "INTEGER")],
    )
    _assert_all(
        f"SELECT * FROM t_r12_z_txt PIVOT ({cast_kw}(MAX(x) AS INT) FOR y IN (CAST(-0.0 AS FLOAT) AS a))",
        [(7,)],
        [("a", "INTEGER")],
    )
    _assert_all(
        f"SELECT * FROM t_r12_z_flt PIVOT (COUNT(x) AS n, {cast_kw}(MAX(x) AS INT) AS m "
        f"FOR y IN ({cast_kw}('-0.0' AS FLOAT) AS neg, {cast_kw}('0.0' AS FLOAT) AS pos))",
        [(2, 7, 2, 7)],
        [("neg_n", "BIGINT"), ("neg_m", "INTEGER"), ("pos_n", "BIGINT"), ("pos_m", "INTEGER")],
    )
