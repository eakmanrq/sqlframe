import pytest
from sqlglot import expressions as exp
from sqlglot import parse_one

from sqlframe.duckdb import DuckDBSession
from sqlframe.duckdb import functions as F


@pytest.mark.parametrize("accessor", ["getItem", "getitem", "element_at"])
@pytest.mark.parametrize("key, expected", [(10, 1), (0, 7), (-1, 9), (11, None)])
@pytest.mark.parametrize("column_key", [False, True])
def test_integer_map_key_lookup(accessor, key, expected, column_key):
    session = DuckDBSession()
    session._conn.execute("CREATE TABLE maps AS SELECT MAP {10: 1, 0: 7, -1: 9} AS m")
    df = session.table("maps").withColumn("key", F.lit(key))
    lookup_key = F.col("key") if column_key else key
    if accessor == "element_at":
        value = F.element_at("m", lookup_key)
    elif accessor == "getitem":
        value = F.col("m")[lookup_key]
    else:
        value = F.col("m").getItem(lookup_key)

    assert df.select(value.alias("v")).collect() == [(expected,)]


def test_nested_integer_map_key_lookup():
    session = DuckDBSession()
    session._conn.execute("CREATE TABLE maps AS SELECT MAP {10: MAP {0: [4, 5]}} AS m")
    df = session.table("maps")

    assert df.select(F.col("m")[10][0][1].alias("v")).collect() == [(5,)]


def test_array_indexing_preserves_api_offsets():
    session = DuckDBSession()
    df = session.range(1).select(F.lit([4, 5, 6]).alias("a"))

    assert df.select(
        F.col("a")[0], F.col("a").getItem(1), F.element_at("a", 1), F.element_at("a", -1)
    ).collect() == [(4, 5, 4, 6)]


@pytest.mark.parametrize("optimize", [False, True])
def test_indexing_array_functions_with_unknown_return_type(optimize):
    session = DuckDBSession()
    df = session.createDataFrame([([4, 5, 6],)], ["a"])
    result = df.select(
        F.slice("a", 1, 2)[0].alias("first"),
        F.expr("list_reverse(a)[1]").alias("second"),
    )

    sql = result.sql(dialect="duckdb", optimize=optimize)
    assert session._conn.execute(sql).fetchall() == [(4, 5)]


@pytest.mark.parametrize("alias_map", [False, True])
def test_mixed_map_array_lookup_with_unaliased_projection(alias_map):
    session = DuckDBSession()
    session._conn.execute("CREATE TABLE containers AS SELECT MAP {10: 1, 11: 2} AS m, [4, 5] AS a")
    df = session.table("containers")
    map_value = F.col("m")[10]
    array_value = F.col("a")[0]
    if alias_map:
        map_value = map_value.alias("value")
    else:
        array_value = array_value.alias("value")

    assert df.select(map_value, array_value).collect() == [(1, 4)]


@pytest.mark.parametrize("optimize", [False, True])
def test_map_from_array_columns_lookup(optimize):
    session = DuckDBSession()
    df = session.range(1).select(F.lit([10, 0]).alias("k"), F.lit([1, 7]).alias("v"))
    result = df.select(F.map_from_arrays("k", "v").getItem(10).alias("value"))

    assert session._conn.execute(result.sql(dialect="duckdb", optimize=optimize)).fetchall() == [
        (1,)
    ]
    assert result.collect() == [(1,)]


@pytest.mark.parametrize("optimize", [False, True])
@pytest.mark.parametrize("accessor", ["getItem", "getitem", "element_at", "chained"])
@pytest.mark.parametrize("key, expected", [(10, 1), (0, 7), (-1, 9), (11, None)])
def test_map_from_entries_lookup(optimize, accessor, key, expected):
    session = DuckDBSession()
    df = session.sql(
        "SELECT array(struct(10 AS k, 1 AS v), struct(0 AS k, 7 AS v), struct(-1 AS k, 9 AS v)) AS data"
    )
    if accessor == "chained":
        result = df.select(F.map_from_entries("data").alias("m")).select(
            F.col("m")[key].alias("value")
        )
    elif accessor == "element_at":
        result = df.select(F.element_at(F.map_from_entries("data"), key).alias("value"))
    elif accessor == "getitem":
        result = df.select(F.map_from_entries("data")[key].alias("value"))
    else:
        result = df.select(F.map_from_entries("data").getItem(key).alias("value"))

    assert session._conn.execute(result.sql(dialect="duckdb", optimize=optimize)).fetchall() == [
        (expected,)
    ]
    assert result.collect() == [(expected,)]


@pytest.mark.parametrize("optimize", [False, True])
def test_map_from_entries_nested_container_lookup(optimize):
    session = DuckDBSession()
    df_array_val = session.sql("SELECT array(struct(10 AS k, array(4, 5) AS v)) AS data")
    direct_array = df_array_val.select(F.map_from_entries("data")[10][1].alias("value"))
    chained_array = df_array_val.select(F.map_from_entries("data").alias("m")).select(
        F.col("m")[10][1].alias("value")
    )

    for result in (direct_array, chained_array):
        assert session._conn.execute(
            result.sql(dialect="duckdb", optimize=optimize)
        ).fetchall() == [(5,)]
        assert result.collect() == [(5,)]

    df_map_val = session.sql("SELECT array(struct(10 AS k, map(0, array(4, 5)) AS v)) AS data")
    direct_map = df_map_val.select(F.map_from_entries("data")[10][0][1].alias("value"))
    chained_map = df_map_val.select(F.map_from_entries("data").alias("m")).select(
        F.col("m")[10][0][1].alias("value")
    )

    for result in (direct_map, chained_map):
        assert session._conn.execute(
            result.sql(dialect="duckdb", optimize=optimize)
        ).fetchall() == [(5,)]
        assert result.collect() == [(5,)]

    session._conn.execute(
        "CREATE TABLE entries AS SELECT [{'k': 10, 'v': MAP {0: [4, 5]}}] AS data"
    )
    table_result = (
        session.table("entries")
        .select(F.map_from_entries("data").alias("m"))
        .select(F.col("m")[10][0][1].alias("value"))
    )
    assert session._conn.execute(
        table_result.sql(dialect="duckdb", optimize=optimize)
    ).fetchall() == [(5,)]
    assert table_result.collect() == [(5,)]


@pytest.mark.parametrize("optimize", [False, True])
@pytest.mark.parametrize("aliased", [False, True])
@pytest.mark.parametrize("key, expected", [(9, 99), (10, 42), (11, None), (0, 7), (-1, 5)])
def test_try_element_at_map_from_entries_lookup(optimize, aliased, key, expected):
    session = DuckDBSession()
    df = session.sql(
        "SELECT array("
        "struct(9 AS k, 99 AS v), "
        "struct(10 AS k, 42 AS v), "
        "struct(0 AS k, 7 AS v), "
        "struct(-1 AS k, 5 AS v)"
        ") AS data"
    )
    if aliased:
        result = df.select(F.map_from_entries("data").alias("m")).select(
            F.try_element_at("m", F.lit(key)).alias("value")
        )
    else:
        result = df.select(F.try_element_at(F.map_from_entries("data"), F.lit(key)).alias("value"))

    assert session._conn.execute(result.sql(dialect="duckdb", optimize=optimize)).fetchall() == [
        (expected,)
    ]
    assert result.collect() == [(expected,)]


@pytest.mark.parametrize("optimize", [False, True])
def test_try_element_at_array_positions(optimize):
    session = DuckDBSession()
    df = session.createDataFrame([(["a", "b", "c"],)], ["data"])
    result = df.select(
        F.try_element_at(df.data, F.lit(1)).alias("first"),
        F.try_element_at(df.data, F.lit(-1)).alias("last"),
    )

    assert session._conn.execute(result.sql(dialect="duckdb", optimize=optimize)).fetchall() == [
        ("a", "c")
    ]
    assert result.collect() == [("a", "c")]


@pytest.mark.parametrize("optimize", [False, True])
def test_duckdb_sql_input_map_and_array_lookup(optimize):
    import sqlglot

    session = DuckDBSession()
    m = "map_from_entries([{'k': 9, 'v': 99}, {'k': 10, 'v': 42}])"
    cases = [
        (session.sql(f"SELECT {m}[10] AS v", dialect="duckdb"), [(42,)]),
        (session.sql(f"SELECT m[10] AS v FROM (SELECT {m} AS m) t", dialect="duckdb"), [(42,)]),
        (
            session.sql(f"WITH c AS (SELECT {m} AS m) SELECT m[10] AS v FROM c", dialect="duckdb"),
            [(42,)],
        ),
        (
            session.sql(
                f"WITH x AS (SELECT {m} AS m), y AS (SELECT * FROM x) SELECT m[10] AS v FROM y",
                dialect="duckdb",
            ),
            [(42,)],
        ),
        (
            session.sql(
                f"WITH x AS (SELECT {m} AS m), y AS (SELECT * FROM x) SELECT m[10] AS v FROM y",
                dialect="duckdb",
                qualify=False,
            ),
            [(42,)],
        ),
        (session.sql(f"SELECT {m} AS m, m[10] AS v", dialect="duckdb").select("v"), [(42,)]),
        (session.sql(f"SELECT [4, 5][1] AS a, {m}[10] AS v", dialect="duckdb"), [(4, 42)]),
        (
            session.sql(
                "SELECT m[10][0][2] AS v, [4, 5][1] AS a FROM ("
                "SELECT map_from_entries([{'k': 10, 'v': MAP([0, 1], [[4, 5], [6, 7]])}]) AS m"
                ") t",
                dialect="duckdb",
            ),
            [(5, 4)],
        ),
        (session.sql(f"SELECT {m}[?] AS v", dialect="duckdb", args=[10]), [(42,)]),
        (session.sql(f"SELECT {m}[10] AS v", dialect="duckdb", args=[]), [(42,)]),
        (
            session.sql(
                "SELECT map_from_entries([{'k': 9, 'v': 99}, {'k': 10, 'v': $val}])[10] AS v",
                dialect="duckdb",
                args={"val": 42},
            ),
            [(42,)],
        ),
        (
            session.sql(
                sqlglot.parse_one(f"SELECT {m}[10] AS v", read="duckdb"),
                dialect="duckdb",
            ),
            [(42,)],
        ),
        (
            session.sql(
                sqlglot.parse_one(
                    "SELECT map_from_entries([{'k': 9, 'v': 99}, {'k': 10, 'v': $val}])[10] AS v",
                    read="duckdb",
                ),
                dialect="duckdb",
                args={"val": 42},
            ),
            [(42,)],
        ),
        (session.sql("SELECT [42, 99][?] AS v", dialect="duckdb", args=[1]), [(42,)]),
        (
            session.sql(
                sqlglot.parse_one("SELECT [42, 99][1] AS v", read="duckdb"),
                dialect="duckdb",
            ),
            [(42,)],
        ),
        (session.sql(f"SELECT {m}[k] AS v FROM (SELECT 10 AS k) q", dialect="duckdb"), [(42,)]),
        (
            session.sql(
                "SELECT a[i] AS v FROM (SELECT [40, 50] AS a, 1 AS i) q",
                dialect="duckdb",
            ),
            [(40,)],
        ),
    ]
    for df, expected in cases:
        assert session._conn.execute(df.sql(dialect="duckdb", optimize=optimize)).fetchall() == (
            expected
        )
        assert df.collect() == expected

    session.sql(f"SELECT {m} AS m", dialect="duckdb").createOrReplaceTempView("duckdb_maps")
    for tv_query in (
        "SELECT m[10] AS v, [4, 5][1] AS a FROM duckdb_maps",
        "SELECT duckdb_maps.m[10] AS v, [4, 5][1] AS a FROM duckdb_maps",
    ):
        tv_df = session.sql(tv_query, dialect="duckdb")
        assert session._conn.execute(tv_df.sql(dialect="duckdb", optimize=optimize)).fetchall() == [
            (42, 4)
        ]
        assert tv_df.collect() == [(42, 4)]


@pytest.mark.parametrize("optimize", [False, True])
def test_duckdb_sql_input_dml_with_cte(optimize):
    session = DuckDBSession()
    m = "map_from_entries([{'k': 9, 'v': 99}, {'k': 10, 'v': 42}])"

    session._conn.execute("CREATE TABLE sink (v INT)")
    insert_df = session.sql(
        f"INSERT INTO sink WITH c AS (SELECT {m} AS m) SELECT m[10] AS v FROM c",
        dialect="duckdb",
    )
    session._conn.execute(insert_df.sql(dialect="duckdb", optimize=optimize))
    assert session._conn.execute("SELECT v FROM sink").fetchall() == [(42,)]

    ctas_df = session.sql(
        f"CREATE TABLE ctas_sink AS WITH c AS (SELECT {m} AS m) SELECT m[10] AS v FROM c",
        dialect="duckdb",
    )
    session._conn.execute(ctas_df.sql(dialect="duckdb", optimize=optimize))
    assert session._conn.execute("SELECT v FROM ctas_sink").fetchall() == [(42,)]


@pytest.mark.parametrize("optimize", [False, True])
def test_mixed_dialect_map_from_entries_composition(optimize):
    session = DuckDBSession()
    base = session.sql("SELECT array(struct(9 AS k, 99 AS v), struct(10 AS k, 42 AS v)) AS data")
    base.createOrReplaceTempView("t")

    a = session.sql("SELECT map_from_entries(data)[10] AS v FROM t", dialect="duckdb")
    b = session.sql("SELECT map_from_entries(data)[9] AS v FROM t", dialect="spark")

    for df, expected in [
        (a, [(42,)]),
        (b, [(99,)]),
        (a.union(b), [(42,), (99,)]),
        (b.union(a), [(99,), (42,)]),
    ]:
        assert session._conn.execute(df.sql(dialect="duckdb", optimize=optimize)).fetchall() == (
            expected
        )
        assert df.collect() == expected

    a.createOrReplaceTempView("a")
    b.createOrReplaceTempView("b")
    joined = session.sql("SELECT a.v AS av, b.v AS bv FROM a CROSS JOIN b")
    assert session._conn.execute(joined.sql(dialect="duckdb", optimize=optimize)).fetchall() == [
        (42, 99)
    ]
    assert joined.collect() == [(42, 99)]


@pytest.mark.parametrize("optimize", [False, True])
@pytest.mark.parametrize(
    "query",
    [
        "SELECT [{'k': 10, 'v': map([0, 1], [42, 99])}, {'v': map([0, 1], [71, 72]), 'k': 11}] AS data",
        "SELECT [{'k': 5, 'v': NULL}, {'v': map([0, 1], [42, 99]), 'k': 10}] AS data",
        "SELECT [{'k': 10, 'v': map([0, 1], [42, 99])}, {'v': NULL, 'k': 5}] AS data",
        "SELECT [{'k': 5, 'v': NULL}, {'v': [42, 99], 'k': 10}] AS data",
    ],
)
def test_map_from_entries_reordered_named_structs(optimize, query):
    session = DuckDBSession()
    df = session.sql(query, dialect="duckdb")
    direct = df.select(F.map_from_entries("data")[10][0].alias("v"))
    chained = df.select(F.map_from_entries("data").alias("m")).select(F.col("m")[10][0].alias("v"))

    for result in (direct, chained):
        assert session._conn.execute(
            result.sql(dialect="duckdb", optimize=optimize)
        ).fetchall() == [(42,)]
        assert result.collect() == [(42,)]


@pytest.mark.parametrize("optimize", [False, True])
def test_map_entries_roundtrip_nested_lookup(optimize):
    session = DuckDBSession()
    session._conn.execute(
        "CREATE TABLE nested_maps AS "
        "SELECT MAP {10: MAP {0: 42, 1: 99}} AS m, MAP {10: [42, 99]} AS ma"
    )
    df = session.table("nested_maps")

    direct_map = df.select(F.map_from_entries(F.map_entries("m"))[10][0].alias("v"))
    projected_map = (
        df.select(F.map_entries("m").alias("entries"))
        .select(F.map_from_entries("entries").alias("m2"))
        .select(F.col("m2")[10][0].alias("v"))
    )
    direct_array = df.select(F.map_from_entries(F.map_entries("ma"))[10][0].alias("v"))
    projected_array = (
        df.select(F.map_entries("ma").alias("entries"))
        .select(F.map_from_entries("entries").alias("ma2"))
        .select(F.col("ma2")[10][0].alias("v"))
    )

    for result in (direct_map, projected_map, direct_array, projected_array):
        assert session._conn.execute(
            result.sql(dialect="duckdb", optimize=optimize)
        ).fetchall() == [(42,)]
        assert result.collect() == [(42,)]


@pytest.mark.parametrize("optimize", [False, True])
@pytest.mark.parametrize(
    "query",
    [
        "SELECT array(struct(5 AS k, NULL AS v), struct(10 AS k, map(0, 42, 1, 99) AS v)) AS data",
        "SELECT array(struct(10 AS k, map(0, 42, 1, 99) AS v), struct(5 AS k, NULL AS v)) AS data",
        "SELECT array(struct(5 AS k, NULL AS v), struct(10 AS k, array(42, 99) AS v)) AS data",
    ],
)
def test_map_from_entries_null_sibling_container_lookup(optimize, query):
    session = DuckDBSession()
    df = session.sql(query)
    direct = df.select(F.map_from_entries("data")[10][0].alias("v"))
    chained = df.select(F.map_from_entries("data").alias("m")).select(F.col("m")[10][0].alias("v"))

    for result in (direct, chained):
        assert session._conn.execute(
            result.sql(dialect="duckdb", optimize=optimize)
        ).fetchall() == [(42,)]
        assert result.collect() == [(42,)]


@pytest.mark.parametrize("optimize", [False, True])
def test_bitwise_not_preserves_precedence_in_generated_sql(optimize):
    session = DuckDBSession()
    df = session.createDataFrame([(1, 0), (2, 1), (3, 3), (4, -1), (5, None)], ["id", "a"])
    result = df.select(
        "id",
        (F.bitwise_not("a") + 1).alias("bnot_add"),
        (F.bitwise_not("a") * 2).alias("bnot_mul"),
        (F.bitwise_not(F.expr("a + 1")) * 2).alias("bnot_expr_mul"),
        F.bitwise_not(F.bitwise_not("a")).alias("bnot_nested"),
        F.bitwise_not(F.lit(-1)).alias("bnot_neg_lit"),
        (-F.bitwise_not("a")).alias("neg_bnot"),
    ).orderBy("id")

    expected = [
        (0, -2, -4, 0, 0, 1),
        (-1, -4, -6, 1, 0, 2),
        (-3, -8, -10, 3, 0, 4),
        (1, 0, -2, -1, 0, 0),
        (None, None, None, None, 0, None),
    ]
    assert [tuple(r)[1:] for r in result.collect()] == expected
    duck_sql = result.sql(dialect="duckdb", optimize=optimize)
    assert [tuple(r)[1:] for r in session._conn.execute(duck_sql).fetchall()] == expected

    pg_sql = result.sql(dialect="postgres", optimize=optimize)
    assert "~~" not in pg_sql
    assert "~-1" not in pg_sql
    assert "-~" not in pg_sql


@pytest.mark.parametrize("optimize", [False, True])
def test_concatenated_array_indexing_preserves_array_offsets(optimize):
    session = DuckDBSession()
    df = session.createDataFrame([([4, 5], [77, 81], "hi", "lo")], ["a", "b", "s1", "s2"])
    result = df.select(
        F.expr("a || b")[0].alias("v0"),
        F.expr("a || b")[1].alias("v1"),
        F.expr("a || b")[2].alias("v2"),
        F.expr("s1 || s2").alias("str_cat"),
    )

    assert [tuple(r) for r in result.collect()] == [(4, 5, 77, "hilo")]
    duck_sql = result.sql(dialect="duckdb", optimize=optimize)
    assert session._conn.execute(duck_sql).fetchall() == [(4, 5, 77, "hilo")]

    for dialect in ("postgres", "clickhouse", "trino"):
        sql = result.sql(dialect=dialect, optimize=optimize)
        assert "[1]" in sql
        assert "[2]" in sql
        assert "[3]" in sql
        assert "[0]" not in sql

    trino_sql = result.sql(dialect="trino", optimize=optimize)
    string_expr = parse_one(trino_sql, read="trino").expressions[-1].unalias()
    assert isinstance(string_expr, (exp.Concat, exp.DPipe))
    assert [col.name for col in string_expr.find_all(exp.Column)] == ["s1", "s2"]
    assert 'CAST("a" AS VARCHAR)' not in trino_sql
    assert 'CAST("a1"."a" AS ARRAY(BIGINT)) AS VARCHAR' not in trino_sql

    # Chained via CTE (tests optimizer subquery merging too)
    cte_result = df.select(F.expr("a || b").alias("ab")).select(
        F.col("ab")[0].alias("v0"),
        F.col("ab")[1].alias("v1"),
    )
    assert [tuple(r) for r in cte_result.collect()] == [(4, 5)]
    assert session._conn.execute(
        cte_result.sql(dialect="duckdb", optimize=optimize)
    ).fetchall() == [(4, 5)]


@pytest.mark.parametrize("optimize", [False, True])
def test_concat_function_indexing_uses_whole_array(optimize):
    session = DuckDBSession()
    df = session.createDataFrame([([4, 5], [77, 81], {1: "uno"})], ["a", "b", "m"])
    with_constants = F.concat("a", F.array(F.lit(6), F.lit(7)))
    result = df.where(with_constants[2] == 6).select(
        F.concat("a", "b")[1].alias("columns"),
        with_constants[0].alias("first"),
        with_constants[2].alias("constant"),
        F.concat(F.array("m"), F.array("m"))[1][1].alias("map_key"),
        F.concat(F.col("m")[1], F.lit("!")).alias("text"),
    )

    expected = [(5, 4, 6, "uno", "uno!")]
    assert [tuple(r) for r in result.collect()] == expected
    duck_sql = result.sql(dialect="duckdb", optimize=optimize)
    assert session._conn.execute(duck_sql).fetchall() == expected


@pytest.mark.parametrize("optimize", [False, True])
def test_lookups_in_functions_that_sqlglot_types_again(optimize):
    # SQLGlot's generator does that for these functions, and before 30.41 it forgot the types.
    session = DuckDBSession()
    df = session.createDataFrame([([4, 5], [77, 81], {1: 6, 2: 8})], ["a", "b", "m"])
    result = df.select(
        F.bit_and(F.col("m")[1]).alias("map_key"),
        F.bit_or(F.concat("a", "b")[1]).alias("position"),
    )

    assert [tuple(r) for r in result.collect()] == [(6, 5)]
    duck_sql = result.sql(dialect="duckdb", optimize=optimize)
    assert session._conn.execute(duck_sql).fetchall() == [(6, 5)]


@pytest.mark.parametrize("optimize", [False, True])
def test_case_and_cast_array_indexing_and_isnull_expr(optimize):
    session = DuckDBSession()
    df = session.createDataFrame(
        [
            (1, [4, 5], [77, 81], True),
            (2, [4, 5], [77, 81], None),
        ],
        ["id", "a", "b", "flag"],
    )
    result = df.select(
        "id",
        F.when(F.lit(True), F.col("a")).otherwise(F.col("b"))[0].alias("case_idx"),
        F.col("a").cast("ARRAY<BIGINT>")[1].alias("cast_idx"),
        F.isnull(F.expr("flag OR id > 1")).alias("expr_isnull"),
    ).orderBy("id")

    expected = [(4, 5, False), (4, 5, False)]
    assert [tuple(r)[1:] for r in result.collect()] == expected
    assert [
        tuple(r)[1:]
        for r in session._conn.execute(result.sql(dialect="duckdb", optimize=optimize)).fetchall()
    ] == expected

    pg_sql = result.sql(dialect="postgres", optimize=optimize, pretty=False)
    assert ')[1] AS "case_idx"' in pg_sql
    assert ')[2] AS "cast_idx"' in pg_sql
    parsed_pg = parse_one(pg_sql, read="postgres")
    brackets = list(parsed_pg.find_all(exp.Bracket))
    assert len(brackets) == 2
    assert all(isinstance(b.this, exp.Paren) for b in brackets)

    null_df = session.createDataFrame([(1, 1, True), (2, 1, None)], ["id", "x", "flag"])
    null_res = null_df.select("id", F.isnull(F.expr("flag OR x > 2")).alias("is_null")).orderBy(
        "id"
    )
    assert [tuple(r)[1:] for r in null_res.collect()] == [(False,), (True,)]
    assert [
        tuple(r)[1:]
        for r in session._conn.execute(null_res.sql(dialect="duckdb", optimize=optimize)).fetchall()
    ] == [(False,), (True,)]


def test_exported_range_with_negative_lower_bound_keeps_upper_bound():
    # SQLGlot before 30.2.0 dropped the upper bound when optimizing this filter
    session = DuckDBSession()
    df = session.createDataFrame([(-5,), (0,), (1,), (7,)], ["a"])
    result = df.where(F.col("a").cast("bigint").between(-2, 1))

    assert session._conn.execute(result.sql(dialect="duckdb")).fetchall() == [(0,), (1,)]
    assert result.collect() == [(0,), (1,)]


@pytest.mark.parametrize("optimize", [False, True])
@pytest.mark.parametrize(
    "sql, idx, accessor",
    [
        (
            "SELECT filter(array(NULL, map(0, 10, 1, 20)), x -> x IS NOT NULL) AS a",
            0,
            "col",
        ),
        (
            "SELECT filter(array(NULL, map(0, 10, 1, 20)), x -> x IS NOT NULL) AS a",
            0,
            "df",
        ),
        (
            "SELECT filter(array(NULL, map(0, 10, 1, 20)), x -> x IS NOT NULL)[0][0] AS v",
            None,
            "direct",
        ),
        (
            "SELECT transform(array(NULL, map(0, 10, 1, 20)), x -> x) AS a",
            1,
            "col",
        ),
        (
            "SELECT array_compact(array(NULL, map(0, 10, 1, 20))) AS a",
            0,
            "col",
        ),
        (
            "SELECT flatten(array(array(NULL), array(map(0, 10, 1, 20)))) AS a",
            1,
            "col",
        ),
        (
            "SELECT array_append(array(NULL), map(0, 10, 1, 20)) AS a",
            1,
            "col",
        ),
        (
            "SELECT array_append(array(), map(0, 10, 1, 20)) AS a",
            0,
            "col",
        ),
        (
            "SELECT array_prepend(array(NULL), map(0, 10, 1, 20)) AS a",
            0,
            "col",
        ),
        (
            "SELECT array_prepend(array(), map(0, 10, 1, 20)) AS a",
            0,
            "col",
        ),
        (
            "SELECT array(NULL, map(0, 10, 1, 20)) AS raw",
            0,
            "slice",
        ),
    ],
    ids=[
        "filter-col",
        "filter-df",
        "filter-direct",
        "transform-identity",
        "array_compact",
        "flatten-nested-null",
        "array_append-null",
        "array_append-empty",
        "array_prepend-null",
        "array_prepend-empty",
        "slice",
    ],
)
def test_null_leading_map_array_lookup_variants(optimize, sql, idx, accessor):
    session = DuckDBSession()
    df = session.sql(sql)
    if accessor == "direct":
        result = df
    elif accessor == "df":
        result = df.select(df["a"][idx][0].alias("v"))
    elif accessor == "slice":
        result = df.select(F.slice(F.col("raw"), 2, 1)[idx][0].alias("v"))
    else:
        result = df.select(F.col("a")[idx][0].alias("v"))

    exported = result.sql(dialect="duckdb", optimize=optimize)
    assert session._conn.execute(exported).fetchall() == [(10,)]
    assert result.collect() == [(10,)]
