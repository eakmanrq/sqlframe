import pytest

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
    session = DuckDBSession()
    cases = [
        ("SELECT map_from_entries([{'k': 9, 'v': 99}, {'k': 10, 'v': 42}])[10] AS v", [(42,)]),
        (
            "SELECT m[10] AS v FROM "
            "(SELECT map_from_entries([{'k': 9, 'v': 99}, {'k': 10, 'v': 42}]) AS m) t",
            [(42,)],
        ),
        (
            "WITH c AS (SELECT map_from_entries([{'k': 9, 'v': 99}, {'k': 10, 'v': 42}]) AS m) "
            "SELECT m[10] AS v FROM c",
            [(42,)],
        ),
        (
            "SELECT [4, 5][1] AS a, "
            "map_from_entries([{'k': 9, 'v': 99}, {'k': 10, 'v': 42}])[10] AS v",
            [(4, 42)],
        ),
        (
            "SELECT m[10][0][2] AS v, [4, 5][1] AS a FROM ("
            "SELECT map_from_entries([{'k': 10, 'v': MAP([0, 1], [[4, 5], [6, 7]])}]) AS m"
            ") t",
            [(5, 4)],
        ),
    ]
    for query, expected in cases:
        df = session.sql(query, dialect="duckdb")
        assert session._conn.execute(df.sql(dialect="duckdb", optimize=optimize)).fetchall() == (
            expected
        )
        assert df.collect() == expected

    session.sql(
        "SELECT map_from_entries([{'k': 9, 'v': 99}, {'k': 10, 'v': 42}]) AS m",
        dialect="duckdb",
    ).createOrReplaceTempView("duckdb_maps")
    tv_df = session.sql("SELECT m[10] AS v, [4, 5][1] AS a FROM duckdb_maps", dialect="duckdb")
    assert session._conn.execute(tv_df.sql(dialect="duckdb", optimize=optimize)).fetchall() == [
        (42, 4)
    ]
    assert tv_df.collect() == [(42, 4)]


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
