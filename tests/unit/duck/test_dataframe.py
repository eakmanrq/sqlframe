import logging

import duckdb
import pytest

from sqlframe.base.exceptions import UnsupportedOperationError
from sqlframe.duckdb import DuckDBSession, Window
from sqlframe.duckdb import functions as F


@pytest.mark.parametrize(
    "method, args, kwargs",
    [
        ("cache", (), {}),
        ("persist", ("DISK_ONLY",), {}),
        ("checkpoint", (), {"eager": False}),
        ("localCheckpoint", (), {"eager": False, "storageLevel": "MEMORY_AND_DISK"}),
    ],
)
def test_unsupported_cache_methods_are_ignored_with_warning(caplog, method, args, kwargs):
    df = DuckDBSession().createDataFrame([(1,)], ["id"])

    with caplog.at_level(logging.WARNING):
        assert getattr(df, method)(*args, **kwargs) is df

    assert f"Ignoring {method}() call." in caplog.text


@pytest.mark.parametrize("star", ["*", "source.*"])
@pytest.mark.parametrize("star_first", [True, False])
def test_generator_with_window_preserves_star_projection(star, star_first):
    df = DuckDBSession().createDataFrame([(7, [1, 2], 9)], "id int, arr array<int>, z int")
    df = df.alias("source")
    columns = [F.explode("arr").alias("item"), F.monotonically_increasing_id().alias("mid")]
    columns.insert(0 if star_first else len(columns), star)

    result = df.select(*columns)

    expected_columns = (
        ["id", "arr", "z", "item", "mid"] if star_first else ["item", "mid", "id", "arr", "z"]
    )
    assert result.columns == expected_columns
    rows = result.collect()
    assert sorted((row["id"], row["item"], row["z"]) for row in rows) == [(7, 1, 9), (7, 2, 9)]
    assert all(row["arr"] == [1, 2] for row in rows)
    assert sorted(row["mid"] for row in rows) == [0, 1]


@pytest.mark.parametrize("name", ["__sqlframe_generator_0", "__SQLFRAME_GENERATOR_0"])
def test_generator_with_window_does_not_shadow_input_columns(name):
    df = DuckDBSession().createDataFrame([(99, [1, 2])], f"{name} int, arr array<int>")

    result = df.select(
        F.explode("arr").alias("item"),
        F.monotonically_increasing_id().alias("mid"),
        F.col(name).alias("original"),
        F.row_number().over(Window.orderBy(F.col(name), "item")).alias("rn"),
    )

    assert result.columns == ["item", "mid", "original", "rn"]
    rows = result.collect()
    assert sorted((row["item"], row["original"], row["rn"]) for row in rows) == [
        (1, 99, 1),
        (2, 99, 2),
    ]
    assert sorted(row["mid"] for row in rows) == [0, 1]


@pytest.mark.parametrize("qualified", [True, False])
def test_generator_with_window_preserves_joined_column_references(qualified):
    session = DuckDBSession()
    left = session.createDataFrame([(1, [10, 20], 100)], "id int, arr array<int>, z int").alias("l")
    right = session.createDataFrame([(1, 200)], "id int, z int").alias("r")
    joined = left.join(right, F.col("l.id") == F.col("r.id"))
    left_z, right_z = (F.col("l.z"), F.col("r.z")) if qualified else (left["z"], right["z"])

    result = joined.select(
        left_z.alias("lz"),
        right_z.alias("rz"),
        F.explode("l.arr").alias("item"),
        F.row_number().over(Window.orderBy(left_z, right_z, "item")).alias("rn"),
    )

    assert result.columns == ["lz", "rz", "item", "rn"]
    assert sorted(tuple(row) for row in result.collect()) == [(100, 200, 10, 1), (100, 200, 20, 2)]


def test_generator_alias_matching_input_column_with_window():
    df = DuckDBSession().createDataFrame([([1, 2],), ([3],)], "arr array<int>")

    result = df.select(F.explode("arr").alias("arr"), F.monotonically_increasing_id().alias("mid"))

    assert result.columns == ["arr", "mid"]
    rows = result.collect()
    assert sorted(row["arr"] for row in rows) == [1, 2, 3]
    assert sorted(row["mid"] for row in rows) == [0, 1, 2]


def test_generator_with_window_evaluates_window_over_expanded_rows():
    df = DuckDBSession().range(2)

    result = df.select(
        "id",
        F.explode(F.array(F.lit(1), F.lit(2))).alias("item"),
        F.row_number().over(Window.orderBy("id", "item")).alias("rn"),
    )

    assert sorted(tuple(row) for row in result.collect()) == [
        (0, 1, 1),
        (0, 2, 2),
        (1, 1, 3),
        (1, 2, 4),
    ]


@pytest.mark.parametrize("with_outer_window", [False, True])
def test_window_inside_generator_is_evaluated_before_expansion(with_outer_window):
    df = DuckDBSession().range(3)
    columns = [F.explode(F.collect_list("id").over(Window.partitionBy())).alias("x")]
    if with_outer_window:
        columns.append(F.monotonically_increasing_id().alias("mid"))

    rows = df.select(*columns).collect()

    # Each input row explodes the complete list of ids
    assert sorted(row["x"] for row in rows) == [0, 0, 0, 1, 1, 1, 2, 2, 2]
    if with_outer_window:
        assert sorted(row["mid"] for row in rows) == list(range(9))


def test_generator_with_window_preserves_scalar_alias_dependencies():
    df = DuckDBSession().createDataFrame([(1, [10, 20])], "id int, arr array<int>")

    result = df.select(
        (F.col("id") + 1).alias("n"),
        (F.col("n") + 1).alias("m"),
        F.explode("arr").alias("item"),
        F.monotonically_increasing_id().alias("mid"),
    )

    rows = result.collect()
    assert sorted((row["n"], row["m"], row["item"]) for row in rows) == [(2, 3, 10), (2, 3, 20)]
    assert sorted(row["mid"] for row in rows) == [0, 1]


def test_generator_with_window_preserves_unaliased_cast_name():
    df = DuckDBSession().createDataFrame([(7, [10, 20])], "id int, arr array<int>")
    result = df.select(
        F.col("id").cast("long"),
        F.explode("arr").alias("item"),
        F.monotonically_increasing_id().alias("mid"),
    )

    assert result.columns == ["id", "item", "mid"]
    assert result.select("id").collect() == [(7,), (7,)]


def test_generator_with_window_resolves_quoted_generator_alias():
    df = DuckDBSession().createDataFrame([([20, 10],)], "arr array<int>")
    result = df.select(
        F.explode("arr").alias("`Item`"),
        F.row_number().over(Window.orderBy(F.col("`Item`"))).alias("rn"),
    )

    # SQLFrame normalizes alias case; quoted downstream references still resolve.
    assert result.columns == ["item", "rn"]
    assert sorted(tuple(row) for row in result.collect()) == [(10, 1), (20, 2)]
    assert result.filter(F.col("`Item`") > 10).select("`Item`", "rn").collect() == [(20, 2)]


def test_generator_with_window_numbers_only_expanded_rows():
    df = DuckDBSession().createDataFrame(
        [(1, []), (2, None), (3, [None, 10])], "id int, arr array<int>"
    )

    rows = df.select(
        "id", F.explode("arr").alias("item"), F.monotonically_increasing_id().alias("mid")
    ).collect()

    assert len(rows) == 2
    assert all(row["id"] == 3 for row in rows)
    assert {row["item"] for row in rows} == {None, 10}
    assert sorted(row["mid"] for row in rows) == [0, 1]


@pytest.mark.parametrize("parameter", ["x", "id"])
def test_generator_with_window_preserves_lambda_binding(parameter):
    # The lambda parameter shadows the generator alias ("x") or an input column ("id").
    array = F.array(F.lit(1), F.lit(2))
    rows = (
        DuckDBSession()
        .range(2)
        .select(
            F.explode(array).alias("x"),
            F.expr(f"transform(array(1, 2), {parameter} -> {parameter} + 1)").alias("vals"),
            F.count("*").over(Window.partitionBy()).alias("n"),
        )
        .collect()
    )

    assert sorted(row["x"] for row in rows) == [1, 1, 2, 2]
    assert all(row["vals"] == [2, 3] and row["n"] == 4 for row in rows)


@pytest.mark.parametrize(
    "subquery, expected",
    [
        ("(SELECT id FROM (SELECT 99 AS id) t)", 99),
        ("(SELECT max(id) FROM tbl)", 2),
    ],
)
def test_generator_with_window_preserves_subquery_binding(subquery, expected):
    conn = duckdb.connect()
    conn.execute("CREATE TABLE tbl AS SELECT range AS id FROM range(3)")
    rows = (
        DuckDBSession(conn=conn)
        .range(2)
        .select(
            F.explode(F.array(F.lit(1), F.lit(2))).alias("x"),
            F.expr(subquery).alias("s"),
            F.count("*").over(Window.partitionBy()).alias("n"),
        )
        .collect()
    )

    assert sorted(tuple(row) for row in rows) == [(1, expected, 4)] * 2 + [(2, expected, 4)] * 2


def test_generator_with_window_rejects_correlated_subquery():
    conn = duckdb.connect()
    conn.execute("CREATE TABLE tbl AS SELECT range AS k FROM range(3)")
    df = DuckDBSession(conn=conn).range(2).alias("o")

    with pytest.raises(UnsupportedOperationError, match="correlated subquery"):
        df.select(
            F.explode(F.array(F.lit(1), F.lit(2))).alias("x"),
            F.expr("(SELECT max(k) FROM tbl WHERE tbl.k = o.id)").alias("c"),
            F.count("*").over(Window.partitionBy()).alias("n"),
        )


@pytest.mark.parametrize(
    "window, expected",
    [
        ("count", [(0, 1), (1, 1)]),
        ("mid", [(0, 0), (1, 0)]),
        ("window_over_aggregate", [(0, 2), (1, 2)]),
    ],
)
def test_aggregate_generator_evaluates_window_before_expansion(window, expected):
    df = DuckDBSession().range(2)
    column = {
        "count": lambda: F.count("*").over(Window.partitionBy()),
        "mid": F.monotonically_increasing_id,
        "window_over_aggregate": lambda: F.expr("sum(count(*)) OVER ()"),
    }[window]()

    rows = df.select(F.explode(F.collect_list("id")).alias("v"), column).collect()

    # Like Spark, windows see the single aggregate row, not the expanded rows.
    assert sorted(tuple(row) for row in rows) == expected


def test_aggregate_with_multiple_generators_is_rejected():
    with pytest.raises(UnsupportedOperationError, match="multiple generators in an aggregate"):
        DuckDBSession().range(2).select(
            F.explode(F.collect_list("id")).alias("v"),
            F.explode(F.array(F.lit(1), F.lit(2))).alias("y"),
        )


@pytest.mark.parametrize("with_window", [False, True])
def test_multiple_generators_expand_independently(with_window):
    df = DuckDBSession().createDataFrame(
        [(1, [10, 20], [100]), (2, [30], [200, 300, 400]), (3, [], [500]), (4, [40], None)],
        "id int, a array<int>, b array<int>",
    )
    columns = [F.col("id"), F.explode("a").alias("x"), F.explode("b").alias("y")]
    if with_window:
        columns.append(F.monotonically_increasing_id().alias("mid"))
    result = df.select(*columns)
    rows = result.collect()

    assert result.columns == ["id", "x", "y", "mid"][: len(columns)]
    assert sorted((row["id"], row["x"], row["y"]) for row in rows) == [
        (1, 10, 100),
        (1, 20, 100),
        (2, 30, 200),
        (2, 30, 300),
        (2, 30, 400),
    ]
    if with_window:
        assert sorted(row["mid"] for row in rows) == list(range(5))


@pytest.mark.parametrize("with_window", [False, True])
def test_multiple_generators_allow_duplicate_names_unless_referenced(with_window):
    df = DuckDBSession().range(1)
    array = F.array(F.lit(1), F.lit(2))

    result = df.select(F.posexplode(array), F.posexplode(array))
    assert result.columns == ["pos", "col", "pos", "col"]
    assert sorted(tuple(row) for row in result.collect()) == [
        (0, 1, 0, 1),
        (0, 1, 1, 2),
        (1, 2, 0, 1),
        (1, 2, 1, 2),
    ]

    reference = F.row_number().over(Window.orderBy("x")) if with_window else F.col("x") + 1
    with pytest.raises(UnsupportedOperationError, match="ambiguous"):
        df.select(F.explode(array).alias("x"), F.explode(array).alias("x"), reference)


def test_generator_referencing_other_generator_is_rejected():
    with pytest.raises(UnsupportedOperationError, match="generator alias"):
        DuckDBSession().range(2).select(
            F.explode(F.array(F.lit(1), F.lit(2))).alias("x"),
            F.explode(F.array(F.col("x"))).alias("y"),
        )


@pytest.mark.parametrize("shape", ["struct", "struct_with_window", "arithmetic"])
def test_nested_generator_is_rejected(shape):
    df = DuckDBSession().range(2)
    x = F.explode(F.array(F.lit(1), F.lit(2)))
    column = {
        "struct": lambda: F.struct(x.alias("x")),
        "struct_with_window": lambda: F.struct(
            x.alias("x"), F.monotonically_increasing_id().alias("mid")
        ),
        "arithmetic": lambda: x + 1,
    }[shape]()

    # Spark rejects generators nested in expressions as well.
    with pytest.raises(UnsupportedOperationError, match="nested generator"):
        df.select(column.alias("c"))


def test_generator_referencing_same_select_scalar_alias_with_window_is_rejected():
    df = DuckDBSession().range(2)

    with pytest.raises(UnsupportedOperationError, match="same-select scalar alias"):
        df.select(
            (F.col("id") + 1).alias("n"),
            F.explode(F.array(F.col("n"))).alias("item"),
            F.monotonically_increasing_id().alias("mid"),
        )

    result = df.withColumn("n", F.col("id") + 1).select(
        "n",
        F.explode(F.array(F.col("n"))).alias("item"),
        F.monotonically_increasing_id().alias("mid"),
    )
    assert sorted((row["n"], row["item"]) for row in result.collect()) == [(1, 1), (2, 2)]


@pytest.mark.parametrize("with_window", [False, True])
@pytest.mark.parametrize("with_inner_window", [False, True])
def test_later_generator_argument_is_evaluated_once_per_expanded_row(
    with_window, with_inner_window
):
    with duckdb.connect() as conn:
        conn.execute("CREATE SEQUENCE generator_calls START 1")
        df = DuckDBSession(conn=conn).createDataFrame(
            [(1, [10, 20]), (2, [30]), (3, [])], "id int, arr array<int>"
        )
        call = F.expr("nextval('generator_calls')")
        if with_inner_window:
            # Only the window is evaluated on the original three input rows; the volatile
            # expression surrounding it still runs after the first generator expands.
            call = call + F.count("*").over(Window.partitionBy())
        columns = [
            F.col("id"),
            F.explode("arr").alias("x"),
            F.explode(F.array(call)).alias("call"),
        ]
        if with_window:
            columns.append(F.monotonically_increasing_id().alias("mid"))
        rows = df.select(*columns).collect()

        assert sorted((row["id"], row["x"]) for row in rows) == [(1, 10), (1, 20), (2, 30)]
        assert sorted(row["call"] for row in rows) == (
            [4, 5, 6] if with_inner_window else [1, 2, 3]
        )
        assert conn.execute("SELECT currval('generator_calls')").fetchone() == (3,)
        if with_window:
            assert sorted(row["mid"] for row in rows) == [0, 1, 2]


def test_generator_with_window_lambda_captures_outer_input():
    df = DuckDBSession().createDataFrame([(7, [10, 20]), (9, [30])], "id int, arr array<int>")
    rows = df.select(
        "id",
        F.explode("arr").alias("item"),
        F.expr("transform(array(1, 2), x -> x + id)").alias("vals"),
        F.count("*").over(Window.partitionBy()).alias("n"),
    ).collect()

    assert sorted((row["id"], row["item"], row["vals"], row["n"]) for row in rows) == [
        (7, 10, [8, 9], 3),
        (7, 20, [8, 9], 3),
        (9, 30, [10, 11], 3),
    ]


def test_generator_with_window_unqualified_correlation_is_rejected_by_binder():
    with duckdb.connect() as conn:
        conn.execute("CREATE TABLE tbl AS SELECT range AS k FROM range(3)")
        df = DuckDBSession(conn=conn).range(2)
        # The staged query does not transport implicit subquery-only outer references.
        with pytest.raises(duckdb.BinderException, match="not found"):
            df.select(
                F.explode(F.array(F.lit(1), F.lit(2))).alias("x"),
                F.expr("(SELECT max(k) FROM tbl WHERE tbl.k = id)").alias("c"),
                F.count("*").over(Window.partitionBy()).alias("n"),
            ).collect()
