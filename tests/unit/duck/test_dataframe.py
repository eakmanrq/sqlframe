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


@pytest.mark.parametrize(
    "build, expected",
    [
        pytest.param(
            lambda s: s.range(3).agg(F.lit(1).alias("x")), [(1,)], id="no_aggregate_function"
        ),
        pytest.param(
            lambda s: s.range(2).agg(F.monotonically_increasing_id().alias("m")),
            [(0,)],
            id="monotonically_increasing_id",
        ),
        pytest.param(
            lambda s: s.createDataFrame([], "id bigint").agg(
                F.monotonically_increasing_id().alias("m")
            ),
            [(0,)],
            id="empty_input",
        ),
        pytest.param(
            lambda s: s.range(2).agg(
                F.monotonically_increasing_id().alias("m"), F.max("id").alias("mx")
            ),
            [(0, 1)],
            id="with_aggregate_function",
        ),
        pytest.param(
            lambda s: s.createDataFrame([], "id bigint").agg(
                F.monotonically_increasing_id().alias("m"), F.count("*").alias("n")
            ),
            [(0, 0)],
            id="count_empty_input",
        ),
    ],
)
def test_global_agg_returns_one_row(build, expected):
    # Spark returns exactly one row for a global aggregation, even without an aggregate function.
    assert [tuple(row) for row in build(DuckDBSession()).collect()] == expected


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


@pytest.mark.parametrize(
    "lambda_expr, expected",
    [
        # The parameter shadows a generator alias, an input column, or captures an input column.
        pytest.param("transform(array(1, 2), x -> x + 1)", [[2, 3], [2, 3]], id="shadows_alias"),
        pytest.param("transform(array(1, 2), id -> id + 1)", [[2, 3], [2, 3]], id="shadows_input"),
        pytest.param("transform(array(1, 2), y -> y + id)", [[8, 9], [9, 10]], id="captures_input"),
    ],
)
def test_generator_with_window_preserves_lambda_binding(lambda_expr, expected):
    df = DuckDBSession().createDataFrame([(7, [10]), (8, [20])], "id int, arr array<int>")

    rows = df.select(
        F.explode("arr").alias("x"),
        F.expr(lambda_expr).alias("vals"),
        F.count("*").over(Window.partitionBy()).alias("n"),
    ).collect()

    assert sorted(row["vals"] for row in rows) == expected
    assert all(row["n"] == 2 for row in rows)


@pytest.mark.parametrize(
    "subquery",
    [
        pytest.param("(SELECT 99)", id="uncorrelated"),
        pytest.param("(SELECT max(k) FROM tbl WHERE tbl.k = o.id)", id="qualified_correlation"),
        pytest.param("(SELECT max(k) FROM tbl WHERE tbl.k = id)", id="unqualified_correlation"),
    ],
)
def test_generator_with_window_rejects_subquery(subquery):
    # Staging renames the input columns, which would silently break subquery references.
    df = DuckDBSession().range(2).alias("o")

    with pytest.raises(UnsupportedOperationError, match="subqueries"):
        df.select(
            F.explode(F.array(F.lit(1), F.lit(2))).alias("x"),
            F.expr(subquery).alias("c"),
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
    # Spark rejects this as well (UNSUPPORTED_GENERATOR.MULTI_GENERATOR).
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


def test_multiple_generators_allow_duplicate_output_names():
    array = F.array(F.lit(1), F.lit(2))

    result = DuckDBSession().range(1).select(F.posexplode(array), F.posexplode(array))

    assert result.columns == ["pos", "col", "pos", "col"]
    assert sorted(tuple(row) for row in result.collect()) == [
        (0, 1, 0, 1),
        (0, 1, 1, 2),
        (1, 2, 0, 1),
        (1, 2, 1, 2),
    ]


@pytest.mark.parametrize(
    "reference",
    [
        pytest.param(lambda: F.col("x") + 1, id="scalar"),
        pytest.param(lambda: F.row_number().over(Window.orderBy("x")), id="window"),
    ],
)
def test_reference_to_duplicate_generator_output_is_rejected(reference):
    array = F.array(F.lit(1), F.lit(2))

    with pytest.raises(UnsupportedOperationError, match="ambiguous"):
        DuckDBSession().range(1).select(
            F.explode(array).alias("x"), F.explode(array).alias("x"), reference()
        )


@pytest.mark.parametrize(
    "aliased",
    [
        pytest.param(lambda: F.explode(F.array(F.lit(1), F.lit(2))).alias("n"), id="generator"),
        pytest.param(lambda: (F.col("id") + 1).alias("n"), id="scalar"),
    ],
)
def test_generator_referencing_same_select_alias_is_rejected(aliased):
    df = DuckDBSession().range(2)
    item = F.explode(F.array(F.col("n"))).alias("item")
    mid = F.monotonically_increasing_id().alias("mid")

    with pytest.raises(UnsupportedOperationError, match="same-select alias"):
        df.select(aliased(), item, mid)

    # Documented workaround: define the referenced column in a separate step.
    result = df.withColumn("n", F.col("id") + 1).select("n", item, mid)
    assert sorted((row["n"], row["item"]) for row in result.collect()) == [(1, 1), (2, 2)]


@pytest.mark.parametrize(
    "column",
    [
        pytest.param(lambda x: F.struct(x.alias("x")), id="struct"),
        pytest.param(lambda x: x + 1, id="arithmetic"),
    ],
)
def test_nested_generator_is_rejected(column):
    # Spark rejects generators nested in expressions as well.
    with pytest.raises(UnsupportedOperationError, match="nested generator"):
        DuckDBSession().range(2).select(column(F.explode(F.array(F.lit(1), F.lit(2)))).alias("c"))


@pytest.mark.parametrize("with_inner_window", [False, True])
def test_later_generator_argument_is_evaluated_once_per_expanded_row(with_inner_window):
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
        rows = df.select(
            F.col("id"),
            F.explode("arr").alias("x"),
            F.explode(F.array(call)).alias("call"),
        ).collect()

        assert sorted((row["id"], row["x"]) for row in rows) == [(1, 10), (1, 20), (2, 30)]
        assert sorted(row["call"] for row in rows) == (
            [4, 5, 6] if with_inner_window else [1, 2, 3]
        )
        assert conn.execute("SELECT currval('generator_calls')").fetchone() == (3,)
