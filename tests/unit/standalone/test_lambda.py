"""The SQL text of Python lambdas. tests/lambda_cases.py has the rows that such SQL returns."""

import pytest

from sqlframe.standalone import StandaloneSession
from sqlframe.standalone import functions as SF

pytest_plugins = ["tests.common_fixtures", "tests.unit.standalone.fixtures"]


@pytest.mark.parametrize(
    "expression, expected",
    [
        (SF.transform("a", lambda x: x + 1), "TRANSFORM(a, x -> (x + 1))"),
        (SF.transform("a", lambda x: x + SF.col("y")), "TRANSFORM(a, x -> (x + y))"),
        (SF.transform("a", lambda x: x + SF.col("x")), "TRANSFORM(a, x_1 -> (x_1 + x))"),
        (
            SF.transform("a", lambda x: x + SF.col("x") + SF.col("x_1")),
            "TRANSFORM(a, x_2 -> ((x_2 + x) + x_1))",
        ),
        (
            SF.zip_with("a", "b", lambda x, y: x + y + SF.col("y")),
            "ZIP_WITH(a, b, (x, y_1) -> ((x + y_1) + y))",
        ),
        (
            SF.zip_with("a", "b", lambda x, x_1: x + x_1 + SF.col("x")),
            "ZIP_WITH(a, b, (x_2, x_1) -> ((x_2 + x_1) + x))",
        ),
    ],
)
def test_parameter_is_renamed_only_when_names_clash(expression, expected):
    assert expression.column_expression.sql(dialect="spark") == expected


def test_parameter_is_renamed_when_only_the_case_differs(sqlf_sf: StandaloneSession):
    expression = SF.transform("a", lambda x: x + SF.col("x")).column_expression

    assert expression.sql(dialect="snowflake") == "TRANSFORM(A, X_1 -> (X_1 + X))"


@pytest.mark.parametrize(
    "dialect, optimize, expected",
    [
        ("spark", True, "TRANSFORM(`t`.`a`, `e` -> ABS(`e`) + `t`.`x`)"),
        ("spark", False, "TRANSFORM(`a`, `e` -> (ABS(`e`) + `x`))"),
        ("oracle", True, 'TRANSFORM("t"."a", "e" -> ABS("e") + "t"."x")'),
        ("oracle", False, 'TRANSFORM("A", "E" -> (ABS("E") + "X"))'),
    ],
)
def test_parameter_is_quoted_like_a_column(
    standalone_session: StandaloneSession, dialect, optimize, expected
):
    standalone_session.catalog.add_table("t", {"x": "BIGINT", "a": "ARRAY<BIGINT>"})
    df = standalone_session.table("t").select(
        SF.transform("a", lambda e: SF.abs(e) + SF.col("x")).alias("r")
    )

    assert expected in df.sql(dialect=dialect, optimize=optimize, pretty=False)


def test_parameter_does_not_change_automatic_names():
    expression = SF.transform("a", lambda v: SF.struct(SF.greatest(SF.col("b"), v)))

    expected = "TRANSFORM(a, v -> STRUCT(GREATEST(b, v) AS greatest__b__))"
    assert expression.column_expression.sql(dialect="spark") == expected


def _filtered(name):
    return SF.map_filter(name, lambda k, v: k > "a")


# The columns `maps` and `map` have maps with whole numbers as keys. `arrays` has arrays.
INDEXES = {
    "transform": (lambda: SF.transform("maps", lambda v: v[1]), '"v" -> "v"[1]'),
    "transform_clash": (lambda: SF.transform("maps", lambda x: x[1]), '"x" -> "x"[1]'),
    "transform_upper_case": (lambda: SF.transform("maps", lambda V: V[1]), '"v" -> "v"[1]'),
    "transform_sql": (lambda: SF.expr("transform(maps, v -> v[1])"), '"v" -> "v"[1]'),
    "filter": (lambda: SF.filter("maps", lambda v: v[1] > "a"), '"v" -> "v"[1] >'),
    "exists": (lambda: SF.exists("maps", lambda v: v[1] > "a"), '"v" -> "v"[1] >'),
    "zip_with": (lambda: SF.zip_with("arrays", "maps", lambda v, w: w[1]), '"w") -> "w"[1]'),
    "array_sort": (lambda: SF.array_sort("maps", lambda v, w: w[1]), '"w") -> "w"[1]'),
    "transform_values": (lambda: SF.transform_values("map", lambda k, v: v[1]), '-> "v"[1]'),
    "map_zip_with": (lambda: SF.map_zip_with("map", "map", lambda k, v, w: w[1]), '-> "w"[1]'),
    "aggregate": (lambda: SF.aggregate("maps", SF.lit(""), lambda v, w: w[1]), '-> "w"[1]'),
    "outer_parameter": (
        lambda: SF.transform("maps", lambda v: SF.transform("arrays", lambda w: v[1])),
        '"w" -> "v"[1]',
    ),
    "filtered": (
        lambda: SF.transform(SF.filter("maps", lambda v: v.isNotNull()), lambda v: v[1]),
        '"v" -> "v"[1]',
    ),
    "concatenated": (
        lambda: SF.transform(SF.reverse(SF.concat("maps", "maps")), lambda v: v[1]),
        '"v" -> "v"[1]',
    ),
    "struct_field": (
        lambda: SF.transform(SF.col("fields")["maps"], lambda v: v[1]),
        '"v" -> "v"[1]',
    ),
    # Trino counts the positions in an array from 1.
    "array": (lambda: SF.transform("arrays", lambda v: v[1]), '"v" -> "v"[2]'),
    "array_clash": (lambda: SF.transform("arrays", lambda x: x[1]), '"x" -> "x"[2]'),
    "array_zip_with": (lambda: SF.zip_with("maps", "arrays", lambda v, w: w[1]), '-> "w"[2]'),
    "array_state": (
        lambda: SF.aggregate("maps", SF.array(SF.lit(0)), lambda v, w: v, lambda v: v[1]),
        '"v" -> "v"[2]',
    ),
    "map_of_arrays_first": (
        lambda: SF.map_zip_with(_filtered("map_arrays"), "map_arrays", lambda k, v, w: v[1]),
        '-> "v"[2]',
    ),
    "map_of_arrays_second": (
        lambda: SF.map_zip_with("map_arrays", _filtered("map_arrays"), lambda k, v, w: w[1]),
        '-> "w"[2]',
    ),
    "map_of_maps_first": (
        lambda: SF.map_zip_with(_filtered("map"), "map", lambda k, v, w: v[1]),
        '-> "v"[1]',
    ),
    "map_of_maps_second": (
        lambda: SF.map_zip_with("map", _filtered("map"), lambda k, v, w: w[1]),
        '-> "w"[1]',
    ),
    "unknown_map_of_arrays": (
        lambda: SF.map_zip_with(SF.expr("udf(map_arrays)"), "map", lambda k, v, w: v[1]),
        '-> "v"[2]',
    ),
    "map_after_unknown_map": (
        lambda: SF.map_zip_with(SF.expr("udf(map)"), "map", lambda k, v, w: w[1]),
        '-> "w"[1]',
    ),
    # Trino can also look up a field by its position.
    "field": (lambda: SF.transform("structs", lambda v: v[0]), '"v" -> "v"[1]'),
    "field_of_first": (
        lambda: SF.coalesce("structs", SF.filter("structs", lambda v: v == v))[0][1],
        '[1][2] AS "r"',
    ),
    # Lookups in the result
    "transform_result": (lambda: SF.transform("maps", lambda v: v)[0][1], '[1][1] AS "r"'),
    "filter_result": (lambda: SF.filter("maps", lambda v: v == v)[0][1], '[1][1] AS "r"'),
    "zip_with_result": (lambda: SF.zip_with("maps", "maps", lambda v, w: w)[0][1], '[1][1] AS "r"'),
    "map_filter_result": (lambda: _filtered("map")["b"][1], "['b'][1] AS"),
    "transform_keys_result": (
        lambda: SF.transform_keys("map", lambda k, v: SF.length(k))[1],
        ')[1] AS "r"',
    ),
    "transform_values_result": (
        lambda: SF.transform_values("map", lambda k, v: v)["b"][1],
        "['b'][1] AS",
    ),
    "map_zip_with_result": (
        lambda: SF.map_zip_with("map_arrays", "map", lambda k, v, w: w)["b"][1],
        "['b'][1] AS",
    ),
    "aggregate_result": (
        lambda: SF.aggregate("maps", SF.col("maps")[0], lambda v, w: w, lambda v: v)[1],
        ')[1] AS "r"',
    ),
    "aggregate_unknown_result": (
        lambda: SF.aggregate("maps", SF.col("maps")[0], lambda v, w: SF.expr("udf(x)"))[1],
        ')[1] AS "r"',
    ),
    "aggregate_finish_result": (
        lambda: SF.aggregate("x", SF.lit(0), lambda v, w: v, lambda v: SF.create_map(v, v))[1],
        ')[1] AS "r"',
    ),
    "aggregate_array_result": (
        lambda: SF.aggregate("arrays", SF.col("arrays")[0], lambda v, w: w, lambda v: v)[1],
        ')[2] AS "r"',
    ),
    "concat_result": (lambda: SF.concat("maps", "maps")[0][1], '[1][1] AS "r"'),
    "concat_operator_result": (lambda: SF.expr("maps || udf(maps)")[0][1], '[1][1] AS "r"'),
    # Text stays text.
    "concat_text_result": (
        lambda: SF.concat(SF.col("texts")[0], SF.col("texts")[0])[1],
        ')[1] AS "r"',
    ),
    # SQLGlot has no type for the result of sort_array.
    "concat_of_unknown_result": (
        lambda: SF.concat(SF.sort_array("arrays"), SF.sort_array("arrays"))[1],
        ')[2] AS "r"',
    ),
    # The first array doesn't say that its elements are texts. They can be arrays too.
    "unknown_concat_result": (
        lambda: SF.expr("coalesce(array(udf(x) || udf(x)), filter(arrays, v -> v = v))")[0][1],
        '[1][2] AS "r"',
    ),
    "percentile_result": (lambda: SF.percentile("x", [0.0, 1.0])[1], '[2] AS "r"'),
    "percentile_approx_result": (lambda: SF.percentile_approx("x", [0.0, 1.0])[1], '[2] AS "r"'),
    "percentile_expr_result": (
        lambda: SF.expr("percentile(x, array(0.0, 1.0))")[1],
        '[2] AS "r"',
    ),
    "percentile_cont_expr_result": (
        lambda: SF.expr("percentile_cont(array(0.0, 1.0)) WITHIN GROUP (ORDER BY x)")[1],
        '[2] AS "r"',
    ),
    "reverse_result": (lambda: SF.reverse("maps")[0][1], '[1][1] AS "r"'),
    "filtered_concat_result": (
        lambda: SF.filter(SF.concat("arrays", "arrays"), lambda v: v == v)[1][1],
        '[2][2] AS "r"',
    ),
    "map_concat_result": (lambda: SF.map_concat("map", "map")["b"][1], "['b'][1] AS"),
    "empty_map_concat_result": (lambda: SF.expr("map_concat()")[1], 'MAP_CONCAT()[1] AS "r"'),
    "map_from_arrays_result": (
        lambda: SF.map_from_arrays("texts", "maps")["b"][1],
        "['b'][1] AS",
    ),
}
# SQLGlot has no type for these functions, or only in newer versions.
ARRAYS_OF_MAPS = {
    "array_append": lambda: SF.array_append("maps", SF.col("maps")[0]),
    "array_compact": lambda: SF.array_compact("maps"),
    "array_prepend": lambda: SF.array_prepend("maps", SF.col("maps")[0]),
    "array_sort": lambda: SF.array_sort("maps"),
    "first": lambda: SF.first("maps"),
    "first_ignorenulls": lambda: SF.first("maps", ignorenulls=True),
    "first_value": lambda: SF.first_value("maps"),
    "flatten": lambda: SF.flatten(SF.array("maps", "maps")),
    "lag": lambda: SF.lag("maps"),
    "last": lambda: SF.last("maps"),
    "lead": lambda: SF.lead("maps"),
    "map_values": lambda: SF.map_values("map"),
    "max_by": lambda: SF.max_by("maps", "x"),
    "max_by_count": lambda: SF.expr("max_by(maps[0], x, 2)"),
    "min_by": lambda: SF.min_by("maps", "x"),
    "mode": lambda: SF.mode("maps"),
    "nth_value": lambda: SF.nth_value("maps", 1),
    "nvl2": lambda: SF.nvl2("x", SF.lit(None), "maps"),
    "shuffle": lambda: SF.shuffle("maps"),
}


def _typed_table(session: StandaloneSession):
    map_type = "MAP<BIGINT, STRING>"
    columns = {"map": f"MAP<STRING, {map_type}>", "maps": f"ARRAY<{map_type}>", "x": "BIGINT"}
    columns.update({"arrays": "ARRAY<ARRAY<BIGINT>>", "map_arrays": "MAP<STRING, ARRAY<BIGINT>>"})
    columns.update({"structs": "ARRAY<STRUCT<f: BIGINT, g: STRING>>", "texts": "ARRAY<STRING>"})
    columns["fields"] = f"STRUCT<Maps: ARRAY<{map_type}>>"
    session.catalog.add_table("t", columns)
    return session.table("t")


@pytest.mark.parametrize("optimize", [True, False])
@pytest.mark.parametrize("build, expected", INDEXES.values(), ids=INDEXES)
def test_index_of_parameter(standalone_session: StandaloneSession, build, expected, optimize):
    df = _typed_table(standalone_session).select(build().alias("r"))

    assert expected in df.sql(dialect="trino", optimize=optimize, pretty=False)


@pytest.mark.parametrize("optimize", [True, False])
@pytest.mark.parametrize("build", ARRAYS_OF_MAPS.values(), ids=ARRAYS_OF_MAPS)
def test_index_after_function(standalone_session: StandaloneSession, build, optimize):
    df = _typed_table(standalone_session).select(
        build()[0][1].alias("direct"), SF.transform(build(), lambda x: x[1]).alias("in_lambda")
    )
    sql = df.sql(dialect="trino", optimize=optimize, pretty=False)

    assert '[1][1] AS "direct"' in sql
    assert '"x" -> "x"[1]' in sql


def test_parameter_in_struct(standalone_session: StandaloneSession):
    # In `x -> {'f': x}`, DuckDB before 2.0.1 would read the column `x` or a table with this name.
    _typed_table(standalone_session)
    df = standalone_session.sql("SELECT arrays, maps, texts FROM t").select(
        SF.transform("arrays", lambda x: SF.struct(x.alias("f"))),
        SF.transform("texts", lambda t: SF.struct(t.alias("f"))),
        SF.transform("maps", lambda v: SF.struct(v.alias("f"))).alias("v"),
    )
    sql = df.select("*").select("*").sql(dialect="spark", pretty=False)

    assert "`x_1` -> STRUCT(`x_1` AS `f`)) AS `transform__arrays__`" in sql
    assert "`t_1` -> STRUCT(`t_1` AS `f`)) AS `transform__texts__`" in sql
    assert "`v` -> STRUCT(`v` AS `f`)) AS `v`" in sql


def test_index_of_parameter_in_column_sql():
    maps = SF.array(SF.create_map(SF.lit(1), SF.lit("a")))

    assert "v -> v[1]" in SF.transform(maps, lambda v: v[1]).sql(dialect="trino")
    assert "v -> v[2]" in SF.transform(SF.array(maps), lambda v: v[1]).sql(dialect="trino")

    filtered = SF.filter(SF.concat(maps, maps), lambda v: v == v)
    assert filtered[1][1].sql(dialect="trino").endswith(")[2][1]")

    # DuckDB returns a whole number here without the cast.
    percentile = SF.array(SF.percentile_approx("x", 1), SF.col("a")[0])
    assert "CAST(APPROX_QUANTILE(x, 1) AS DOUBLE)" in percentile.sql(dialect="duckdb")


def test_index_of_parameter_after_field_in_capitals(sqlf_sf: StandaloneSession):
    # Snowflake turns names into capitals, but not the text in the lookup.
    maps = SF.struct(SF.array(SF.create_map(SF.lit(1), SF.lit("a"))).alias("f"))["f"]

    assert "V -> V[1]" in SF.transform(maps, lambda v: v[1]).sql(dialect="trino")
