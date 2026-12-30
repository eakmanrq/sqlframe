from __future__ import annotations

import typing as t

import pytest

from sqlframe.base import types
from sqlframe.base.types import Row
from sqlframe.bigquery import BigQuerySession
from sqlframe.duckdb import DuckDBSession
from sqlframe.postgres import PostgresSession
from sqlframe.snowflake import SnowflakeSession

if t.TYPE_CHECKING:
    from sqlframe.base.session import _BaseSession

pytest_plugins = ["tests.integration.fixtures"]


def test_columnt_eq_null_safe(get_session: t.Callable[[], _BaseSession], get_func):
    session = get_session()
    df1 = session.createDataFrame([Row(id=1, value="foo"), Row(id=2, value=None)])
    lit = get_func("lit", session)
    values = df1.select(
        df1["value"] == "foo",
        df1["value"].eqNullSafe("foo"),
        df1["value"].eqNullSafe(None),
        df1["id"].eqNullSafe(1),
        df1["id"] == lit(None),
        df1["id"].eqNullSafe(None),
    ).collect()

    assert values[0] == (True, True, False, True, None, False)
    assert values[1] == (None, False, True, False, None, False)


def test_column_get_item_array(get_session: t.Callable[[], _BaseSession], get_func):
    session = get_session()
    lit = get_func("lit", session)
    df = session.range(1).select(lit(["a", "b", "c"]).alias("arr"))
    assert df.select(df.arr.getItem(1).alias("value")).first()[0] == "b"
    assert df.select(df.arr[1].alias("value")).first()[0] == "b"


def test_column_get_item_array_another_column(get_session: t.Callable[[], _BaseSession], get_func):
    session = get_session()
    lit = get_func("lit", session)
    df = session.range(1).select(lit(["a", "b", "c"]).alias("arr"), lit(1).alias("index"))
    if session._is_postgres or session._is_duckdb:
        df = df.select(df.arr, (df.index + 1).alias("index"))
    assert df.select(df.arr.getItem(df.index).alias("value")).first()[0] == "b"
    assert df.select(df.arr[df.index].alias("value")).first()[0] == "b"


def test_column_get_item_map(get_session: t.Callable[[], _BaseSession], get_func):
    session = get_session()
    lit = get_func("lit", session)
    if not isinstance(session, (PostgresSession, BigQuerySession)):
        assert session.range(1).select(lit({"key": "value"}).getItem("key")).first()[0] == "value"
        assert session.range(1).select(lit({"key": "value"})["key"]).first()[0] == "value"


def test_column_get_item_map_another_column(get_session: t.Callable[[], _BaseSession], get_func):
    session = get_session()
    lit = get_func("lit", session)
    col = get_func("col", session)
    if not isinstance(session, (PostgresSession, BigQuerySession)):
        df = session.range(1).select(
            lit({"key": "value"}).alias("value"), lit("key").alias("index")
        )
        assert df.select(df.value.getItem(col("index"))).first()[0] == "value"
        assert df.select(df.value[col("index")]).first()[0] == "value"


def test_column_get_field_struct(get_session: t.Callable[[], _BaseSession]):
    session = get_session()
    if not isinstance(session, DuckDBSession):
        pytest.skip(
            "Creating structs is difficult in other engines. Need to either improve this or source from tables that already have struct data."
        )
    # Create a DataFrame with a struct column
    df = session.createDataFrame([Row(r=Row(a=1, b="b")), Row(r=Row(a=2, b="c"))])

    # Test getField method
    result1 = df.select(df.r.getField("a").alias("a_field")).collect()
    assert result1[0][0] == 1
    assert result1[1][0] == 2

    result2 = df.select(df.r.getField("b").alias("b_field")).collect()
    assert result2[0][0] == "b"
    assert result2[1][0] == "c"

    # Test dot notation (which should work similarly to getField)
    result3 = df.select(df.r.a.alias("a_dot")).collect()
    assert result3[0][0] == 1
    assert result3[1][0] == 2


def test_contains(get_session: t.Callable[[], _BaseSession], get_func):
    session = get_session()
    if session._is_postgres:
        pytest.skip("Postgres does not support the contains function")
    lit = get_func("lit", session)
    df = session.createDataFrame([Row(a="foo"), Row(a="bar")])
    df_foo = df.select(df.a.contains("foo")).collect()
    assert df_foo[0][0] is True
    assert df_foo[1][0] is False
    df_foo_lit = df.select(df.a.contains(lit("foo"))).collect()
    assert df_foo_lit[0][0] is True
    assert df_foo_lit[1][0] is False
    df_bar = df.select(df.a.contains("bar")).collect()
    assert df_bar[0][0] is False
    assert df_bar[1][0] is True
    df_bar_lit = df.select(df.a.contains(lit("bar"))).collect()
    assert df_bar_lit[0][0] is False
    assert df_bar_lit[1][0] is True


def test_endswith(get_session: t.Callable[[], _BaseSession], get_func):
    session = get_session()
    lit = get_func("lit", session)
    df = session.createDataFrame([Row(a="abc"), Row(a="def")])
    df_endswith_c = df.select(df.a.endswith("c")).collect()
    assert df_endswith_c[0][0] is True
    assert df_endswith_c[1][0] is False
    df_endswith_c_lit = df.select(df.a.endswith(lit("c"))).collect()
    assert df_endswith_c_lit[0][0] is True
    assert df_endswith_c_lit[1][0] is False
    df_endswith_f = df.select(df.a.endswith("f")).collect()
    assert df_endswith_f[0][0] is False
    assert df_endswith_f[1][0] is True
    df_endswith_f_lit = df.select(df.a.endswith(lit("f"))).collect()
    assert df_endswith_f_lit[0][0] is False
    assert df_endswith_f_lit[1][0] is True


def test_column_binary_and_predicate_precedence(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    col = get_func("col", session)
    expr = get_func("expr", session)

    df = session.createDataFrame(
        [
            (1, 1, 2, True),
            (2, 3, 1, False),
            (3, 1, 2, False),
            (4, 2, 2, None),
        ],
        ["id", "a", "b", "flag"],
    )

    rows = (
        df.select(
            "id",
            (expr("a + 1") * 2).alias("arith_mul"),
            (1 - expr("a - b")).alias("rsub_expr"),
            (col("flag") & expr("a > 2 OR b > 1")).alias("and_or"),
            (col("flag") == (col("a") > col("b"))).alias("eq_cmp"),
            (col("a").between(1, 2) == col("flag")).alias("between_eq"),
            (col("flag") == col("a").between(1, 2)).alias("eq_between"),
            (col("a").isin(1, 2) == col("flag")).alias("in_eq"),
            (col("flag") == col("a").isin(1, 2)).alias("eq_in"),
        )
        .orderBy("id")
        .collect()
    )

    assert [tuple(r)[1:] for r in rows] == [
        (4, 2, True, False, True, True, True, True),
        (8, -1, False, False, True, True, True, True),
        (4, 2, False, True, False, False, False, False),
        (6, 1, None, None, None, None, None, None),
    ]


def test_column_not_and_is_not_null_precedence(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    col = get_func("col", session)
    lit = get_func("lit", session)

    df = session.createDataFrame(
        [
            (1, 1, True),
            (2, 1, False),
            (3, None, False),
            (4, None, None),
        ],
        ["id", "a", "flag"],
    )

    rows = (
        df.select(
            "id",
            (~col("flag") == lit(False)).alias("not_eq"),
            (~col("flag")).eqNullSafe(False).alias("not_eqns"),
            (col("a").isNotNull() == col("flag")).alias("notnull_eq"),
            col("a").isNotNull().eqNullSafe(False).alias("notnull_eqns"),
        )
        .orderBy("id")
        .collect()
    )

    assert [tuple(r)[1:] for r in rows] == [
        (True, True, True, False),
        (False, False, False, False),
        (False, False, True, True),
        (None, False, None, True),
    ]

    if not isinstance(session, SnowflakeSession):
        le_rows = (
            df.select(
                "id",
                ((~col("flag")) <= lit(True)).alias("not_le"),
                (col("a").isNotNull() <= col("flag")).alias("notnull_le"),
            )
            .orderBy("id")
            .collect()
        )
        assert [tuple(r)[1:] for r in le_rows] == [
            (True, True),
            (True, False),
            (True, True),
            (None, None),
        ]


def test_column_bitwise_not_precedence(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    bitwise_not = get_func("bitwise_not", session)
    expr = get_func("expr", session)

    df = session.createDataFrame(
        [
            (1, 0),
            (2, 1),
            (3, -1),
            (4, None),
        ],
        ["id", "a"],
    )

    result = df.select(
        "id",
        (bitwise_not("a") + 1).alias("bnot_add"),
        (bitwise_not("a") * 2).alias("bnot_mul"),
        (bitwise_not(expr("a + 1")) * 2).alias("bnot_expr_mul"),
        bitwise_not(bitwise_not("a")).alias("bnot_nested"),
    ).orderBy("id")

    expected = [
        (0, -2, -4, 0),
        (-1, -4, -6, 1),
        (1, 0, -2, -1),
        (None, None, None, None),
    ]

    assert [tuple(r)[1:] for r in result.collect()] == expected

    if isinstance(session, (DuckDBSession, PostgresSession)):
        opt_rows = session._collect(result.sql(dialect=session.execution_dialect, optimize=True))
        assert [tuple(r)[1:] for r in opt_rows] == expected


def test_column_concat_array_get_item(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    if isinstance(session, SnowflakeSession):
        pytest.skip("Snowflake does not support || for array concatenation")
    lit = get_func("lit", session)
    expr = get_func("expr", session)

    df = session.range(1).select(lit([4, 5]).alias("a"), lit([77, 81]).alias("b"))
    result = df.select(expr("a || b")[0].alias("v0"), expr("a || b")[1].alias("v1"))

    assert [tuple(r) for r in result.collect()] == [(4, 5)]

    if isinstance(session, (DuckDBSession, PostgresSession)):
        opt_rows = session._collect(result.sql(dialect=session.execution_dialect, optimize=True))
        assert [tuple(r) for r in opt_rows] == [(4, 5)]


def test_column_concat_function_get_item(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    if isinstance(session, (BigQuerySession, SnowflakeSession)):
        pytest.skip("concat is only supported for text")
    lit = get_func("lit", session)
    array = get_func("array", session)
    concat = get_func("concat", session)

    df = session.range(1).select(lit([4, 5]).alias("a"), lit([77, 81]).alias("b"))
    with_constant = concat("a", lit([6, 7]))[2]
    result = df.where(with_constant == 6).select(
        concat("a", "b")[1].alias("v1"),
        with_constant.alias("v2"),
        array(concat("a", "b")[2])[0].alias("v3"),
    )

    assert [tuple(r) for r in result.collect()] == [(5, 6, 77)]

    if isinstance(session, (DuckDBSession, PostgresSession)):
        opt_rows = session._collect(result.sql(dialect=session.execution_dialect, optimize=True))
        assert [tuple(r) for r in opt_rows] == [(5, 6, 77)]


def test_column_compound_predicate_operands(get_engine_session_and_spark, get_func):
    session = get_engine_session_and_spark()
    col = get_func("col", session)
    expr = get_func("expr", session)
    isnull = get_func("isnull", session)

    df = session.createDataFrame(
        [
            (1, 1, True),
            (2, 1, False),
            (3, 1, None),
            (4, 3, None),
        ],
        ["id", "a", "flag"],
    )

    rows = (
        df.select(
            "id",
            expr("flag OR a > 2").isNull().alias("or_is_null"),
            isnull(expr("flag OR a > 2")).alias("fn_or_is_null"),
            expr("flag OR a > 2").isNotNull().alias("or_is_not_null"),
            expr("flag OR a > 2").isin(True).alias("or_in"),
            expr("a + 1").between(2, 3).alias("add_between"),
            col("a").between(expr("a - 1"), expr("a + 1")).alias("bounds_between"),
        )
        .orderBy("id")
        .collect()
    )

    assert [tuple(r)[1:] for r in rows] == [
        (False, False, True, True, True, True),
        (False, False, True, False, True, True),
        (True, True, False, None, True, True),
        (False, False, True, True, False, True),
    ]

    if not isinstance(session, SnowflakeSession):
        bool_between_rows = (
            df.select(
                "id",
                expr("flag OR a > 2").between(False, True).alias("or_between"),
                col("flag")
                .between(expr("flag AND a > 0"), expr("flag OR a > 0"))
                .alias("and_bounds_between"),
            )
            .orderBy("id")
            .collect()
        )
        assert [tuple(r)[1:] for r in bool_between_rows] == [
            (True, True),
            (True, True),
            (None, None),
            (True, None),
        ]
