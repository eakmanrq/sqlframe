import datetime
import math

import duckdb
import pytest
from duckdb import InvalidInputException
from sqlglot import exp

from sqlframe.duckdb import DuckDBSession, Window
from sqlframe.duckdb import functions as F


@pytest.fixture
def session():
    return DuckDBSession()


def test_date_format_milliseconds(session):
    df = session.createDataFrame([(datetime.datetime(2024, 1, 2, 9, 5, 6, 123456),)], ["t"])
    fmt = "yyyy-MM-dd HH:mm:ss"
    assert df.select(
        F.date_format("t", fmt + ".SSS"),
        F.date_format("t", fmt),
        F.date_format("t", fmt + ".SSSSSS"),
    ).first() == ("2024-01-02 09:05:06.123", "2024-01-02 09:05:06", "2024-01-02 09:05:06.123456")


def test_parse_milliseconds(session):
    if tuple(map(int, duckdb.__version__.split(".")[:2])) < (1, 3):
        pytest.skip("DuckDB 1.3 or later is required to parse Spark SSS time formats")
    fmt = "yyyy/MM/dd HH:mm:ss.SSS"
    df = session.createDataFrame([("2024/01/02 09:05:06.007",)], ["t"])
    assert df.select(F.to_timestamp("t", fmt), F.to_date("t", fmt)).first() == (
        datetime.datetime(2024, 1, 2, 9, 5, 6, 7000),
        datetime.date(2024, 1, 2),
    )
    with pytest.raises(InvalidInputException):
        df.select(F.to_timestamp("t", "yyyy-MM-dd HH:mm:ss.SSS")).collect()


def test_milliseconds_in_sql(session):
    if tuple(map(int, duckdb.__version__.split(".")[:2])) < (1, 3):
        pytest.skip("DuckDB 1.3 or later is required to parse Spark SSS time formats")
    df = session.sql(
        "SELECT to_timestamp('2024-01-02 09:05:06.123', 'yyyy-MM-dd HH:mm:ss.SSS'), 'SSS'"
    )
    assert df.first() == (datetime.datetime(2024, 1, 2, 9, 5, 6, 123000), "SSS")


def test_try_to_timestamp_milliseconds(session):
    if tuple(map(int, duckdb.__version__.split(".")[:2])) < (1, 3):
        pytest.skip("DuckDB 1.3 or later is required to parse Spark SSS time formats")
    df = session.createDataFrame([("2024-01-02 09:05:06.123",), ("invalid",), (None,)], ["t"])
    result = df.select(F.try_to_timestamp("t", F.lit("yyyy-MM-dd HH:mm:ss.SSS"))).collect()
    assert [row[0] for row in result] == [
        datetime.datetime(2024, 1, 2, 9, 5, 6, 123000),
        None,
        None,
    ]


@pytest.mark.parametrize(
    "value, expected",
    [
        ("2024-01-02 09:05:06.999", 1704186306),
        ("1969-12-31 23:59:58.250", -1),
    ],
)
@pytest.mark.parametrize("function", ["unix_timestamp", "to_unix_timestamp", "sql"])
def test_unix_timestamp_milliseconds(session, value, expected, function):
    fmt = "yyyy-MM-dd HH:mm:ss.SSS"
    df = session.createDataFrame([(value,)], ["t"])
    if function == "sql":
        result = session.sql(f"SELECT unix_timestamp('{value}', '{fmt}')").first()[0]
    else:
        column = getattr(F, function)("t", F.lit(fmt) if function == "to_unix_timestamp" else fmt)
        result = df.select(column).first()[0]
    assert type(result) is int
    assert result == expected


@pytest.mark.parametrize("optimize", [None, False, True])
def test_unix_timestamp_after_parsing(session, optimize):
    if tuple(map(int, duckdb.__version__.split(".")[:2])) < (1, 3):
        pytest.skip("DuckDB 1.3 or later is required to parse Spark SSS time formats")
    session.conf.set("spark.sql.session.timeZone", "UTC")
    df = session.createDataFrame(
        [("2024-01-02 09:05:06.999",), ("1969-12-31 23:59:58.250",)], ["s"]
    )
    ts = F.to_timestamp("s", "yyyy-MM-dd HH:mm:ss.SSS")
    result = df.select(F.unix_timestamp(ts).alias("a"), F.to_unix_timestamp(ts).alias("b"))
    if optimize is None:
        rows = result.collect()
    else:
        rows = session._conn.execute(result.sql(dialect="duckdb", optimize=optimize)).fetchall()
    assert sorted(rows) == [(-1, -1), (1704186306, 1704186306)]
    assert all(type(value) is int for row in rows for value in row)


def test_nested_unix_timestamp_milliseconds(session):
    session.conf.set("spark.sql.session.timeZone", "UTC")
    df = session.sql(
        "SELECT unix_timestamp(from_unixtime("
        "unix_timestamp('1969-12-31 23:59:58.250', 'yyyy-MM-dd HH:mm:ss.SSS'), "
        "'yyyy-MM-dd HH:mm:ss'), 'yyyy-MM-dd HH:mm:ss')"
    )
    assert df.first() == (-1,)


@pytest.mark.parametrize("function", ["to_timestamp", "try_to_timestamp"])
def test_parse_nine_fraction_digits(session, function):
    fmt = "yyyy-MM-dd HH:mm:ss.SSSSSSSSS"
    df = session.createDataFrame([("2024-01-02 09:05:06.123456000",)], ["t"])
    with pytest.raises(ValueError, match="SSSSSSSSS"):
        df.select(
            getattr(F, function)("t", F.lit(fmt) if function == "try_to_timestamp" else fmt)
        ).collect()


def test_format_nine_fraction_digits(session):
    df = session.createDataFrame([(datetime.datetime(2024, 1, 2, 9, 5, 6, 123456),)], ["t"])
    with pytest.raises(ValueError, match="SSSSSSSSS"):
        df.select(F.date_format("t", "yyyy-MM-dd HH:mm:ss.SSSSSSSSS")).collect()


def test_format_contiguous_milliseconds(session):
    df = session.createDataFrame([(datetime.datetime(2024, 1, 2, 9, 5, 6, 123456),)], ["t"])
    assert df.select(F.date_format("t", "HHmmssSSS")).first() == ("090506123",)


def test_from_unixtime_contiguous_milliseconds(session):
    session.conf.set("spark.sql.session.timeZone", "UTC")
    df = session.createDataFrame([(1704186306,)], ["t"])
    assert df.select(F.from_unixtime("t", "HHmmssSSS")).first() == ("090506000",)


def test_format_contiguous_two_fraction_digits(session):
    df = session.createDataFrame([(datetime.datetime(2024, 1, 2, 9, 5, 6, 123456),)], ["t"])
    assert df.select(F.date_format("t", "HHmmssSS")).first() == ("090506SS",)


@pytest.mark.parametrize("function", ["to_timestamp", "try_to_timestamp"])
def test_parse_contiguous_milliseconds(session, function):
    if tuple(map(int, duckdb.__version__.split(".")[:2])) < (1, 3):
        pytest.skip("DuckDB 1.3 or later is required to parse Spark SSS time formats")
    fmt = "yyyy-MM-dd HHmmssSSS"
    df = session.createDataFrame([("2024-01-02 090506123",)], ["t"])
    assert df.select(
        getattr(F, function)("t", F.lit(fmt) if function == "try_to_timestamp" else fmt)
    ).first() == (datetime.datetime(2024, 1, 2, 9, 5, 6, 123000),)


def test_dayofweek_uses_spark_numbering(session):
    df = session.createDataFrame([("2015-04-05",), ("2015-04-11",), (None,)], ["dt"])

    assert [row[0] for row in df.select(F.dayofweek("dt")).collect()] == [1, 7, None]


@pytest.mark.parametrize("method", ["partitionBy", "orderBy"])
@pytest.mark.parametrize("cols", [(), ([],), ((),)])
def test_max_over_whole_dataframe_window(session, method, cols):
    df = session.createDataFrame([(1, 10.0), (2, 20.0)], ["year", "mpg"])
    window = getattr(Window, method)(*cols)

    result = df.withColumn("max_mpg", F.max("mpg").over(window)).orderBy("year").collect()

    assert [tuple(row) for row in result] == [(1, 10.0, 20.0), (2, 20.0, 20.0)]


def test_nth_value_respects_ignore_nulls(session):
    df = session.createDataFrame([(1, None), (2, 7)], "id int, v int")
    w = Window.orderBy("id").rowsBetween(Window.unboundedPreceding, Window.currentRow)

    result = df.select(
        "id",
        F.nth_value("v", 1).over(w).alias("default_value"),
        F.nth_value("v", 1, ignoreNulls=False).over(w).alias("respect_nulls"),
        F.nth_value("v", 1, ignoreNulls=True).over(w).alias("ignore_nulls"),
    ).orderBy("id")

    assert [tuple(row) for row in result.collect()] == [(1, None, None, None), (2, None, None, 7)]


def test_skewness_over_window(session):
    """skewness().over() should wrap each aggregate in the CASE expression with OVER."""
    expr = F.skewness("cola").over(Window.partitionBy("colb"))
    sql = expr.column_expression.sql(dialect="duckdb")
    assert "OVER" in sql
    assert "SKEWNESS" in sql
    # The CASE expression with conversion formula should be preserved in the window version
    assert "CASE" in sql
    # Each aggregate should be individually wrapped with OVER
    assert "SKEWNESS(cola) OVER (PARTITION BY colb)" in sql
    assert "COUNT(cola) OVER (PARTITION BY colb)" in sql


def test_skewness_aggregate(session):
    """skewness() without .over() should still produce the CASE expression for aggregate use."""
    expr = F.skewness("cola")
    sql = expr.column_expression.sql(dialect="duckdb")
    assert "CASE" in sql
    assert "SKEWNESS" in sql


def test_skewness_window_matches_aggregate(session):
    """Window skewness should produce the same values as aggregate skewness (issue #610)."""
    data = [{"a": 1}, {"a": 2}, {"a": 3}, {"a": 2}, {"a": 1}]
    df = session.createDataFrame(data)

    agg_result = df.select(F.skewness("a")).collect()[0][0]
    window_result = (
        df.withColumn("res", F.skewness("a").over(Window.partitionBy(F.lit(1))))
        .select("res")
        .collect()[0][0]
    )
    assert math.isclose(agg_result, window_result)


def test_skewness_expression_generates_correct_dialect_names():
    """exp.Skewness should generate the correct function name per dialect."""
    skew = exp.Skewness(this=exp.Column(this=exp.to_identifier("a")))
    assert "SKEWNESS" in skew.sql(dialect="duckdb")
    assert "SKEW" in skew.sql(dialect="snowflake")
    assert "SKEWNESS" in skew.sql(dialect="spark")


def test_percentile_matches_spark_continuous_interpolation(session):
    data = {"a": [1, 3, 2], "b": [4, 4, 6], "z": [7.0, 8.0, 9.0]}
    rows = [
        {key: value[index] for key, value in data.items()}
        for index in range(len(data[next(iter(data.keys()))]))
    ]
    df = session.createDataFrame(rows)

    result = df.select(
        F.percentile("a", 0.1).alias("a"),
        F.percentile("b", 0.5).alias("b"),
        F.percentile("z", 0.3).alias("z"),
    ).collect()[0]

    assert isinstance(result.a, float)
    assert isinstance(result.b, float)
    assert isinstance(result.z, float)
    assert math.isclose(result.a, 1.2000000000000002)
    assert math.isclose(result.b, 4.0)
    assert math.isclose(result.z, 7.6)


def test_broadcast_is_noop(session):
    left = session.createDataFrame([(1, "a"), (2, "b")], ["id", "l"])
    right = session.createDataFrame([(1, "x")], ["id", "r"])

    df = left.join(F.broadcast(right), "id")

    # broadcast() adds a regular join hint; sqlglot's DuckDB generator drops it
    # (QUERY_HINTS = False), so DuckDB never receives it.
    assert "BROADCAST" not in df.sql(dialect="duckdb").upper()
    assert [tuple(row) for row in df.collect()] == [(1, "a", "x")]
