import typing as t

import pytest
from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql import functions as F

pytest_plugins = ["tests.integration.fixtures"]


def test_group_by(
    pyspark_employee: DataFrame,
    compare_frames: t.Callable,
    get_df: t.Callable,
    get_func: t.Callable,
):
    employee = get_df("employee")
    min = get_func("min", employee.session)
    df_employee = pyspark_employee.groupBy(pyspark_employee.age).agg(
        F.min(pyspark_employee.employee_id)
    )
    dfs_employee = employee.groupBy(employee.age).agg(min(employee.employee_id))
    compare_frames(df_employee, dfs_employee, compare_schema=False)


def test_group_by_where_non_aggregate(
    pyspark_employee: DataFrame,
    compare_frames: t.Callable,
    get_df: t.Callable,
    get_func: t.Callable,
):
    employee = get_df("employee")
    min = get_func("min", employee.session)
    col = get_func("col", employee.session)
    lit = get_func("lit", employee.session)
    df_employee = (
        pyspark_employee.groupBy(pyspark_employee.age)
        .agg(F.min(pyspark_employee.employee_id).alias("min_employee_id"))
        .where(F.col("age") > F.lit(50))
    )
    dfs_employee = (
        employee.groupBy(employee.age)
        .agg(min(employee.employee_id).alias("min_employee_id"))
        .where(col("age") > lit(50))
    )
    compare_frames(df_employee, dfs_employee)


def test_group_by_where_aggregate_like_having(
    pyspark_employee: DataFrame,
    compare_frames: t.Callable,
    get_df: t.Callable,
    get_func: t.Callable,
):
    employee = get_df("employee")
    min = get_func("min", employee.session)
    col = get_func("col", employee.session)
    lit = get_func("lit", employee.session)
    df_employee = (
        pyspark_employee.groupBy(pyspark_employee.age)
        .agg(F.min(pyspark_employee.employee_id).alias("min_employee_id"))
        .where(F.col("min_employee_id") > F.lit(1))
    )
    dfs_employee = (
        employee.groupBy(employee.age)
        .agg(min(employee.employee_id).alias("min_employee_id"))
        .where(col("min_employee_id") > lit(1))
    )
    compare_frames(df_employee, dfs_employee)


def test_cube(
    pyspark_employee: DataFrame,
    compare_frames: t.Callable,
    get_df: t.Callable,
    get_func: t.Callable,
    is_postgres: t.Callable,
    is_bigquery: t.Callable,
):
    employee = get_df("employee")
    max = get_func("max", employee.session)
    spark_agg_columns = [F.max(pyspark_employee.fname).alias("last_fname")]
    sqlf_agg_columns = [max(employee.fname).alias("last_fname")]
    if not is_postgres() and not is_bigquery():
        grouping_id = get_func("grouping_id", employee.session)
        spark_agg_columns.append(F.grouping_id().alias("g_id"))
        sqlf_agg_columns.append(grouping_id().alias("g_id"))
    df_employee = (
        pyspark_employee.cube("age", "store_id").agg(*spark_agg_columns).orderBy("age", "store_id")
    )
    dfs_employee = (
        employee.cube("age", "store_id").agg(*sqlf_agg_columns).orderBy("age", "store_id")
    )
    compare_frames(df_employee, dfs_employee)


def test_count(
    pyspark_employee: DataFrame,
    compare_frames: t.Callable,
    get_df: t.Callable,
):
    employee = get_df("employee")
    df = pyspark_employee.groupBy(pyspark_employee.age).count()
    dfs = employee.groupBy(employee.age).count()
    compare_frames(df, dfs)


def test_mean(
    pyspark_employee: DataFrame,
    compare_frames: t.Callable,
    get_df: t.Callable,
    is_redshift: t.Callable,
):
    if is_redshift():
        pytest.skip("Redshift will return an int for avg since the inputs are ints")
    employee = get_df("employee")
    df = pyspark_employee.groupBy().mean("age", "store_id")
    dfs = employee.groupBy().mean("age", "store_id")
    compare_frames(df, dfs)


def test_avg(
    pyspark_employee: DataFrame,
    compare_frames: t.Callable,
    get_df: t.Callable,
    is_redshift: t.Callable,
):
    if is_redshift():
        pytest.skip("Redshift will return an int for avg since the inputs are ints")
    employee = get_df("employee")
    df = pyspark_employee.groupBy("age").avg("store_id")
    dfs = employee.groupBy("age").avg("store_id")
    compare_frames(df, dfs)


def test_avg_without_columns(
    pyspark_session: SparkSession,
    get_session: t.Callable,
    compare_frames: t.Callable,
):
    rows = [(2, "Alice"), (2, "Bob"), (2, "Bob"), (5, "Bob")]
    spark_df = pyspark_session.createDataFrame(rows, ["age", "name"])
    session = get_session()
    sqlframe_df = session.createDataFrame(rows, ["age", "name"])

    expected = spark_df.groupBy().avg()
    actual = sqlframe_df.groupBy().avg()

    assert actual.columns == [session._sanitize_column_name("avg(age)")]
    assert actual.collect()[0][0] == 2.75
    compare_frames(expected, actual)


def test_avg_without_columns_with_dotted_numeric_name(
    pyspark_session: SparkSession,
    get_session: t.Callable,
    compare_frames: t.Callable,
):
    rows = [(2, "Alice"), (5, "Bob")]
    spark_df = pyspark_session.createDataFrame(rows, ["value", "name"]).withColumnRenamed(
        "value", "a.b"
    )
    session = get_session()
    sqlframe_df = session.createDataFrame(rows, ["value", "name"]).withColumnRenamed("value", "a.b")

    expected = spark_df.groupBy().agg(F.avg(F.col("`a.b`")).alias("avg(a.b)"))
    actual = sqlframe_df.groupBy().avg()

    assert actual.columns == [session._sanitize_column_name("avg(a.b)")]
    assert actual.collect()[0][0] == 3.5
    compare_frames(expected, actual)


def test_max_without_columns_after_grouping_by_column(
    pyspark_session: SparkSession,
    get_session: t.Callable,
    compare_frames: t.Callable,
):
    rows = [(2, "Alice"), (2, "Bob"), (2, "Bob"), (5, "Bob")]
    spark_df = pyspark_session.createDataFrame(rows, ["age", "name"])
    session = get_session()
    sqlframe_df = session.createDataFrame(rows, ["age", "name"])

    expected = spark_df.groupBy(spark_df.name).max().sort("name")
    actual = sqlframe_df.groupBy(sqlframe_df.name).max().sort("name")

    assert actual.columns == ["name", session._sanitize_column_name("max(age)")]
    assert [tuple(row) for row in actual.collect()] == [("Alice", 2), ("Bob", 5)]
    compare_frames(expected, actual)


def test_max_without_columns_includes_numeric_grouping_column(
    pyspark_session: SparkSession,
    get_session: t.Callable,
    compare_frames: t.Callable,
):
    rows = [(2, "Alice"), (2, "Bob"), (5, "Bob")]
    spark_df = pyspark_session.createDataFrame(rows, ["age", "name"])
    session = get_session()
    sqlframe_df = session.createDataFrame(rows, ["age", "name"])

    expected = spark_df.groupBy("age").max().sort("age")
    actual = sqlframe_df.groupBy("age").max().sort("age")

    assert actual.columns == ["age", session._sanitize_column_name("max(age)")]
    assert [tuple(row) for row in actual.collect()] == [(2, 2), (5, 5)]
    compare_frames(expected, actual)


def test_max(
    pyspark_employee: DataFrame,
    compare_frames: t.Callable,
    get_df: t.Callable,
):
    employee = get_df("employee")
    df = pyspark_employee.groupBy("age").max("store_id")
    dfs = employee.groupBy("age").max("store_id")
    compare_frames(df, dfs)


def test_min(
    pyspark_employee: DataFrame,
    compare_frames: t.Callable,
    get_df: t.Callable,
):
    employee = get_df("employee")
    df = pyspark_employee.groupBy("age").min("store_id")
    dfs = employee.groupBy("age").min("store_id")
    compare_frames(df, dfs)


def test_sum(
    pyspark_employee: DataFrame,
    compare_frames: t.Callable,
    get_df: t.Callable,
):
    employee = get_df("employee")
    df = pyspark_employee.groupBy("age").sum("store_id")
    dfs = employee.groupBy("age").sum("store_id")
    compare_frames(df, dfs)


def test_pivot_with_values(
    pyspark_employee: DataFrame,
    compare_frames: t.Callable,
    get_session: t.Callable,
    is_postgres: t.Callable,
):
    """Test pivot with explicit values list"""
    sqlf_spark = get_session()
    if is_postgres():
        pytest.skip("Pivot operation is not supported in Postgres")
    spark = pyspark_employee.sparkSession

    # Create test data based on PySpark documentation example
    df1 = spark.createDataFrame(
        [
            Row(course="dotNET", year=2012, earnings=10000),
            Row(course="Java", year=2012, earnings=20000),
            Row(course="dotNET", year=2012, earnings=5000),
            Row(course="dotNET", year=2013, earnings=48000),
            Row(course="Java", year=2013, earnings=30000),
        ]
    )

    # Create the same DataFrame in SQLFrame
    dfs1 = sqlf_spark.createDataFrame(
        [
            {
                "course": "dotNET",
                "year": 2012,
                "earnings": 10000,
            },
            {
                "course": "Java",
                "year": 2012,
                "earnings": 20000,
            },
            {
                "course": "dotNET",
                "year": 2012,
                "earnings": 5000,
            },
            {
                "course": "dotNET",
                "year": 2013,
                "earnings": 48000,
            },
            {
                "course": "Java",
                "year": 2013,
                "earnings": 30000,
            },
            #
            # Row(course="dotNET", year=2012, earnings=10000),
            # Row(course="Java", year=2012, earnings=20000),
            # Row(course="dotNET", year=2012, earnings=5000),
            # Row(course="dotNET", year=2013, earnings=48000),
            # Row(course="Java", year=2013, earnings=30000),
        ]
    )

    # Test pivot with explicit values
    df_pivot = df1.groupBy("year").pivot("course", ["dotNET", "Java"]).sum("earnings")
    dfs_pivot = dfs1.groupBy("year").pivot("course", ["dotNET", "Java"]).sum("earnings")

    compare_frames(df_pivot, dfs_pivot)


def test_pivot_without_values(
    pyspark_employee: DataFrame,
    compare_frames: t.Callable,
    get_session: t.Callable,
    is_postgres: t.Callable,
):
    """Test pivot without values (auto-detect)"""
    sqlf_spark = get_session()
    if is_postgres():
        pytest.skip("Pivot operation is not supported in Postgres")
    spark = pyspark_employee.sparkSession

    # Create test data based on PySpark documentation example
    df1 = spark.createDataFrame(
        [
            Row(course="dotNET", year=2012, earnings=10000),
            Row(course="Java", year=2012, earnings=20000),
            Row(course="dotNET", year=2012, earnings=5000),
            Row(course="dotNET", year=2013, earnings=48000),
            Row(course="Java", year=2013, earnings=30000),
        ]
    )

    # Create the same DataFrame in SQLFrame
    dfs1 = sqlf_spark.createDataFrame(
        [
            {
                "course": "dotNET",
                "year": 2012,
                "earnings": 10000,
            },
            {
                "course": "Java",
                "year": 2012,
                "earnings": 20000,
            },
            {
                "course": "dotNET",
                "year": 2012,
                "earnings": 5000,
            },
            {
                "course": "dotNET",
                "year": 2013,
                "earnings": 48000,
            },
            {
                "course": "Java",
                "year": 2013,
                "earnings": 30000,
            },
        ]
    )

    # Test pivot without values (auto-detect)
    df_pivot = df1.groupBy("year").pivot("course").sum("earnings")
    dfs_pivot = dfs1.groupBy("year").pivot("course").sum("earnings")

    compare_frames(df_pivot, dfs_pivot)


@pytest.mark.duckdb
@pytest.mark.local
@pytest.mark.parametrize(
    "channel_type, channels",
    [("string", ["web", None, "app", None]), ("int", [10, None, 2]), ("string", [None])],
)
def test_pivot_without_values_with_nulls(pyspark_session, duckdb_session, channel_type, channels):
    from sqlframe.duckdb import functions as duckdb_functions

    data = [("A", channel, i) for i, channel in enumerate(channels, start=1)]
    schema = f"team string, channel {channel_type}, amount int"

    def pivot(session):
        return session.createDataFrame(data, schema).groupBy("team").pivot("channel").sum("amount")

    expected = pivot(pyspark_session)
    actual = pivot(duckdb_session)
    assert actual.columns == expected.columns
    assert [tuple(row) for row in actual.collect()] == [tuple(row) for row in expected.collect()]
    selected = actual.where(duckdb_functions.col("null") > 0).select("team", "null")
    assert [tuple(row) for row in selected.collect()] == [
        tuple(row) for row in expected.select("team", "null").collect()
    ]


@pytest.mark.duckdb
@pytest.mark.local
@pytest.mark.parametrize("engine", ["duckdb", "spark"])
@pytest.mark.parametrize(
    "key, value", [("team", "null"), ("team", "NULL"), ("null", "web"), ("NULL", "web")]
)
def test_pivot_null_name_collision(pyspark_session, request, engine, key, value):
    session = request.getfixturevalue(f"{engine}_session")

    def grouped(session, null_channel):
        data = [("A", null_channel, 7), ("A", value, 9)]
        return session.createDataFrame(data, [key, "channel", "amount"]).groupBy(key)

    with pytest.raises(ValueError, match="duplicate column names"):
        grouped(session, None).pivot("channel").sum("amount")

    # Replacing the null, as the error suggests, keeps both amounts.
    expected = grouped(pyspark_session, "missing").pivot("channel").sum("amount")
    actual = grouped(session, "missing").pivot("channel").sum("amount")
    assert actual.sql()
    for df in (actual, actual.select("*")):
        assert [tuple(row) for row in df.collect()] == [tuple(row) for row in expected.collect()]


@pytest.mark.duckdb
@pytest.mark.local
@pytest.mark.parametrize("aliases", [["total"], ["total", "largest"]])
def test_pivot_null_name_collision_aggregation_alias(duckdb_session, aliases):
    from sqlframe.duckdb import functions as duckdb_functions

    def pivot(key):
        data = [("A", None, 7), ("A", "web", 9)]
        df = duckdb_session.createDataFrame(data, [key, "channel", "amount"])
        aggs = [duckdb_functions.sum("amount").alias(alias) for alias in aliases]
        return df.groupBy(key).pivot("channel").agg(*aggs)

    with pytest.raises(ValueError, match="duplicate column names for `null_total`"):
        pivot("null_total")
    assert [tuple(row) for row in pivot("total").select("*").collect()] == [
        ("A", *[7] * len(aliases), *[9] * len(aliases))
    ]


@pytest.mark.duckdb
@pytest.mark.local
@pytest.mark.parametrize("engine", ["duckdb", "spark"])
@pytest.mark.parametrize(
    "operation",
    [
        lambda df, other: df.alias("q").select("q.*"),
        lambda df, other: df.join(other, "null"),
        lambda df, other: df.join(other, ["null"], "left"),
        lambda df, other: df.join(other, "null", "right"),
        lambda df, other: df.join(other, "null", "outer"),
        lambda df, other: df.fillna({"null": 0}),
        lambda df, other: df.fillna(0, subset=["null"]),
    ],
    ids=["star", "inner", "left", "right", "outer", "fillna_dict", "fillna_subset"],
)
def test_pivot_null_column_operations(pyspark_session, request, engine, operation):
    def run(session):
        data = [("A", None, 7), ("A", "web", 9), ("B", "web", 3)]
        df = session.createDataFrame(data, ["team", "channel", "amount"])
        other = session.createDataFrame([(7, "x"), (8, "y")], ["null", "tag"])
        return operation(df.groupBy("team").pivot("channel").sum("amount"), other)

    expected = run(pyspark_session)
    actual = run(request.getfixturevalue(f"{engine}_session"))
    assert actual.sql()
    assert actual.columns == expected.columns
    actual_rows, expected_rows = actual.collect(), expected.collect()
    assert [row.__fields__ for row in actual_rows] == [row.__fields__ for row in expected_rows]
    assert sorted(map(tuple, actual_rows), key=str) == sorted(map(tuple, expected_rows), key=str)


def test_pivot_multiple_aggregations(
    pyspark_employee: DataFrame,
    compare_frames: t.Callable,
    get_session: t.Callable,
    is_postgres: t.Callable,
    is_snowflake: t.Callable,
    get_func: t.Callable,
):
    """Test pivot with multiple aggregation functions"""
    sqlf_spark = get_session()
    if is_postgres():
        pytest.skip("Pivot operation is not supported in Postgres")
    if is_snowflake():
        pytest.skip("Snowflake does not support pivot with multiple aggregations")
    spark = pyspark_employee.sparkSession

    # Create test data
    df1 = spark.createDataFrame(
        [
            Row(course="dotNET", year=2012, earnings=10000),
            Row(course="Java", year=2012, earnings=20000),
            Row(course="dotNET", year=2012, earnings=5000),
            Row(course="dotNET", year=2013, earnings=48000),
            Row(course="Java", year=2013, earnings=30000),
        ]
    )

    # Create the same DataFrame in SQLFrame
    dfs1 = sqlf_spark.createDataFrame(
        [
            {
                "course": "dotNET",
                "year": 2012,
                "earnings": 10000,
            },
            {
                "course": "Java",
                "year": 2012,
                "earnings": 20000,
            },
            {
                "course": "dotNET",
                "year": 2012,
                "earnings": 5000,
            },
            {
                "course": "dotNET",
                "year": 2013,
                "earnings": 48000,
            },
            {
                "course": "Java",
                "year": 2013,
                "earnings": 30000,
            },
        ]
    )

    # Get functions
    sqlf_sum = get_func("sum", sqlf_spark)
    sqlf_avg = get_func("avg", sqlf_spark)

    # Test pivot with agg() and multiple functions
    df_pivot = (
        df1.groupBy("year")
        .pivot("course", ["dotNET", "Java"])
        .agg(F.sum("earnings").alias("total_earnings"), F.avg("earnings").alias("avg_earnings"))
    )
    dfs_pivot = (
        dfs1.groupBy("year")
        .pivot("course", ["dotNET", "Java"])
        .agg(
            sqlf_sum("earnings").alias("total_earnings"), sqlf_avg("earnings").alias("avg_earnings")
        )
    )

    compare_frames(df_pivot, dfs_pivot)


def test_pivot_without_values_and_selects(
    pyspark_employee: DataFrame,
    compare_frames: t.Callable,
    get_session: t.Callable,
    is_postgres: t.Callable,
):
    """Test pivot without values (auto-detect)"""
    sqlf_spark = get_session()
    if is_postgres():
        pytest.skip("Pivot operation is not supported in Postgres")
    spark = pyspark_employee.sparkSession

    # Create test data based on PySpark documentation example
    df1 = spark.createDataFrame(
        [
            Row(course="dotNET", year=2012, earnings=10000),
            Row(course="Java", year=2012, earnings=20000),
            Row(course="dotNET", year=2012, earnings=5000),
            Row(course="dotNET", year=2013, earnings=48000),
            Row(course="Java", year=2013, earnings=30000),
        ]
    )

    # Create the same DataFrame in SQLFrame
    dfs1 = sqlf_spark.createDataFrame(
        [
            {
                "course": "dotNET",
                "year": 2012,
                "earnings": 10000,
            },
            {
                "course": "Java",
                "year": 2012,
                "earnings": 20000,
            },
            {
                "course": "dotNET",
                "year": 2012,
                "earnings": 5000,
            },
            {
                "course": "dotNET",
                "year": 2013,
                "earnings": 48000,
            },
            {
                "course": "Java",
                "year": 2013,
                "earnings": 30000,
            },
        ]
    )

    # Test pivot without values (auto-detect)
    df_pivot = df1.groupBy("year").pivot("course").sum("earnings").select("Java")
    dfs_pivot = dfs1.groupBy("year").pivot("course").sum("earnings").select("Java")

    compare_frames(df_pivot, dfs_pivot)
