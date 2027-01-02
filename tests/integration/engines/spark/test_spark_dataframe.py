import datetime
from unittest.mock import patch

import pytest

from sqlframe.base import types
from sqlframe.spark import SparkDataFrame, SparkSession
from sqlframe.spark import functions as F
from sqlframe.spark.window import Window

pytest_plugins = ["tests.integration.fixtures"]


@pytest.fixture()
def spark_datatypes(spark_session: SparkSession) -> SparkDataFrame:
    return spark_session.createDataFrame(
        [
            (
                1,
                2.0,
                "foo",
                {"a": 1},
                [types.Row(a=1, b=2)],
                [1, 2, 3],
                types.Row(a=1),
                datetime.date(2022, 1, 1),
                datetime.datetime(2022, 1, 1, 0, 0, 0),
                datetime.datetime(2022, 1, 1, 0, 0, 0, tzinfo=datetime.timezone.utc),
                True,
            )
        ],
        [
            "bigint_col",
            "double_col",
            "string_col",
            "map<string,bigint>_col",
            "array<struct<a:bigint,b:bigint>>",
            "array<bigint>_col",
            "struct<a:bigint>_col",
            "date_col",
            "timestampntz_col",
            "timestamptz_col",
            "boolean_col",
        ],
    )


def test_print_schema_basic(spark_employee: SparkDataFrame, capsys):
    spark_employee.printSchema()
    captured = capsys.readouterr()
    assert (
        captured.out.strip()
        == """
root
 |-- employee_id: int (nullable = false)
 |-- fname: string (nullable = false)
 |-- lname: string (nullable = false)
 |-- age: int (nullable = false)
 |-- store_id: int (nullable = false)""".strip()
    )


def test_print_schema_nested(spark_datatypes: SparkDataFrame, capsys):
    spark_datatypes.printSchema()
    captured = capsys.readouterr()
    assert (
        captured.out.strip()
        == """
root
 |-- bigint_col: bigint (nullable = false)
 |-- double_col: double (nullable = false)
 |-- string_col: string (nullable = false)
 |-- map<string,bigint>_col: map<string, bigint> (nullable = false)
 |    |-- key: string (nullable = true)
 |    |-- value: bigint (nullable = true)
 |-- array<struct<a:bigint,b:bigint>>: array<struct<a: bigint, b: bigint>> (nullable = false)
 |    |-- element: struct<a: bigint, b: bigint> (nullable = true)
 |    |    |-- a: bigint (nullable = true)
 |    |    |-- b: bigint (nullable = true)
 |-- array<bigint>_col: array<bigint> (nullable = false)
 |    |-- element: bigint (nullable = true)
 |-- struct<a:bigint>_col: struct<a: bigint> (nullable = false)
 |    |-- a: bigint (nullable = true)
 |-- date_col: date (nullable = true)
 |-- timestampntz_col: timestamp_ntz (nullable = true)
 |-- timestamptz_col: timestamp (nullable = true)
 |-- boolean_col: boolean (nullable = false)""".strip()
    )


def test_schema(spark_employee: SparkDataFrame):
    assert spark_employee.schema == types.StructType(
        [
            types.StructField(
                "employee_id",
                types.IntegerType(),
            ),
            types.StructField(
                "fname",
                types.StringType(),
            ),
            types.StructField(
                "lname",
                types.StringType(),
            ),
            types.StructField(
                "age",
                types.IntegerType(),
            ),
            types.StructField(
                "store_id",
                types.IntegerType(),
            ),
        ]
    )


def test_schema_nested(spark_datatypes: SparkDataFrame):
    assert isinstance(spark_datatypes.schema, types.StructType)
    struct_fields = list(spark_datatypes.schema)
    assert len(struct_fields) == 11
    assert struct_fields[0].name == "bigint_col"
    assert struct_fields[0].dataType == types.LongType()
    assert struct_fields[1].name == "double_col"
    assert struct_fields[1].dataType == types.DoubleType()
    assert struct_fields[2].name == "string_col"
    assert struct_fields[2].dataType == types.StringType()
    assert struct_fields[3].name == "map<string,bigint>_col"
    assert struct_fields[3].dataType == types.MapType(
        types.StringType(),
        types.LongType(),
    )
    assert struct_fields[4].name == "array<struct<a:bigint,b:bigint>>"
    assert struct_fields[4].dataType == types.ArrayType(
        types.StructType(
            [
                types.StructField(
                    "a",
                    types.LongType(),
                ),
                types.StructField(
                    "b",
                    types.LongType(),
                ),
            ]
        ),
    )
    assert struct_fields[5].name == "array<bigint>_col"
    assert struct_fields[5].dataType == types.ArrayType(
        types.LongType(),
    )
    assert struct_fields[6].name == "struct<a:bigint>_col"
    assert struct_fields[6].dataType == types.StructType(
        [
            types.StructField(
                "a",
                types.LongType(),
            ),
        ]
    )
    assert struct_fields[7].name == "date_col"
    assert struct_fields[7].dataType == types.DateType()
    assert struct_fields[8].name == "timestampntz_col"
    assert struct_fields[8].dataType == types.TimestampNTZType()
    assert struct_fields[9].name == "timestamptz_col"
    assert struct_fields[9].dataType == types.TimestampType()
    assert struct_fields[10].name == "boolean_col"
    assert struct_fields[10].dataType == types.BooleanType()


def test_explain(spark_employee: SparkDataFrame, capsys):
    spark_employee.explain()
    output = capsys.readouterr().out.strip()
    assert "== Physical Plan ==" in output
    assert "LocalTableScan" in output


def test_cast_aggregate_preserves_spark_label(spark_session: SparkSession):
    df = spark_session.createDataFrame([(1, 1), (1, 2)], "k int, v int")
    grouped = df.groupBy("k").agg(F.sum("v").cast("string"))

    assert grouped.collect()[0]["CAST(sum(v) AS STRING)"] == "3"
    with pytest.raises(ValueError, match="Number of column names"):
        grouped.toDF(*grouped.columns)


def test_to_df_counts_each_projection(spark_session: SparkSession):
    df = spark_session.createDataFrame([(1, [7, 8])], "k int, a array<int>")
    selected = df.select(F.col("k") + 1, F.posexplode("a").alias("i", "e"))
    assert len(selected.columns) == 2
    spark = spark_session.spark_session
    with patch.object(spark, "sql", wraps=spark.sql) as sql:
        with pytest.raises(ValueError, match="Number of column names.*2 != 3"):
            selected.toDF(*selected.columns)
        with pytest.raises(ValueError, match="toDF cannot rename multi-column aliases"):
            selected.toDF("key", "pos", "value")
        assert sql.call_count == 0


@pytest.mark.parametrize("function", ["hash", "row_number"])
def test_to_df_mixed_aliases(spark_session: SparkSession, function):
    df = spark_session.createDataFrame([(1, [7, 8])], "k int, a array<int>")
    middle = F.hash("k") if function == "hash" else F.row_number().over(Window.orderBy("k"))
    selected = df.select(F.col("k") + 1, middle.alias("m"), F.posexplode("a").alias("i", "e"))
    with pytest.raises(ValueError, match="toDF cannot rename multi-column aliases"):
        selected.toDF(*selected.columns)


def test_to_df_inline_has_unknown_width(spark_session: SparkSession):
    df = spark_session.sql("SELECT 1 AS k, array(named_struct('x', 1, 'y', 2)) AS l")
    selected = df.select("k", F.inline("l"))
    with pytest.raises(ValueError, match="Number of column names.*2 != 1"):
        selected.toDF("key", "value")

    expanded = selected.select("*")
    with patch.object(spark_session.spark_session, "sql") as sql:
        with pytest.raises(ValueError, match="Number of column names.*2 != 1"):
            expanded.toDF("key", "value")
        sql.assert_not_called()

    named = df.select(F.col("k").alias("k"), F.inline("l").alias("x", "y"))
    renamed = named.select("*").toDF("key", "first", "second")
    assert renamed.collect()[0].asDict() == {"key": 1, "first": 1, "second": 2}
