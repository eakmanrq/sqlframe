from __future__ import annotations

import pytest
from pyspark.sql import SparkSession as PySparkSession

from tests.lambda_cases import CASES, Functions, assert_rows, rows

pytest_plugins = ["tests.integration.fixtures"]


@pytest.mark.parametrize("build, expected", CASES)
def test_lambda_parameter_names(request, get_engine_session_and_spark, build, expected):
    session = get_engine_session_and_spark()
    df = build(session, Functions(session, request))
    if isinstance(session, PySparkSession):
        assert rows(df.collect()) == expected
    else:
        assert_rows(session, df, expected)


def test_lambda_parameter_named_like_table(pyspark_session, spark_session):
    # The optimizer writes the column as `item.price`, which could also be the parameter's field.
    pyspark_session.sql(
        "CREATE OR REPLACE TEMP VIEW item AS SELECT 5L price, array(struct(1L AS price)) items"
    )
    F = Functions(spark_session)
    df = spark_session.table("item").select(
        F.transform("items", lambda item: item["price"] + F.col("price")).alias("r")
    )

    assert_rows(spark_session, df, [([6],)])
    pyspark_session.catalog.dropTempView("item")
