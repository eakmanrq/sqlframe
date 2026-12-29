import logging

import pytest

from sqlframe.duckdb import DuckDBSession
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


def test_to_df_rejects_missing_cast_aggregate_name():
    session = DuckDBSession()
    df = session.createDataFrame([(1, 1), (1, 2)], "k int, v int")
    total = F.sum("v").cast("string")
    highest = F.max("v").alias("highest")
    grouped = df.groupBy("k").agg(total, highest)

    with pytest.raises(ValueError, match="Number of column names"):
        grouped.toDF(*grouped.columns)

    named = df.groupBy("k").agg(total.alias("total"), highest)
    named.toDF(*named.columns).write.saveAsTable("totals")
    assert [tuple(row) for row in session.table("totals").collect()] == [(1, "3", 2)]


def test_to_df_rejects_incomplete_projection():
    df = DuckDBSession().createDataFrame([(1, 2)], "k int, v int")
    selected = df.select("k", F.col("v") + 1)
    with pytest.raises(ValueError, match="Number of column names"):
        selected.toDF(*selected.columns)
    with pytest.raises(ValueError, match="Number of column names"):
        df.toDF("only_one")
