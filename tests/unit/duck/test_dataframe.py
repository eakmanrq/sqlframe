import logging
import random
from unittest.mock import Mock, patch

import duckdb
import pytest

from sqlframe.duckdb import DuckDBSession
from sqlframe.duckdb import functions as F
from sqlframe.duckdb.window import Window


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


def test_to_df_counts_each_projection():
    df = DuckDBSession().createDataFrame([(1, [7, 8])], "k int, a array<int>")
    selected = df.select(F.col("k") + 1, F.posexplode("a").alias("i", "e"))
    assert len(selected.columns) == 2
    with pytest.raises(ValueError, match="Number of column names.*2 != 3"):
        selected.toDF(*selected.columns)

    with pytest.raises(ValueError, match="toDF cannot rename multi-column aliases"):
        selected.toDF("key", "pos", "value")

    renamed = df.select("k", F.col("k") + 1).toDF("id", "next_id")
    assert renamed.collect()[0].asDict() == {"id": 1, "next_id": 2}


def test_to_df_preserves_pending_results_and_transaction():
    conn = Mock(wraps=duckdb.connect())
    session = DuckDBSession(conn=conn)
    df = session.sql("SELECT * FROM (SELECT 7 AS k) t", qualify=False)
    missing = session.sql("SELECT * FROM missing_table", qualify=False)

    conn.execute("SELECT * FROM range(10000)")
    assert len(conn.fetchmany(10)) == 10
    conn.execute.reset_mock()
    df.toDF("id")
    assert conn.execute.call_count == 0
    assert len(conn.fetchall()) == 9990

    conn.execute("CREATE TABLE pending (k INTEGER)")
    conn.execute("BEGIN")
    conn.execute("INSERT INTO pending VALUES (7)")
    conn.execute.reset_mock()
    missing.toDF("id")
    assert conn.execute.call_count == 0
    conn.execute("COMMIT")
    assert conn.execute("SELECT * FROM pending").fetchall() == [(7,)]


def test_to_df_dynamic_projections(tmp_path):
    session = DuckDBSession()
    path = tmp_path / "one.parquet"
    session._conn.execute(f"COPY (SELECT 7 AS k) TO '{path}' (FORMAT PARQUET)")
    df = session.createDataFrame([(7, 8)], "k int, v int")
    parquet = session.sql(f"SELECT * FROM read_parquet('{path}')")
    pattern = df.select(F.expr("columns('^k$')"))
    wide = session.sql("SELECT * FROM (SELECT 7 AS k, 8 AS v) t", qualify=False)
    both = df.select(F.expr("columns('.*')"))

    with patch.object(session, "_execute", wraps=session._execute) as execute:
        renamed = parquet.toDF("id"), pattern.toDF("id")
        wide.toDF("id")
        both.toDF("id")
        assert execute.call_count == 0

    for result in renamed:
        assert result.collect()[0].asDict() == {"id": 7}


@pytest.mark.parametrize(
    "projection",
    [
        lambda: F.explode("st"),
        lambda: F.expr("unnest(st)"),
        lambda: F.explode("st").alias("e"),
        lambda: F.expr("abs(explode(a))").alias("e"),
        lambda: F.expr("abs(mystery(k))").alias("e"),
        lambda: F.expr("(*)"),
        lambda: F.expr("columns('^k$')"),
    ],
)
def test_to_df_unknown_width_uses_named_selects(projection):
    df = DuckDBSession().sql("SELECT 1 AS k, struct_pack(x := 2, y := 3) AS st, [7] AS a")
    selected = df.select(F.col("k") + 1, projection())
    with pytest.raises(ValueError, match="Number of column names.*2 != 1"):
        selected.toDF("a", "b")


def test_to_df_unexpanded_star():
    df = DuckDBSession().sql("SELECT k + 1, t.* FROM (SELECT 1 AS k, 2 AS v) t", qualify=False)
    with pytest.raises(ValueError, match="Number of column names.*2 != 1"):
        df.toDF("a", "b")


def test_to_df_window_count_is_one_column():
    df = DuckDBSession().createDataFrame([(1, [7])], "k int, a array<int>")
    w = Window.partitionBy("k")
    selected = df.select(
        F.count("*").over(w).alias("n"), F.col("k") + 1, F.posexplode("a").alias("i", "e")
    )
    with pytest.raises(ValueError, match="Number of column names.*3 != 4"):
        selected.toDF("a", "b", "c")


def test_to_df_aggregate_count_is_one_column():
    df = DuckDBSession().createDataFrame([(1, 2)], "k int, v int")
    grouped = df.groupBy("k").agg(F.count("*").alias("n"), F.sum("v").cast("string"))
    assert grouped.toDF("id", "n", "total").collect()[0].asDict() == {"id": 1, "n": 1, "total": "2"}


def test_to_df_projection_sequences():
    rng = random.Random(801)
    session = DuckDBSession()
    df = session.sql("SELECT 1 AS k, struct_pack(x := 2, y := 3) AS st")
    choices = [
        (F.explode("st"), False),
        (F.count("*").over(Window.partitionBy("k")).alias("n"), True),
        (F.col("k"), True),
        (F.expr("unnest(st)"), False),
        (F.explode("st").alias("e"), False),
    ]
    for _ in range(8):
        projections = [F.col("k") + 1]
        known = True
        for column, scalar in rng.sample(choices, len(choices)):
            projections.insert(rng.randrange(len(projections) + 1), column)
            known = known and scalar
            selected = df.select(*projections)
            names = [f"c{i}" for i in range(len(projections))]
            with patch.object(session, "_execute") as execute:
                if known:
                    assert selected.toDF(*names).columns == names
                else:
                    with pytest.raises(ValueError, match="Number of column names"):
                        selected.toDF(*names)
                execute.assert_not_called()


@pytest.mark.parametrize("function", ["hash", "row_number"])
def test_to_df_mixed_aliases(function):
    session = DuckDBSession()
    df = session.createDataFrame([(1, [7, 8])], "k int, a array<int>")
    middle = F.hash("k") if function == "hash" else F.row_number().over(Window.orderBy("k"))
    projections = [F.col("k") + 1, middle.alias("m"), F.posexplode("a").alias("i", "e")]
    rng = random.Random(801)
    for _ in range(6):
        selected = df.select(*projections)
        with patch.object(session, "_execute") as execute:
            with pytest.raises(ValueError, match="toDF cannot rename multi-column aliases"):
                selected.toDF(*selected.columns)
            execute.assert_not_called()
        rng.shuffle(projections)
        projections.insert(
            rng.randrange(len(projections) + 1), F.col("k").alias(f"k{len(projections)}")
        )


def test_to_df_unnest_after_star():
    session = DuckDBSession()
    df = session.sql("SELECT 1 AS k, unnest(struct_pack(x := 2, y := 3))", qualify=False)
    expanded = df.select("*")
    with patch.object(session, "_execute") as execute:
        with pytest.raises(ValueError, match="Number of column names.*2 != 1"):
            expanded.toDF("key", "value")
        execute.assert_not_called()
