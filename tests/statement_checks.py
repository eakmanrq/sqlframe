"""
Run UPDATE, MERGE and DELETE and check in the database which rows they changed.

The rows are read without SQLFrame's queries, because a query with the same mistake would agree with
a wrong statement.
"""

from __future__ import annotations

import typing as t

import pytest

from sqlframe.base.mixins.table_mixins import MergeSupportMixin
from sqlframe.base.table import WhenMatched, WhenNotMatched
from sqlframe.base.util import get_func_from_session

# How SQLFrame asks DuckDB and Postgres for the types of a table's columns
READS_TYPES = ("DESCRIBE", "SELECT attname")


def stored(session, table: str, columns: str = "id, x") -> t.List[t.Tuple]:
    session._cur.execute(f"SELECT {columns} FROM {table} ORDER BY id")
    return [tuple(row) for row in session._cur.fetchall()]


def record_sql(session, monkeypatch: pytest.MonkeyPatch) -> t.List[str]:
    """Get a list that receives all the SQL that SQLFrame sends to the database from now on."""
    sent: t.List[str] = []
    execute = type(session)._execute

    def record(self, sql):
        sent.append(sql)
        return execute(self, sql)

    monkeypatch.setattr(type(session), "_execute", record)
    return sent


def get_statements(session, table: str, condition: t.Callable) -> t.Iterator[t.Any]:
    """The statements that write 5, 6 and 7 to the rows with this condition, and that delete them."""
    lit = get_func_from_session("lit", session)
    df = session.table(table)
    yield df.update({"x": lit(5)}, where=condition(df))
    if isinstance(df, MergeSupportMixin):
        source = session.createDataFrame(stored(session, table, "id"), ["other_id"])
        matches = df["id"] == source["other_id"]
        clause = WhenMatched().update({"x": lit(6)})
        yield df.merge(source, matches & condition(df), [clause])
        clause = WhenMatched(matches & condition(df)).update({"x": lit(7)})
        yield df.merge(source, matches, [clause])
    yield df.delete(condition(df))


def check(session, table: str, condition: t.Callable, ids: t.List[int]) -> None:
    """Update, merge and delete the rows with this condition. Only the rows with `ids` may change."""
    before = stored(session, table)
    *writes, delete = get_statements(session, table, condition)
    for value, statement in enumerate(writes, 5):
        statement.execute()
        assert stored(session, table) == [(id, value if id in ids else x) for id, x in before]
    delete.execute()
    assert stored(session, table) == [row for row in before if row[0] not in ids]


def check_refused(
    session, sent: t.List[str], table: str, condition: t.Callable, reason: str
) -> None:
    """None of the statements with this condition may reach the database, and the error says why."""
    before = stored(session, table, "*")
    for statement in get_statements(session, table, condition):
        sent.clear()
        with pytest.raises(ValueError, match="no rows were changed") as error:
            statement.execute()
        assert reason in str(error.value)
        assert all(sql.startswith(READS_TYPES) for sql in sent)
        assert stored(session, table, "*") == before


def check_floor_ceil(session, sent, F, overflow):
    """The same affected writes on both engines, with a row excluded by the corrected lookup."""
    if session._is_duckdb:
        key, one, two = "MAP(INT, INT)", "MAP([1], [1])", "MAP([1], [2])"
        changing = lambda t: (t["a"][0] == 30) & (t["k"][1] == 1)
    else:
        key, one, two = "JSONB", "'[1]'", "'[2]'"
        changing = lambda t: (t["a"][0] == 30) & (t["k"][0].cast("int") == 1)

    # The adjacent representable doubles just inside and outside the BIGINT range.
    values = [
        "'Infinity'",
        "'-Infinity'",
        "'NaN'",
        "NULL",
        "9223372036854774784.0",
        "9223372036854775808.0",
        "-9223372036854775808.0",
        "-9223372036854777856.0",
        "1e30",
        "-1e30",
        "2.7",
        "-2.7",
    ]
    session._execute(
        f"CREATE TABLE fc (id INT, a INT[], k {key}, v DOUBLE PRECISION, "
        "out_d DOUBLE PRECISION, out_i BIGINT, out_s VARCHAR)"
    )
    session._execute(
        "INSERT INTO fc VALUES "
        + ", ".join(
            f"({i}, ARRAY[30], {one}, CAST({value} AS DOUBLE PRECISION), -1, -1, '')"
            for i, value in enumerate(values, 1)
        )
        + f", (99, ARRAY[7], {two}, 'Infinity', -1, -1, 'keep')"
    )
    df = session.table("fc")
    for fn, pos, neg in ((F.floor, 2, -3), (F.ceil, 3, -2)):
        sent.clear()
        df.update({"out_d": fn(df["v"])}, where=changing(df)).execute()
        assert sum(sql.startswith("UPDATE") for sql in sent) == 1
        assert stored(session, "fc", "id, out_d") == [
            (1, float("inf")),
            (2, float("-inf")),
            (3, 0),
            (4, None),
            (5, 9223372036854774784),
            (6, 9223372036854775808),
            (7, -9223372036854775808),
            (8, -9223372036854777856),
            (9, 1e30),
            (10, -1e30),
            (11, pos),
            (12, neg),
            (99, -1),
        ]

        df.update(
            {"out_i": fn(df["v"])}, where=changing(df) & df["id"].isin(3, 4, 5, 7, 11, 12)
        ).execute()
        assert stored(session, "fc", "id, out_i") == [
            (1, -1),
            (2, -1),
            (3, 0),
            (4, None),
            (5, 9223372036854774784),
            (6, -1),
            (7, -9223372036854775808),
            (8, -1),
            (9, -1),
            (10, -1),
            (11, pos),
            (12, neg),
            (99, -1),
        ]
        if session._is_postgres:
            session._conn.commit()
        # Include a writable row and a second assignment to detect partial writes.
        before = stored(session, "fc", "id, out_d, out_i, out_s")
        for bad_id in (1, 2, 6, 8, 9, 10):
            sent.clear()
            with pytest.raises(overflow):
                df.update(
                    {"out_s": F.lit("changed"), "out_i": fn(df["v"])},
                    where=changing(df) & df["id"].isin(11, bad_id),
                ).execute()
            assert sum(sql.startswith("UPDATE") for sql in sent) == 1
            if session._is_postgres:
                session._conn.rollback()
            assert stored(session, "fc", "id, out_d, out_i, out_s") == before

    for assign, reason in [
        ({"out_s": F.floor(df["v"]) + 0}, "as text"),
        ({"out_s": F.ceil(df["v"])}, "as text"),
        ({"out_d": F.expr(f"floor({df['v'].expression.sql()}, 1)")}, "scale"),
        ({"out_d": F.expr(f"ceil({df['v'].expression.sql()}, 1)")}, "scale"),
    ]:
        sent.clear()
        with pytest.raises(ValueError, match="no rows were changed") as error:
            df.update(assign, where=changing(df)).execute()
        assert reason in str(error.value)
        assert all(sql.startswith(READS_TYPES) for sql in sent)
        assert stored(session, "fc", "id, out_d, out_i, out_s") == before

    if isinstance(df, MergeSupportMixin):
        session._execute("CREATE TABLE extremes (id INT, x DOUBLE PRECISION)")
        session._execute("INSERT INTO extremes VALUES (1, -1), (3, -1), (9, -1), (99, -1)")
        target = session.table("extremes")
        sent.clear()
        target.merge(
            df,
            target["id"] == df["id"],
            [
                WhenMatched(changing(df) & (F.floor(df["v"]) >= 0)).update({"x": F.ceil(df["v"])}),
                WhenNotMatched(changing(df) & (F.ceil(df["v"]) < -9223372036854775808.0)).insert(
                    {"id": df["id"], "x": F.floor(df["v"])}
                ),
            ],
        ).execute()
        assert sum(sql.startswith("MERGE") for sql in sent) == 1
        assert stored(session, "extremes") == [
            (1, float("inf")),
            (2, float("-inf")),
            (3, 0),
            (8, -9223372036854777856),
            (9, 1e30),
            (10, -1e30),
            (99, -1),
        ]

    sent.clear()
    df.delete(changing(df) & (F.floor(df["v"]) >= 9223372036854775808.0)).execute()
    assert stored(session, "fc", "id") == [(i,) for i in (2, 3, 4, 5, 7, 8, 10, 11, 12, 99)]
    df.delete(changing(df) & (F.ceil(df["v"]) < -9223372036854775808.0)).execute()
    assert stored(session, "fc", "id") == [(i,) for i in (3, 4, 5, 7, 11, 12, 99)]
    assert sum(sql.startswith("DELETE") for sql in sent) == 2
