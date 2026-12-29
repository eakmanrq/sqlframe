"""
Run UPDATE, MERGE and DELETE and check in the database which rows they changed.

The rows are read without SQLFrame's queries, because a query with the same mistake would agree with
a wrong statement.
"""

from __future__ import annotations

import typing as t

import pytest

from sqlframe.base.mixins.table_mixins import MergeSupportMixin
from sqlframe.base.table import WhenMatched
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
