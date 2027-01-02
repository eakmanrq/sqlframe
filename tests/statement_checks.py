"""
Run UPDATE, MERGE and DELETE and check in the database which rows they changed.

The rows are read without SQLFrame's queries, because a query with the same mistake would agree with
a wrong statement.
"""

from __future__ import annotations

import typing as t

import pytest
from sqlglot import exp

from sqlframe.base.differences import SQLGLOT_VERSION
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

        # Only the direct assignment keeps the native extreme. Spark 4.3
        # clamps before comparison in non-ANSI mode and raises in ANSI mode.
        prior = stored(session, "fc", "id,out_i")
        df.update(
            {"out_i": F.lit(1)},
            where=changing(df) & (fn(df["v"]) > 2**63 - 1),
        ).execute()
        assert stored(session, "fc", "id,out_i") == prior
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
            (3, 0),
            (9, 1e30),
            (99, -1),
        ]

    sent.clear()
    df.delete(changing(df) & (F.floor(df["v"]) >= 9223372036854775808.0)).execute()
    assert stored(session, "fc", "id") == [(i,) for i in (2, 3, 4, 5, 7, 8, 10, 11, 12, 99)]
    df.delete(changing(df) & (F.ceil(df["v"]) < -9223372036854775808.0)).execute()
    # LONG_MAX widens to 2**63 in a DOUBLE comparison, while LONG_MIN is exact.
    assert stored(session, "fc", "id") == [(i,) for i in (2, 3, 4, 5, 7, 8, 10, 11, 12, 99)]
    assert sum(sql.startswith("DELETE") for sql in sent) == 2


def check_stopped(session, sent, table, build, reason):
    """Verify the whole statement, including later clauses, stopped before any DML."""
    before = stored(session, table, "*")
    sent.clear()
    with pytest.raises(ValueError, match="no rows were changed") as error:
        build().execute()
    assert reason in str(error.value), error.value
    assert all(sql.startswith(READS_TYPES) for sql in sent)
    assert stored(session, table, "*") == before


def check_sibling_functions(session, sent, F):
    # Only the assignment to x needs a correction. An ordinary id selector doesn't
    # make a second unverified assignment safe, even in a later MERGE clause.
    duck = session._is_duckdb
    tag, val = ("m MAP(INT, INT)", "MAP {1:1}") if duck else ("j JSONB", "'[1]'")
    session._execute(f"""
        CREATE TABLE siblings (id INT, a INT[], {tag}, n INT, d DATE, x INT, v DOUBLE PRECISION);
        INSERT INTO siblings VALUES (1, ARRAY[30,10], {val}, 4, '2024-01-07', -1, -1),
            (2, ARRAY[7,10], {val}, 9, '2024-01-08', -1, -1);
        CREATE TABLE more_siblings AS SELECT * FROM siblings;
        UPDATE more_siblings SET id = 3 WHERE id = 2
    """)
    target, src = session.table("siblings"), session.table("more_siblings")

    def corrected(t):
        return t.a[0] + (t.m[1] if duck else t.j[0].cast("int"))

    def stop(build, name):
        check_stopped(session, sent, "siblings", build, name)

    for name, fn in [
        ("sqrt", lambda t: F.abs(F.sqrt(t.n)) + 0),
        ("ln", lambda t: F.ln(t.n - 4) + 0)
        if duck
        else ("dayofweek", lambda t: F.dayofweek(t.d) + 0),
    ]:
        for values in [
            {"x": corrected(target), "v": fn(target)},
            {"v": fn(target), "x": corrected(target)},
        ]:
            stop(lambda: target.update(values, where=target.id == 1), name)
        if isinstance(target, MergeSupportMixin):
            for last in [
                WhenMatched().update({"v": fn(src)}),
                WhenNotMatched().insert({"id": src.id, "v": fn(src)}),
            ]:
                first = WhenMatched(target.id == 1).update({"x": corrected(src)})
                stop(lambda: target.merge(src, target.id == src.id, [first, last]), name)
    stop(
        lambda: target.update(
            {"v": F.expr("sqrt(n) + 0"), "x": corrected(target)}, where=target.id == 1
        ),
        "sqrt",
    )
    target.update({"v": F.sqrt(target.n) + 0}, where=target.id == 1).execute()
    assert stored(session, "siblings", "id,x,v") == [(1, -1, 2.0), (2, -1, -1.0)]
    target.update({"x": corrected(target), "v": F.abs(target.n)}, where=target.id == 1).execute()
    assert stored(session, "siblings", "id,x,v") == [(1, 31, 4.0), (2, -1, -1.0)]


def check_unicode_like(session, sent, F):
    duck = session._is_duckdb
    tag, val = ("m MAP(INT, INT)", "MAP {1:1}") if duck else ("j JSONB", "'[1]'")
    session._execute(f"CREATE TABLE patterns (id INT, a INT[], {tag}, s TEXT, x BOOLEAN)")
    for i, s in enumerate(
        ["İstanbul", "istanbul", "ΟΔΟΣ", "axb", "a_b", "a%b", "ab", "İstanbul"], 1
    ):
        session._execute(
            f"INSERT INTO patterns VALUES ({i}, ARRAY[{7 if i == 8 else 30}], {val}, '{s}', NULL)"
        )
    t = session.table("patterns")
    w = (t.a[0] == 30) & ((t.m[1] == 1) if duck else (t.j[0].cast("int") == 1))
    for pat in ("_stanbul", "i%", "istanbul", "οδοσ"):
        check_stopped(session, sent, "patterns", lambda: t.delete(w & t.s.ilike(pat)), "ILIKE")
        check_stopped(
            session, sent, "patterns", lambda: t.update({"x": t.s.ilike(pat)}, where=w), "ILIKE"
        )
    for pat in (r"a\xb", "a\\"):
        check_stopped(session, sent, "patterns", lambda: t.delete(w & t.s.like(pat)), "escape")
    safe = [(t.s.ilike("ab"), 7), (F.expr("s LIKE 'a!_%' ESCAPE '!'"), 5)]
    if not duck:
        safe += [(t.s.like(r"a\_b"), 5), (t.s.like(r"a\%b"), 6)]
    for like, want in safe:
        sent.clear()
        t.update({"x": like}, where=w).execute()
        assert sum(q.startswith("UPDATE") for q in sent) == 1
        assert stored(session, "patterns") == [
            (i, i == want if i < 8 else None) for i in range(1, 9)
        ]


def check_rounding_precision(session, sent, F, fn):
    # The second lookup also needs correction on SQLGlot versions before 30.41.
    duck = session._is_duckdb
    key, one = ("m MAP(INT,INT)", "MAP {1:1}") if duck else ("j JSONB", "'[1]'")
    session._execute(f"""
        CREATE TABLE exact_values(id INT, a INT[], {key}, b BIGINT, v DOUBLE PRECISION,
            i BIGINT, x BOOLEAN, n DECIMAL(22,0), cents DECIMAL(22,2));
        INSERT INTO exact_values(id,a,{"m" if duck else "j"},b,v) VALUES
            (1,ARRAY[30],{one},9007199254740993,9007199254740991),
            (2,ARRAY[30],{one},-9007199254740993,-9007199254740991),
            (3,ARRAY[30],{one},9007199254740991,1234567890123456),
            (4,ARRAY[7],{one},9007199254740993,9007199254740991),
            (5,ARRAY[30],{one},5,576460752303423616),
            (6,ARRAY[30],{one},6,9223372036854774784),
            (7,ARRAY[30],{one},7,-9223372036854775808);
        CREATE TABLE exact_dst AS SELECT id,i,x,n,cents FROM exact_values WHERE id IN (1,4)
    """)
    t = session.table("exact_values")

    def gate():
        return (t.a[0] == 30) & ((t.m[1] == 1) if duck else (t.j[0].cast("int") == 1))

    def values():
        return {"i": fn(t.b), "x": fn(t.b) == 2**53, "n": fn(t.v) + 0, "cents": fn(t.v)}

    expected = [
        (1, 2**53 + 1, False, 2**53 - 1, 2**53 - 1),
        (2, -(2**53 + 1), False, 1 - 2**53, 1 - 2**53),
        (3, 2**53 - 1, False, 1234567890123456, 1234567890123456),
        (4, None, None, None, None),
    ]
    # PySpark 4.3.0 INSERT uses DOUBLE's decimal representation for round,
    # but the exact LONG for floor and ceil.
    for i, exact, rounded in (
        (5, 576460752303423616, 576460752303423620),
        (6, 9223372036854774784, 9223372036854774800),
        (7, -9223372036854775808, -9223372036854776000),
    ):
        n = rounded if fn is F.round else exact
        expected.append((i, i, False, n, n))
    columns = "id,i,x,n,cents"
    sent.clear()
    t.delete(gate() & (fn(t.b) == 2**53)).execute()
    assert sum(sql.startswith("DELETE") for sql in sent) == 1
    assert stored(session, "exact_values", "id") == [(row[0],) for row in expected]
    t.update(values(), where=gate()).execute()
    assert stored(session, "exact_values", columns) == expected
    t.update(
        {"i": F.floor(F.round(F.ceil(t.b))), "cents": fn(t.v).cast("decimal(22,2)")},
        where=gate(),
    ).execute()
    assert stored(session, "exact_values", columns) == expected
    # Parsing a Spark SQL string can yield TryCast rather than Cast.
    name = "floor" if fn is F.floor else "ceil" if fn is F.ceil else "round"
    sql = f"CAST({name}(v) AS DECIMAL(22,2))"
    if not duck and fn is F.round:
        check_stopped(
            session,
            sent,
            "exact_values",
            lambda: t.update({"cents": F.expr(sql)}, where=gate()),
            "round",
        )
    else:
        t.update({"cents": F.expr(sql)}, where=gate()).execute()
        assert stored(session, "exact_values", columns) == expected
    if duck:
        t.update({"cents": F.expr(f"TRY_CAST({name}(v) AS DECIMAL(3,0))")}, where=gate()).execute()
        assert stored(session, "exact_values", "id,cents") == [(r[0], None) for r in expected]
    dst = session.table("exact_dst")
    if isinstance(dst, MergeSupportMixin):
        dst.merge(
            t,
            dst.id == t.id,
            [
                WhenMatched(gate() & (fn(t.b) != 2**53)).update(values()),
                WhenNotMatched(gate()).insert({"id": t.id, **values()}),
            ],
        ).execute()
        assert sum(sql.startswith("MERGE") for sql in sent) == 1
        assert stored(session, "exact_dst", columns) == expected


def check_integer_intermediates(session, sent, F):
    duck = session._is_duckdb
    key, one = ("m MAP(INT,INT)", "MAP {1:1}") if duck else ("j JSONB", "'[1]'")
    session._execute(f"""
        CREATE TABLE precise(id INT, a INT[], {key}, b BIGINT, v DOUBLE PRECISION,
            n DECIMAL(24,0), x BOOLEAN);
        INSERT INTO precise VALUES
            (1,ARRAY[30],{one},9007199254740993,9007199254740992,NULL,NULL),
            (2,ARRAY[30],{one},-9007199254740993,-9007199254740992,NULL,NULL),
            (3,ARRAY[30],{one},7,576460752303423616,NULL,NULL),
            (4,ARRAY[7],{one},1,1,NULL,NULL),
            (5,ARRAY[30],{one},9,'NaN',NULL,NULL),
            (6,ARRAY[30],{one},8,NULL,NULL,NULL);
        CREATE TABLE precise_dst AS SELECT id,n,x FROM precise WHERE id IN (1,4)
    """)
    t = session.table("precise")

    def gate():
        return (t.a[0] == 30) & ((t.m[1] == 1) if duck else (t.j[0].cast("int") == 1))

    t.delete(gate() & (F.floor(t.v) == t.b)).execute()
    assert stored(session, "precise", "id") == [(i,) for i in range(1, 7)]

    def values():
        return {"x": t.b == F.ceil(t.v), "n": F.round(F.floor(t.v) + 1)}

    expected = [
        (1, 2**53 + 1, False),
        (2, 1 - 2**53, False),
        (3, 576460752303423617, False),
        (4, None, None),
        (5, 1, False),
        (6, None, None),
    ]
    t.update(values(), where=gate()).execute()
    assert stored(session, "precise", "id,n,x") == expected
    dst = session.table("precise_dst")
    if isinstance(dst, MergeSupportMixin):
        dst.merge(
            t,
            dst.id == t.id,
            [
                WhenMatched(gate()).update(values()),
                WhenNotMatched(gate()).insert({"id": t.id, **values()}),
            ],
        ).execute()
        assert stored(session, "precise_dst", "id,n,x") == expected
    for n in (
        F.floor(F.ceil(t.b) + 0),
        F.coalesce(t.b, F.floor(t.v)),
        F.when(t.id == 0, F.ceil(t.v)).otherwise(t.b),
    ):
        t.update({"n": n}, where=gate()).execute()
        assert stored(session, "precise", "id,n") == [
            (1, 2**53 + 1),
            (2, -(2**53 + 1)),
            (3, 7),
            (4, None),
            (5, 9),
            (6, 8),
        ]
    for n in (
        F.round(F.floor(t.v) * 1),
        F.round(F.coalesce(F.floor(t.v), t.id)),
        F.expr("TRY_CAST(round(floor(v)+0) AS DECIMAL(24,0))"),
    ):
        t.update({"n": n}, where=gate() & (t.id == 3)).execute()
        assert stored(session, "precise", "id,n")[2] == (3, 576460752303423616)
    t.update({"n": F.expr("TRY_CAST(floor(v) AS DECIMAL(5,2))")}, where=gate()).execute()
    assert stored(session, "precise", "id,n") == [
        (1, None),
        (2, None),
        (3, None),
        (4, None),
        (5, 0),
        (6, None),
    ]


def check_mixed_rounding(session, F):
    duck = session._is_duckdb
    key, one = ("m MAP(INT,INT)", "MAP {1:1}") if duck else ("j JSONB", "'[1]'")
    session._execute(f"""
        CREATE TABLE mixed(id INT, a INT[], {key}, v DOUBLE PRECISION, n DECIMAL(28,2));
        INSERT INTO mixed VALUES (1,ARRAY[30],{one},576460752303423616,NULL),
            (2,ARRAY[30],{one},'NaN',NULL),(3,ARRAY[30],{one},NULL,NULL),
            (4,ARRAY[30],{one},'9223372036854775808',NULL),
            (5,ARRAY[30],{one},'-18446744073709551616',NULL),
            (6,ARRAY[7],{one},2.5,NULL)
    """)
    t = session.table("mixed")
    for n in (
        F.when(t.id == 1, F.floor(t.v)).otherwise(F.round(t.v)),
        F.when(t.id != 1, F.round(t.v)).otherwise(F.floor(t.v)),
    ):
        gate = (t.a[0] == 30) & ((t.m[1] == 1) if duck else (t.j[0].cast("int") == 1))
        t.update({"n": n}, where=gate).execute()
        assert stored(session, "mixed", "id,n") == [
            (1, 576460752303423620),
            (2, None),
            (3, None),
            (4, 9223372036854776000),
            (5, -18446744073709552000),
            (6, None),
        ]


def check_indexed_long(session, sent, F):
    duck = session._is_duckdb
    key, one = ("m MAP(INT,INT)", "MAP {1:1}") if duck else ("j JSONB", "'[1]'")
    session._execute(f"""
        CREATE TABLE measures(id INT, a INT[], {key}, v DOUBLE PRECISION, b BIGINT, x BOOLEAN);
        INSERT INTO measures VALUES
            (1,ARRAY[30],{one},9007199254740992,9007199254740993,NULL),
            (2,ARRAY[30],{one},-9007199254740992,-9007199254740993,NULL),
            (3,ARRAY[30],{one},1,1,NULL), (4,ARRAY[7],{one},1,1,NULL);
        CREATE TABLE measure_dst AS SELECT id,x FROM measures WHERE id IN (1,4)
    """)
    t = session.table("measures")
    dst = session.table("measure_dst")

    def gate():
        return (t.a[0] == 30) & ((t.m[1] == 1) if duck else (t.j[0].cast("int") == 1))

    expected = [(1, False), (2, False), (3, True), (4, None)]
    for condition in (gate(), t.a[0] == 30):
        for check in (
            F.array(F.floor(t.v))[0] == t.b,
            F.array(F.floor(t.v), t.b)[1] == F.floor(t.v),
            F.array(F.array(t.b), F.array(F.ceil(t.v)))[0][0] == F.ceil(t.v),
            t.b == F.array(F.ceil(t.v))[0],
            F.array(F.floor(t.v)) == F.array(t.b),
            F.array_contains(F.array(F.ceil(t.v)), t.b),
        ):
            sent.clear()
            t.update({"x": check}, where=condition.copy()).execute()
            assert sum(q.startswith("UPDATE") for q in sent) == 1
            assert stored(session, "measures") == expected
            session._execute("UPDATE measures SET x=NULL")
    predicate = F.array(F.floor(t.v))[0] == t.b
    if isinstance(dst, MergeSupportMixin):
        dst.merge(
            t,
            dst.id == t.id,
            [
                WhenMatched(gate()).update({"x": predicate.copy()}),
                WhenNotMatched(gate()).insert({"id": t.id, "x": predicate.copy()}),
            ],
        ).execute()
        assert stored(session, "measure_dst") == expected
    t.delete(gate() & predicate).execute()
    assert stored(session, "measures", "id") == [(1,), (2,), (4,)]


def check_wide_double(session, sent, F):
    duck = session._is_duckdb
    key, one = ("m MAP(INT,INT)", "MAP {1:1}") if duck else ("j JSONB", "'[1]'")
    session._execute(f"""
        CREATE TABLE wide_amount(id INT, a INT[], {key}, v DOUBLE PRECISION, n DECIMAL(38,2));
        INSERT INTO wide_amount VALUES
            (1,ARRAY[30],{one},'2.4178516392292583e24',NULL),
            (2,ARRAY[30],{one},'-2.4758800785707605e27',NULL),
            (3,ARRAY[30],{one},'5.902958103587057e20',NULL),
            (4,ARRAY[30],{one},'9223372036854775808',NULL),
            (5,ARRAY[7],{one},'2.4178516392292583e24',42),
            (6,ARRAY[30],{one},'Infinity',42), (7,ARRAY[30],{one},'-Infinity',42),
            (8,ARRAY[30],{one},'NaN',42), (9,ARRAY[30],{one},NULL,42),
            (10,ARRAY[30],{one},'1.9342813113834084e25',NULL),
            (11,ARRAY[30],{one},'-2.7408638493715244e25',NULL),
            (12,ARRAY[30],{one},'1.934281311383409e25',NULL),
            (13,ARRAY[30],{one},'1.934281311383408e25',NULL);
        CREATE TABLE wide_dst AS SELECT id,n FROM wide_amount WHERE id IN (1,5)
    """)
    t = session.table("wide_amount")
    dst = session.table("wide_dst")

    def gate():
        return (t.a[0] == 30) & ((t.m[1] == 1) if duck else (t.j[0].cast("int") == 1))

    expected = [
        (1, 2417851639229258300000000),
        (2, -2475880078570760500000000000),
        (3, 590295810358705650000),
        (4, 9223372036854776000),
        (5, 42),
        (6, None),
        (7, None),
        (8, None),
        (9, None),
        (10, 19342813113834083000000000),
        (11, -27408638493715243000000000),
        (12, 19342813113834090000000000),
        (13, 19342813113834080000000000),
    ]
    sent.clear()
    t.update({"n": F.round(t.v)}, where=gate()).execute()
    assert sum(q.startswith("UPDATE") for q in sent) == 1
    assert stored(session, "wide_amount", "id,n") == expected
    if duck:
        session._execute("UPDATE wide_amount SET n=NULL WHERE id<5")
        t.update({"n": F.expr("CAST(round(v) AS DECIMAL(38,2))")}, where=gate()).execute()
        assert stored(session, "wide_amount", "id,n") == expected
    if isinstance(dst, MergeSupportMixin):
        dst.merge(
            t,
            dst.id == t.id,
            [
                WhenMatched(gate()).update({"n": F.round(t.v)}),
                WhenNotMatched(gate()).insert({"id": t.id, "n": F.round(t.v)}),
            ],
        ).execute()
        assert stored(session, "wide_dst", "id,n") == expected


def check_array_branches(session, sent, F):
    duck = session._is_duckdb
    key, one = ("m MAP(INT,INT)", "MAP {1:1}") if duck else ("j JSONB", "'[1]'")
    session._execute(f"""
        CREATE TABLE readings(id INT, a INT[], {key}, v DOUBLE PRECISION, b BIGINT,
            ba BIGINT[], x BOOLEAN, n DECIMAL(24,2));
        INSERT INTO readings VALUES
            (1,ARRAY[30],{one},9007199254740992,9007199254740993,ARRAY[9007199254740993],NULL,NULL),
            (2,ARRAY[30],{one},-9007199254740992,-9007199254740993,ARRAY[-9007199254740993],NULL,NULL),
            (3,ARRAY[7],{one},1,1,ARRAY[1],NULL,NULL),
            (4,ARRAY[30],{one},1,1,ARRAY[1],NULL,NULL),
            (5,ARRAY[30],{one},'576460752303423616',0,ARRAY[0],NULL,NULL),
            (6,ARRAY[30],{one},'9223372036854774784',0,ARRAY[0],NULL,NULL)
    """)
    t = session.table("readings")
    gate = (t.a[0] == 30) & ((t.m[1] == 1) if duck else (t.j[0].cast("int") == 1))
    selected = F.when(t.id > 0, F.array(F.floor(t.v))).otherwise(t.ba)
    other = F.coalesce(F.array(F.ceil(t.v)), t.ba)
    sent.clear()
    t.delete(gate.copy() & (t.id < 4) & (selected.copy()[0] == t.b)).execute()
    assert stored(session, "readings", "id") == [(i,) for i in range(1, 7)]
    expected = [(1, False), (2, False), (3, None), (4, True), (5, False), (6, False)]
    for check in (
        selected.copy() == t.ba,
        t.ba == other.copy(),
        t.b == selected.copy()[0],
        other.copy()[0].isin(t.b),
    ):
        t.update({"x": check}, where=gate.copy()).execute()
        assert stored(session, "readings") == expected
        session._execute("UPDATE readings SET x=NULL")
    t.update({"n": F.round(selected.copy()[0] * 1)}, where=gate.copy()).execute()
    assert stored(session, "readings", "id,n") == [
        (1, 2**53),
        (2, -(2**53)),
        (3, None),
        (4, 1),
        (5, 576460752303423616),
        (6, 9223372036854774784),
    ]
    t.delete(gate & (selected[0] == t.b)).execute()
    assert stored(session, "readings", "id") == [(1,), (2,), (3,), (5,), (6,)]
    assert sum(s.startswith("DELETE") for s in sent) == 2


def check_repeated_assignment(session, sent, F):
    duck = session._is_duckdb
    key, one = ("m MAP(INT,INT)", "MAP {1:1}") if duck else ("j JSONB", "'[1]'")
    session._execute(f"""
        CREATE TABLE readings_by_scale(id INT, a INT[], {key}, x DOUBLE PRECISION,
            n DECIMAL(38,0), d DECIMAL(38,2), c DECIMAL(38,4), e DECIMAL(38,2));
        INSERT INTO readings_by_scale VALUES
            (1,ARRAY[30],{one},'1.9342813113834084e25',0,0,0,0),
            (2,ARRAY[30],{one},-2.5,0,0,0,0),
            (3,ARRAY[7],{one},2,1,2,3,4)
    """)
    t = session.table("readings_by_scale")
    # With no lookup correction there is no destination verification.
    # Keep the old binding error instead of allowing a new, lossy DOUBLE write.
    unchanged = t.a[0] == 30
    if SQLGLOT_VERSION >= (30, 41):
        unchanged = (t.m[1] == 1) if duck else (t.j[0].cast("int") == 1)
    column = t.x
    sent.clear()
    with pytest.raises(ValueError, match="Column `x` does not exist in the table"):
        t.update({"d": column, "c": column}, where=(t.id < 3) & unchanged.copy()).execute()
    # Binding a separate SQL input cannot resolve the shared column.
    column = F.round(t.x)
    with pytest.raises(ValueError, match="Column `x` does not exist in the table"):
        t.update(
            {"d": column, "c": column, "n": F.expr("floor(x)")}, where=(t.id < 3) & unchanged
        ).execute()
    assert not any(s.startswith("UPDATE") for s in sent)
    assert stored(session, "readings_by_scale", "id,n,d,c") == [
        (1, 0, 0, 0),
        (2, 0, 0, 0),
        (3, 1, 2, 3),
    ]

    gate = (t.a[0] == 30) & ((t.m[1] == 1) if duck else (t.j[0].cast("int") == 1))
    rounded = F.round(t.x)
    sent.clear()
    t.update({"n": rounded, "d": rounded, "c": rounded}, where=gate).execute()
    assert sum(s.startswith("UPDATE") for s in sent) == 1
    amount = 19342813113834083000000000
    assert stored(session, "readings_by_scale", "id,n,d,c") == [
        (1, amount, amount, amount),
        (2, -3, -3, -3),
        (3, 1, 2, 3),
    ]

    cast = F.round(t.x).cast("decimal(38,2)")
    gate = (t.a[0] == 30) & ((t.m[1] == 1) if duck else (t.j[0].cast("int") == 1))
    sent.clear()
    t.update({"d": cast, "e": cast}, where=gate).execute()
    assert sum(s.startswith("UPDATE") for s in sent) == 1
    assert stored(session, "readings_by_scale", "id,d,e") == [
        (1, amount, amount),
        (2, -3, -3),
        (3, 2, 4),
    ]


def check_rounded_array_consumer(session, sent, F, operation):
    duck = session._is_duckdb
    key, one = ("m MAP(INT,INT)", "MAP {1:1}") if duck else ("j JSONB", "'[1]'")
    session._execute(f"""
        CREATE TABLE amounts(id INT, a INT[], {key}, v DOUBLE PRECISION, b BIGINT,
            ba BIGINT[], n DECIMAL(24,2));
        INSERT INTO amounts VALUES
            (1,ARRAY[30],{one},9007199254740992,9007199254740993,ARRAY[1],NULL),
            (2,ARRAY[30],{one},-9007199254740992,-9007199254740993,ARRAY[1],NULL),
            (3,ARRAY[7],{one},1,1,ARRAY[1],NULL),
            (4,ARRAY[30],{one},9007199254740992,9007199254740992,ARRAY[1],NULL),
            (5,ARRAY[30],{one},'576460752303423616',0,ARRAY[1],NULL),
            (6,ARRAY[30],{one},'9223372036854774784',0,ARRAY[1],NULL),
            (7,ARRAY[30],{one},'-576460752303423616',0,ARRAY[1],NULL),
            (8,ARRAY[30],{one},'-9223372036854774784',0,ARRAY[1],NULL)
    """)
    t = session.table("amounts")
    gate = (t.a[0] == 30) & ((t.m[1] == 1) if duck else (t.j[0].cast("int") == 1))
    array = F.array(F.floor(t.v))
    if callable(operation):
        item = operation(t, array)
    elif operation == "slice":
        item = F.slice(array, 1, 1)[0]
    else:
        item = getattr(F, operation)(F.coalesce(array, t.ba))
    rounded = F.round(item * 1)
    expected = [
        (1, 2**53),
        (2, -(2**53)),
        (3, None),
        (4, 2**53),
        (5, 576460752303423616),
        (6, 9223372036854774784),
        (7, -576460752303423616),
        (8, -9223372036854774784),
    ]
    sent.clear()
    if duck and SQLGLOT_VERSION < (30, 34) and item.expression.find(exp.ArrayRemove):
        # On this version LIST_FILTER also drops NULL elements.
        check_stopped(
            session, sent, "amounts", lambda: t.update({"n": rounded}, where=gate), "array_remove"
        )
        return
    t.update({"n": rounded.copy()}, where=gate.copy()).execute()
    assert stored(session, "amounts", "id,n") == expected
    if not duck:
        session._execute(
            "CREATE TABLE totals AS SELECT id AS k, NULL::DECIMAL(24,2) n FROM amounts WHERE id IN (1,3,5)"
        )
        dst = session.table("totals")
        dst.merge(
            t,
            dst.k == t.id,
            [
                WhenMatched(gate.copy()).update({"n": rounded.copy()}),
                WhenNotMatched(gate.copy()).insert({"k": t.id, "n": rounded.copy()}),
            ],
        ).execute()
        assert stored(session, "totals", "k AS id,n") == expected
        assert sum(s.startswith("MERGE") for s in sent) == 1
    t.delete(gate & (rounded == t.b)).execute()
    assert stored(session, "amounts", "id,n") == [row for row in expected if row[0] != 4]
    assert sum(s.startswith("UPDATE") for s in sent) == 1
    assert sum(s.startswith("DELETE") for s in sent) == 1


def check_rounded_arithmetic(session, sent, F, operation):
    """Compare the filter separately from the stored LONG, including an excluded row."""
    duck = session._is_duckdb
    key, one = ("m MAP(INT,INT)", "MAP {1:1}") if duck else ("j JSONB", "'[1]'")
    session._execute(f"""
        CREATE TABLE arith(id INT, a INT[], {key}, v DOUBLE PRECISION, n DECIMAL(38,0));
        INSERT INTO arith VALUES
            (1,ARRAY[30],{one},'18446744073709551616',0),
            (2,ARRAY[30],{one},2049.5,0),
            (3,ARRAY[7],{one},'18446744073709551616',999),
            (4,ARRAY[30],{one},'-18446744073709551616',0),
            (5,ARRAY[30],{one},-2049.5,0),
            (6,ARRAY[30],{one},'-9223372036854775808',0)
    """)
    t = session.table("arith")
    gate = (t.a[0] == 30) & ((t.m[1] == 1) if duck else (t.j[0].cast("int") == 1))
    # PySpark 4.3, ANSI off. ANSI on raises on the out-of-range conversion
    # or overflow. Neither case is a direct, native FLOOR or CEIL result.
    if operation == "positive":
        gate = gate & (t.id <= 3)
        value = F.floor(t.v) - 1024
        expected = [2**63 - 1 - 1024, 1025, 999, 0, 0, 0]
        predicate = value > expected[0]
    elif operation in ("minimum", "cast", "sql_floor", "sql_ceil"):
        gate = gate & t.id.isin(2, 3, 6)
        if operation == "minimum":
            value = F.floor(t.v) - 1
        elif operation == "cast":
            value = F.floor(t.v).cast("bigint") - 1
        else:
            fn = "floor" if operation == "sql_floor" else "ceil"
            value = F.expr(f"cast({fn}(v) as bigint) - 1")
        expected = [0, 2049 if operation == "sql_ceil" else 2048, 999, 0, 0, 2**63 - 1]
        predicate = value < 0
    else:
        gate = gate & t.id.isin(2, 3, 4, 5)
        value = F.ceil(t.v) + 1024
        expected = [0, 3074, 999, -(2**63) + 1024, -1025, 0]
        predicate = value < expected[3]
    if operation in ("cast", "sql_floor", "sql_ceil") and isinstance(t, MergeSupportMixin):
        session._execute("""
            CREATE TABLE fees(k INT, amount DECIMAL(38,0));
            INSERT INTO fees VALUES (3, 999), (6, 0)
        """)
        dst = session.table("fees")
        sent.clear()
        dst.merge(
            t,
            dst.k == t.id,
            [
                WhenMatched(gate.copy()).update({"amount": value.copy()}),
                WhenNotMatched(gate.copy()).insert({"k": t.id, "amount": value.copy()}),
            ],
        ).execute()
        assert stored(session, "fees", "k AS id,amount") == [
            (2, expected[1]),
            (3, 999),
            (6, 2**63 - 1),
        ]
        assert sum(sql.startswith("MERGE") for sql in sent) == 1
    sent.clear()
    t.delete(gate.copy() & (predicate.copy() | (t.id == 2))).execute()
    assert stored(session, "arith", "id") == [(1,), (3,), (4,), (5,), (6,)]
    session._execute(f"INSERT INTO arith VALUES (2,ARRAY[30],{one},2049.5,0)")
    t.update({"n": value}, where=gate).execute()
    assert stored(session, "arith", "id,n") == list(enumerate(expected, 1))
    assert sum(sql.startswith(("UPDATE", "DELETE")) for sql in sent) == 2


def check_wrapped_long(session, sent, F, fn, wrapper):
    """Spark LONG subtraction wraps even if another function carries the rounded result."""
    duck = session._is_duckdb
    key, one = ("m MAP(INT,INT)", "MAP {1:1}") if duck else ("j JSONB", "'[1]'")
    session._execute(f"""
        CREATE TABLE limits(id INT, a INT[], {key}, v DOUBLE PRECISION, n DECIMAL(24,2),
            rawlong BIGINT, rawdec DECIMAL(22,2));
        INSERT INTO limits VALUES
            (1,ARRAY[30],{one},'-9223372036854775808',0,'-9223372036854775808','-9223372036854775808'),
            (2,ARRAY[30],{one},10,0,10,10),
            (3,ARRAY[7],{one},'-9223372036854775808',99,'-9223372036854775808','-9223372036854775808')
    """)
    t = session.table("limits")
    gate = (t.a[0] == 30) & ((t.m[1] == 1) if duck else (t.j[0].cast("int") == 1))
    rounded = getattr(F, fn)(t.v)
    if wrapper == "round":
        value = F.round(rounded) - 1
    elif wrapper == "nullif":
        value = F.nullif(rounded, F.lit(0)) - 1
    elif wrapper == "decimal_again":
        wide = getattr(F, fn)(rounded.cast("decimal(22,2)"))
        # Without the BIGINT cast, this subtraction stays DECIMAL.
        t.update({"n": wide.copy() - 1}, where=gate.copy()).execute()
        assert stored(session, "limits", "id,n") == [(1, -(2**63) - 1), (2, 9), (3, 99)]
        value = wide.cast("bigint") - 1
    else:
        value = F.expr(wrapper.format(f=f"{fn}(v)", fn=fn) + " - 1")
    # PySpark 4.3, ANSI off. ANSI on reports ARITHMETIC_OVERFLOW for both
    # the filter and the assignment. The conversion itself is in range.
    expected = [(1, 2**63 - 1), (2, 9), (3, 99)]
    selected = gate.copy() & ((value.copy() < 0) | (t.id == 2))
    sent.clear()
    if isinstance(t, MergeSupportMixin):
        session._execute("""
            CREATE TABLE balances(k INT, n DECIMAL(24,2));
            INSERT INTO balances VALUES (1,0), (3,99)
        """)
        dst = session.table("balances")
        dst.merge(
            t,
            dst.k == t.id,
            [
                WhenMatched(gate.copy()).update({"n": value.copy()}),
                WhenNotMatched(gate.copy()).insert({"k": t.id, "n": value.copy()}),
            ],
        ).execute()
        assert stored(session, "balances", "k AS id,n") == expected
        session._execute("DELETE FROM balances WHERE k = 2")
        dst.merge(
            t,
            dst.k == t.id,
            [
                WhenMatched(selected.copy()).update({"n": F.lit(1)}),
                WhenNotMatched(selected.copy()).insert({"k": t.id, "n": F.lit(1)}),
            ],
        ).execute()
        assert stored(session, "balances", "k AS id,n") == [(1, 2**63 - 1), (2, 1), (3, 99)]
        assert sum(sql.startswith("MERGE") for sql in sent) == 2
    sent.clear()
    t.update({"n": value}, where=gate).execute()
    assert stored(session, "limits", "id,n") == expected
    t.delete(selected).execute()
    assert stored(session, "limits", "id,n") == expected[::2]
    assert sum(sql.startswith(("UPDATE", "DELETE")) for sql in sent) == 2


def check_long_calculation(session, sent, F):
    duck = session._is_duckdb
    key, one = ("m MAP(INT,INT)", "MAP {1:1}") if duck else ("j JSONB", "'[1]'")
    session._execute(f"""
        CREATE TABLE endpoints(id INT, a INT[], {key}, v DOUBLE PRECISION,
            n BIGINT, b BOOLEAN, d DOUBLE PRECISION);
        INSERT INTO endpoints VALUES
            (1,ARRAY[30],{one},'Infinity',0,NULL,0),
            (2,ARRAY[30],{one},'-Infinity',0,NULL,0),
            (3,ARRAY[7],{one},'Infinity',0,NULL,0),
            (4,ARRAY[30],{one},7,0,NULL,0),
            (5,ARRAY[30],{one},NULL,0,NULL,0)
    """)
    t = session.table("endpoints")
    gate = (t.a[0] == 30) & ((t.m[1] == 1) if duck else (t.j[0].cast("int") == 1))
    sent.clear()
    t.update(
        {
            "n": (F.floor(t.v) - t.id) * 3 + 1,
            "b": F.ceil(t.v) + 1 > 1e20,
            "d": F.floor(t.v) + 1,
        },
        where=gate,
    ).execute()
    # Spark 4.3 ANSI off wraps after each LONG operation.
    assert stored(session, "endpoints", "id,n,b,d") == [
        (1, 2**63 - 5, False, -float(2**63)),
        (2, 2**63 - 5, False, -float(2**63)),
        (3, 0, None, 0),
        (4, 10, False, 8.0),
        (5, None, None, None),
    ]
    assert sum(s.startswith("UPDATE") for s in sent) == 1
