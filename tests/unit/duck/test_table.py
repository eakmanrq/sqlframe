"""
Which rows and values UPDATE, DELETE and MERGE write if they look something up in an array, a map or
JSON. The expected rows are written by hand and the tests read them without SQLFrame, because a
query with the same mistake would agree with a wrong statement.
"""

from importlib.metadata import version

import duckdb
import pytest

from sqlframe.base.mixins.table_mixins import MergeSupportMixin
from sqlframe.base.table import WhenMatched, WhenNotMatched
from sqlframe.duckdb import DuckDBSession
from sqlframe.duckdb import functions as F
from sqlframe.duckdb.table import DuckDBTable

# If the type of `x` is unknown, SQLGlot writes `x[1]` as it is since 30.41, which is right for a
# map. Before, it writes `x[2]`, which is right for an array.
UNKNOWN_IS_MAP = tuple(map(int, version("sqlglot").split(".")[:2])) >= (30, 41)

HAS_MERGE = tuple(map(int, duckdb.__version__.split(".")[:2])) >= (1, 4)

# `m[1]`, `a[1]` in Python and `a[2]` in DuckDB are 'one' in only one of the rows.
ROWS = " UNION ALL ".join(
    f"SELECT {id} AS id, 0 AS x, MAP {{1: '{first}', 2: '{second}'}} AS m, "
    f"['{first}', '{second}'] AS a, [MAP {{1: '{first}', 2: '{second}'}}] AS ms, "
    f"""{{'m': MAP {{1: '{first}', 2: '{second}'}}}} AS s, '["{first}", "{second}"]'::JSON AS j"""
    for id, first, second in ((1, "one", "two"), (2, "two", "one"), (3, "three", "four"))
)


class MergeTable(MergeSupportMixin, DuckDBTable):
    """SQLFrame doesn't have merge() for DuckDB, but the statement is the same as elsewhere."""

    _merge_supported_clauses = [WhenMatched, WhenNotMatched]
    _merge_support_star = True


@pytest.fixture
def session(monkeypatch):
    monkeypatch.setattr(DuckDBSession, "_table", MergeTable)
    session = DuckDBSession(conn=duckdb.connect())
    run = session._conn.execute
    # SQLFrame doesn't find the columns of a DuckDB table with a capital in its name.
    for table in ("Orders", "orders2", "unread", "unread2"):
        run(f"CREATE TABLE {table} AS {ROWS}")
    # The same names as in `unread`, but other types
    run("CREATE TABLE numbers AS SELECT id, x, 7 AS m, 7 AS a, 7 AS s FROM unread")
    run("CREATE TABLE swapped AS SELECT id, x, a AS m, m AS a, {'m': a} AS s FROM unread")
    run("CREATE TABLE keys AS SELECT id AS key, m AS names, m AS a, {'m': m} AS st FROM unread")
    run("CREATE MACRO same(value) AS value")
    session.table("keys")
    return session


def native(session, condition, table="unread"):
    rows = session._conn.execute(f"SELECT id FROM {table} WHERE {condition}").fetchall()
    return [row[0] for row in rows]


def stored(session, table):
    return session._conn.execute(f"SELECT id, x FROM {table} ORDER BY id").fetchall()


def test_rows(session):
    assert native(session, "m[1] = 'one'") == native(session, "a[1] = 'one'") == [1]
    assert native(session, "m[2] = 'one'") == native(session, "a[2] = 'one'") == [2]
    # Positions in JSON start at 0.
    assert native(session, "j[0] = '\"one\"'") == [1]
    assert native(session, "j[1] = '\"one\"'") == [2]


# (table, condition, the row that has to change)
KNOWN = {
    "map": ("orders2", lambda t: t["m"][1] == "one", 1),
    "array": ("orders2", lambda t: t["a"][1] == "one", 2),
    "json": ("orders2", lambda t: t["j"][1] == '"one"', 2),
    "lambda": ("orders2", lambda t: F.size(F.filter(t["ms"], lambda p: p[1] == "one")) == 1, 1),
    # The recommended way out if the type is unknown
    "cast to map": ("Orders", lambda t: t["m"].cast("map<int,string>")[1] == "one", 1),
    "cast to array": ("Orders", lambda t: t["a"].cast("array<string>")[1] == "one", 2),
    "cast to json": ("Orders", lambda t: F.expr("CAST(j AS JSON)[1] = '\"one\"'"), 2),
    "cast function": (
        "orders2",
        lambda t: F.expr("CAST(same(m) AS map<int,string>)[1] = 'one'"),
        1,
    ),
}
# (table, condition, the row that has to change since SQLGlot 30.41, and the one before)
UNKNOWN = {
    "map": ("Orders", lambda t: t["m"][1] == "one", 1, 2),
    "array": ("Orders", lambda t: t["a"][1] == "one", 1, 2),
    "json": ("Orders", lambda t: t["j"][1] == '"one"', 2, None),
    "lambda": ("Orders", lambda t: F.size(F.filter(t["ms"], lambda p: p[1] == "one")) == 1, 1, 2),
    "function": ("orders2", lambda t: F.expr("same(m)[1] = 'one'"), 1, 2),
    # DuckDB makes JSON of a list and JSON.
    "list or json": ("orders2", lambda t: F.coalesce("a", "j")[1] == '"one"', 2, None),
    "case": (
        "orders2",
        lambda t: F.when(t["x"] < 9, t["a"]).otherwise(t["j"])[1] == '"one"',
        2,
        None,
    ),
    # Here DuckDB makes JSON of a list, and a list of JSON.
    "json path": (
        "orders2",
        lambda t: F.get_json_object(F.array("a"), "$[0]")[1] == '"one"',
        2,
        None,
    ),
    "json path from column": (
        "orders2",
        lambda t: F.expr("json_extract(array(a), id - id)[1] = '\"one\"'"),
        2,
        None,
    ),
    "json path with wildcard": (
        "orders2",
        lambda t: F.get_json_object("j", "$[*]")[1] == '"one"',
        1,
        2,
    ),
    "several json paths": (
        "orders2",
        lambda t: t["j"][F.array(F.lit("$[0]"), F.lit("$[1]"))][1] == '"one"',
        1,
        2,
    ),
    # DuckDB returns a list of the two largest values.
    "two maximums": (
        "orders2",
        lambda t: F.expr(
            '(SELECT max(o.j, 2) FROM orders2 AS o WHERE o.id = orders2.id)[0] = \'["one", "two"]\''
        ),
        None,
        1,
    ),
    # PySpark doesn't have positions in a text, so there is no right answer.
    "text": ("orders2", lambda t: t["a"][0][1] == "n", None, 1),
    # SQLGlot always takes the result of split for an array.
    "split": ("Orders", lambda t: F.split(t["m"][1], "n")[1] == "e", 1, 2),
    "known in unknown": ("orders2", lambda t: F.expr("same(m[1])[1] = 'o'"), 1, None),
}
# (condition, the row that has to change since SQLGlot 30.41, and the one before)
SUBQUERIES = {
    # `m` belongs to `unread` in all of these, whatever the statement's own `m` is.
    "in": ("id IN (SELECT id FROM unread WHERE m[1] = 'one')", 1, 2),
    "not in": ("NOT id NOT IN (SELECT id FROM unread WHERE m[1] = 'one')", 1, 2),
    "exists": ("EXISTS (SELECT 1 FROM unread WHERE unread.id = {}.id AND m[1] = 'one')", 1, 2),
    "scalar": ("id = (SELECT min(id) FROM unread WHERE m[1] = 'one')", 1, 2),
    "scalar map": ("(SELECT m FROM unread WHERE unread.id = {}.id)[1] = 'one'", 1, 2),
    "alias": ("id IN (SELECT u.id FROM unread AS u WHERE u.m[1] = 'one')", 1, 2),
    "qualified": ("id IN (SELECT id FROM unread WHERE unread.m[1] = 'one')", 1, 2),
    "struct": ("id IN (SELECT id FROM unread WHERE s.m[1] = 'one')", 1, 2),
    "derived table": ("id IN (SELECT id FROM (SELECT * FROM unread) WHERE m[1] = 'one')", 1, 2),
    "cte": (
        "id IN (WITH c AS (SELECT * FROM unread) SELECT id FROM c WHERE m[1] = 'one')",
        1,
        2,
    ),
    "union": (
        "id IN (SELECT id FROM unread WHERE m[1] = 'one' UNION SELECT 9 FROM unread)",
        1,
        2,
    ),
    "unnest": ("id IN (SELECT id FROM unread, UNNEST(ms) AS u(p) WHERE p[1] = 'one')", 1, 2),
    "lateral": (
        "id IN (SELECT i FROM keys, LATERAL (SELECT id AS i, m[1] AS p FROM unread) q WHERE p = 'one')",
        1,
        2,
    ),
    "two unread tables": (
        "id IN (SELECT u.id FROM unread u JOIN (SELECT id AS other FROM unread2) o "
        "ON u.id = other WHERE m[1] = 'one')",
        1,
        2,
    ),
    "nested": (
        "id IN (SELECT id FROM unread WHERE id IN (SELECT id FROM unread2 WHERE m[1] = 'one'))",
        1,
        2,
    ),
    # Only `keys` has `names`, and SQLFrame has read it. It also has a map called `a`.
    "known table": ("id IN (SELECT key FROM keys WHERE names[1] = 'one' AND a[1] = 'one')", 1, 1),
    "known and unread table": (
        "id IN (SELECT key FROM unread JOIN keys ON key = unread.id WHERE Names[1] = 'one')",
        1,
        1,
    ),
    "struct of known table": (
        "id IN (SELECT key FROM unread JOIN keys ON key = unread.id WHERE st.m[1] = 'one')",
        1,
        1,
    ),
    "qualified struct": ("id IN (SELECT key FROM keys WHERE keys.st.m[1] = 'one')", 1, 1),
}


def check(session, table, condition, row):
    """Update, merge and delete the rows with this condition. Only `row` may change."""
    df = session.table(table)

    df.update({"x": F.lit(5)}, where=condition(df)).execute()
    assert stored(session, table) == [(id, 5 if id == row else 0) for id in (1, 2, 3)]

    if HAS_MERGE:
        source = session.createDataFrame([(1,), (2,), (3,)], ["other_id"])
        matches = df["id"] == source["other_id"]
        clause = WhenMatched().update({"x": F.lit(6)})
        df.merge(source, matches & condition(df), [clause]).execute()
        assert stored(session, table) == [(id, 6 if id == row else 0) for id in (1, 2, 3)]

        clause = WhenMatched(matches & condition(df)).update({"x": F.lit(7)})
        df.merge(source, matches, [clause]).execute()
        assert stored(session, table) == [(id, 7 if id == row else 0) for id in (1, 2, 3)]

    df.delete(condition(df)).execute()
    assert stored(session, table) == [(id, 0) for id in (1, 2, 3) if id != row]


@pytest.mark.parametrize("table, condition, row", KNOWN.values(), ids=KNOWN)
def test_known_type(session, table, condition, row):
    check(session, table, condition, row)


@pytest.mark.parametrize("table, condition, row, row_before", UNKNOWN.values(), ids=UNKNOWN)
def test_unknown_type_stays_as_sqlglot_writes_it(session, table, condition, row, row_before):
    check(session, table, condition, row if UNKNOWN_IS_MAP else row_before)


@pytest.mark.parametrize("table", ["orders2", "numbers", "swapped", "Orders"])
@pytest.mark.parametrize("condition, row, row_before", SUBQUERIES.values(), ids=SUBQUERIES)
def test_subquery(session, table, condition, row, row_before):
    condition = condition.format(table)
    check(session, table, lambda t: F.expr(condition), row if UNKNOWN_IS_MAP else row_before)


@pytest.mark.parametrize(
    "condition",
    [
        # `keys` has neither `m` nor `id`, so these belong to the statement's table.
        "EXISTS (SELECT 1 FROM keys WHERE key = id AND m[1] = 'one')",
        "EXISTS (SELECT 1 FROM keys WHERE key = orders2.id AND orders2.m[1] = 'one')",
        "EXISTS (SELECT 1 FROM keys WHERE key = id AND s.m[1] = 'one')",
        "EXISTS (SELECT 1 FROM unread WHERE unread.id = orders2.id AND orders2.m[1] = 'one')",
        "EXISTS (SELECT 1 FROM unread WHERE unread.id = orders2.id AND orders2.s.m[1] = 'one')",
        "id IN (SELECT key FROM keys) AND m[1] = 'one'",
        # The statement's own columns keep their types next to a table that SQLFrame doesn't know.
        "id IN (SELECT id FROM unread) AND m[1] = 'one'",
        "rowid < 2 AND m[1] = 'one'",
    ],
)
def test_reference_to_column_of_statement(session, condition):
    check(session, "orders2", lambda t: F.expr(condition), 1)


@pytest.mark.parametrize(
    "condition, row, row_before",
    [
        ("id IN (SELECT id FROM twice WHERE m[1] = 'one')", 1, 2),
        # The statement's own `m` is still known to be a map.
        ("id IN (SELECT id FROM twice) AND m[1] = 'one'", 1, 1),
    ],
)
def test_subquery_over_table_name_in_two_schemas(session, condition, row, row_before):
    session._conn.execute(f"CREATE SCHEMA other; CREATE TABLE other.twice AS {ROWS}")
    session._conn.execute(f"CREATE TABLE main.twice AS {ROWS}")
    session.catalog._schema = type(session.catalog._schema)()
    df = session.table("main.orders2")
    session.table("main.twice")
    session.table("other.twice")

    df.delete(F.expr(condition)).execute()

    deleted = row if UNKNOWN_IS_MAP else row_before
    assert stored(session, "orders2") == [(id, 0) for id in (1, 2, 3) if id != deleted]


LOOKUPS = [
    ("orders2", lambda t: t["m"][1], "one", "one"),
    ("orders2", lambda t: t["a"][1], "two", "two"),
    ("Orders", lambda t: t["m"].cast("map<int,string>")[1], "one", "one"),
    ("Orders", lambda t: t["a"].cast("array<string>")[1], "two", "two"),
    ("Orders", lambda t: t["m"][1], "one", "two"),
    ("Orders", lambda t: t["a"][1], "one", "two"),
]


@pytest.mark.parametrize("table, value, text, text_before", LOOKUPS)
def test_update_stores_lookup(session, table, value, text, text_before):
    session._conn.execute(f"ALTER TABLE {table} ALTER x TYPE VARCHAR")
    df = session.table(table)

    df.update({"x": value(df)}, where=df["id"] == 1).execute()

    expected = text if UNKNOWN_IS_MAP else text_before
    assert stored(session, table) == [(1, expected), (2, "0"), (3, "0")]


@pytest.mark.parametrize(
    "table, value, text, text_before",
    [
        *LOOKUPS,
        # merge() always accepted a lambda in SQL, unlike a Python lambda.
        ("orders2", lambda t: F.expr("transform(array(same(m)), (p, i) -> p[1])[0]"), "one", "two"),
    ],
)
def test_merge_stores_lookup(session, table, value, text, text_before):
    if not HAS_MERGE:
        pytest.skip("MERGE needs DuckDB 1.4")
    session._conn.execute("CREATE TABLE target AS SELECT unnest([1, 2]) AS id, '0' AS x")
    target, source = session.table("target"), session.table("orders2")
    if table == "Orders":
        # merge() can't read a table if SQLFrame doesn't know its columns.
        source = source.select("id", *(F.call_function("same", c).alias(c) for c in ("m", "a")))

    clauses = [
        WhenMatched(source["id"] == 1).update({"x": value(source)}),
        WhenNotMatched().insert({"id": source["id"], "x": value(source)}),
    ]
    target.merge(source, target["id"] == source["id"], clauses).execute()

    expected = text if UNKNOWN_IS_MAP else text_before
    inserted = {"one": "three", "two": "four"}[expected]
    assert stored(session, "target") == [(1, expected), (2, "0"), (3, inserted)]


ONES = lambda p: p[1] == "one"


@pytest.mark.parametrize(
    "table, value, expected",
    [
        ("orders2", lambda t: F.size(F.filter(t["ms"], ONES)) + 5, 6),
        # Positions in the lambda and next to it
        ("orders2", lambda t: F.length(F.transform(t["ms"], lambda p: p[1])[0]) + 5, 8),
        ("orders2", lambda t: F.size(F.filter(t["ms"], ONES)) + F.length(t["a"][1]), 4),
        # Positions from a parameter or a column start at 0 too.
        (
            "orders2",
            lambda t: F.size(F.filter(F.array(t["x"], t["id"]), lambda p: t["a"][p] == "two")) + 5,
            6,
        ),
        ("orders2", lambda t: F.size(F.filter(t["a"], lambda p: t["a"][t["x"]] == p)) + 5, 6),
        # element_at() starts at 1 for both.
        (
            "Orders",
            lambda t: F.size(F.filter(t["a"], lambda p: F.element_at(t["m"], 1) == p)) + 0,
            1,
        ),
        # The types of the column that SQLFrame doesn't know
        ("Orders", lambda t: F.size(F.filter(t["ms"].cast("array<map<int,string>>"), ONES)) + 5, 6),
        (
            "Orders",
            lambda t: (
                F.size(F.filter(t["ms"], lambda p: p.cast("map<int,string>")[1] == "one")) + 5
            ),
            6,
        ),
        (
            "Orders",
            lambda t: F.size(F.filter(t["a"], lambda p: p == t["a"].cast("array<string>")[1])) + 5,
            6,
        ),
        # A name looks the same for a map and a struct.
        (
            "Orders",
            lambda t: (
                F.size(
                    F.filter(F.array(t["s"]), lambda p: p["m"].cast("map<int,string>")[1] == "one")
                )
                + 5
            ),
            6,
        ),
    ],
)
def test_update_stores_value_with_lambda(session, table, value, expected):
    df = session.table(table)
    df.update({"x": value(df)}, where=df["id"] == 1).execute()
    assert stored(session, table) == [(1, expected), (2, 0), (3, 0)]


UNSAFE = {
    "map or array": ("Orders", lambda t: F.size(F.filter(t["ms"], ONES)) + 0),
    "map or array outside": (
        "Orders",
        lambda t: F.size(F.filter(t["a"], lambda p: p == t["m"][1])) + 0,
    ),
    "unknown position": (
        "Orders",
        lambda t: F.size(F.filter(t["a"], lambda p: p == t["m"][t["id"]])) + 0,
    ),
    "function": (
        "orders2",
        lambda t: F.size(F.filter(t["a"], lambda p: p == F.call_function("same", t["m"])[1])) + 0,
    ),
    # PySpark raises an error for a position in a text.
    "text": ("orders2", lambda t: F.size(F.filter(t["a"], lambda p: p[0] == "o")) + 0),
    # DuckDB counts these positions from 1.
    "transform position": ("orders2", lambda t: F.transform(t["a"], lambda p, i: i)[0]),
    "filter position": ("orders2", lambda t: F.size(F.filter(t["a"], lambda p, i: i < 1)) + 0),
    # SQLFrame doesn't pass these on to DuckDB.
    "aggregate from 5": (
        "orders2",
        lambda t: F.aggregate(F.array(t["id"]), F.lit(5), lambda p, q: p + q) + 0,
    ),
    "reduce from 5": (
        "orders2",
        lambda t: F.reduce(F.array(t["id"]), F.lit(5), lambda p, q: p + q) + 0,
    ),
    "array_sort order": (
        "orders2",
        lambda t: F.array_sort(F.array(t["id"], t["x"]), lambda p, q: q - p)[0],
    ),
}


@pytest.mark.parametrize("table, value", UNSAFE.values(), ids=UNSAFE)
def test_value_that_could_be_wrong_is_refused(session, table, value):
    target, source = session.table("numbers"), session.table(table)
    statements = [
        lambda: source.update({"x": value(source)}),
        lambda: target.merge(
            source,
            target["id"] == source["id"],
            [WhenMatched().update({"x": value(source)})],
        ),
        lambda: target.merge(
            source,
            target["id"] == source["id"],
            [WhenNotMatched().insert({"id": source["id"], "x": value(source)})],
        ),
    ]
    for statement in statements:
        with pytest.raises(ValueError, match="Can't tell if|several parameters"):
            statement()


@pytest.mark.parametrize(
    "lookup", [lambda p: p[1], lambda p: F.element_at(p, 2)], ids=["bracket", "element_at"]
)
def test_update_with_lookup_in_unix_seconds(session, lookup):
    run = session._conn.execute
    run("SET TimeZone = 'UTC'")
    run("CREATE TABLE times AS SELECT 1 AS id, 0 AS x, [[to_timestamp(7), to_timestamp(8)]] AS ts")
    df = session.table("times")
    value = F.size(F.filter(df["ts"], lambda p: F.unix_seconds(lookup(p)) == 8)) + 5

    if UNKNOWN_IS_MAP:
        df.update({"x": value}).execute()
        assert stored(session, "times") == [(1, 6)]
    else:
        # SQLGlot parses the text of this function again and changes the position a second time.
        with pytest.raises(ValueError, match="needs SQLGlot 30.41"):
            df.update({"x": value})
