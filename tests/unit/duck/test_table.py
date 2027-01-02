"""
Which rows and values UPDATE, DELETE and MERGE write if they look something up in an array, a map or
JSON. The expected rows are written by hand.
"""

import datetime
import math
import re
from decimal import Decimal
from importlib.metadata import version

import duckdb
import pytest
from sqlglot import Dialect, exp, parse_one

from sqlframe.base.mixins.table_mixins import MergeSupportMixin
from sqlframe.base.table import LazyExpression, WhenMatched, WhenNotMatched
from sqlframe.duckdb import DuckDBSession
from sqlframe.duckdb import functions as F
from sqlframe.duckdb.table import DuckDBTable
from tests.statement_checks import (
    READS_TYPES,
    check,
    check_array_branches,
    check_floor_ceil,
    check_indexed_long,
    check_integer_intermediates,
    check_long_calculation,
    check_mixed_rounding,
    check_refused,
    check_repeated_assignment,
    check_rounded_arithmetic,
    check_rounded_array_consumer,
    check_rounding_precision,
    check_sibling_functions,
    check_stopped,
    check_unicode_like,
    check_wide_double,
    check_wrapped_long,
    get_statements,
    record_sql,
    stored,
)

# If the type of `x` is unknown, SQLGlot writes `x[1]` as it is since 30.41, which is right for a
# map. Before, it writes `x[2]`, which is right for an array.
SQLGLOT_VERSION = tuple(map(int, version("sqlglot").split(".")[:2]))
UNKNOWN_IS_MAP = SQLGLOT_VERSION >= (30, 41)

DUCKDB_VERSION = tuple(map(int, duckdb.__version__.split(".")[:2]))
HAS_MERGE = DUCKDB_VERSION >= (1, 4)

# `m[1]`, `a[1]` in Python and `a[2]` in DuckDB are 'one' in only one of the rows.
ROWS = " UNION ALL ".join(
    f"SELECT {id} AS id, 0 AS x, MAP {{1: '{first}', 2: '{second}'}} AS m, "
    f"['{first}', '{second}'] AS a, [MAP {{1: '{first}', 2: '{second}'}}] AS ms, "
    f"""{{'m': MAP {{1: '{first}', 2: '{second}'}}}} AS s, '["{first}", "{second}"]'::JSON AS j"""
    for id, first, second in ((1, "one", "two"), (2, "two", "one"), (3, "three", "four"))
)
# DuckDB computes some lists and numbers from these differently than Spark.
LISTS = """SELECT * FROM (VALUES
    (1, 0, [30, 10, 20], [1, 2], [[10], [20]], [5, 10, 5], MAP {1: 5, 2: 6}, 30, [3.5, 9], ['a']),
    (4, 0, NULL, NULL, [NULL, [10]], NULL, NULL, 0, [2.7, 9], ['ab']),
    (9, 0, [700, 800, 900], [701, NULL], [[700]], [700], MAP {1: 7}, 0, [3, 9]::DOUBLE[], ['b'])
) AS v(id, x, a, b, aa, d, m, i, f, s)"""


SAME = lambda column: F.call_function("same", column)  # SQLFrame doesn't know what it returns.


class MergeTable(MergeSupportMixin, DuckDBTable):
    """SQLFrame doesn't have merge() for DuckDB, but the statement is the same as elsewhere."""

    _merge_supported_clauses = [WhenMatched, WhenNotMatched]
    _merge_support_star = True


@pytest.fixture
def session(monkeypatch):
    if HAS_MERGE:
        monkeypatch.setattr(DuckDBSession, "_table", MergeTable)
    session = DuckDBSession(conn=duckdb.connect())
    run = session._conn.execute
    for table in ("Orders", "orders2", "unread", "unread2"):
        run(f"CREATE TABLE {table} AS {ROWS}")
    run(f"CREATE TABLE lists AS {LISTS}")
    # The same names as in `unread`, but other types
    run("CREATE TABLE numbers AS SELECT id, x, 7 AS m, 7 AS a, 7 AS s FROM unread")
    run("CREATE TABLE swapped AS SELECT id, x, a AS m, m AS a, {'m': a} AS s FROM unread")
    run("CREATE TABLE keys AS SELECT id AS key, m AS Names, m AS a, {'M': m} AS st FROM unread")
    # SQLFrame doesn't know what these return.
    run("CREATE MACRO same(value) AS value")
    run("CREATE MACRO unread_rows() AS TABLE SELECT * FROM unread")
    return session


@pytest.fixture
def sent(session, monkeypatch):
    return record_sql(session, monkeypatch)


def skip_without_merge():
    if not HAS_MERGE:
        pytest.skip("MERGE needs DuckDB 1.4")


def native(session, condition, table="unread"):
    rows = session._conn.execute(f"SELECT id FROM {table} WHERE {condition}").fetchall()
    return [row[0] for row in rows]


def test_rows(session):
    assert native(session, "m[1] = 'one'") == native(session, "a[1] = 'one'") == [1]
    assert native(session, "m[2] = 'one'") == native(session, "a[2] = 'one'") == [2]
    # Positions in JSON start at 0.
    assert native(session, "j[0] = '\"one\"'") == [1]
    assert native(session, "j[1] = '\"one\"'") == [2]


# (table, condition, the ids of the rows that have to change)
KNOWN = {
    "map": ("orders2", lambda t: t["m"][1] == "one", [1]),
    "array": ("orders2", lambda t: t["a"][1] == "one", [2]),
    "json": ("orders2", lambda t: t["j"][1] == '"one"', [2]),
    "lambda": ("orders2", lambda t: F.size(F.filter(t["ms"], lambda p: p[1] == "one")) == 1, [1]),
    # session.table() doesn't find the columns of a DuckDB table with a capital in its name.
    "map in Orders": ("Orders", lambda t: t["m"][1] == "one", [1]),
    "array in Orders": ("Orders", lambda t: t["a"][1] == "one", [2]),
    "json in Orders": ("Orders", lambda t: t["j"][1] == '"one"', [2]),
    "struct in Orders": ("Orders", lambda t: t["s"]["m"][1] == "one", [1]),
    "map and array": ("orders2", lambda t: (t["m"][1] == "one") & (t["a"][0] == "one"), [1]),
    # Without an element there, DuckDB would count from the end.
    "negative position": ("orders2", lambda t: t["a"][-2] == "one", []),
    "position from end": ("orders2", lambda t: t["a"][F.size("a") - 1] == "one", [2]),
    "position before start": ("lists", lambda t: t["aa"][F.size("aa") - 3][0] == 700, []),
    "sort_array": ("orders2", lambda t: F.sort_array(t["a"])[1] == "three", [3]),
    "array and sort_array": (
        "orders2",
        lambda t: (t["a"][0] == "one") & (F.sort_array(t["a"])[1] == "two"),
        [1],
    ),
    "array and other element of sort_array": (
        "orders2",
        lambda t: (t["a"][0] == "two") & (F.sort_array(t["a"])[1] == "one"),
        [],
    ),
    "array_remove": ("orders2", lambda t: F.array_remove(t["a"], "three")[0] == "four", [3]),
    "split": ("orders2", lambda t: F.split(t["m"][1], "n")[1] == "e", [1]),
    "sequence": ("orders2", lambda t: F.sequence(F.lit(1), F.lit(3))[1] == t["id"], [2]),
    "map_keys": ("lists", lambda t: F.map_keys(t["m"])[1] == 2, [1]),
    "cast json": (
        "orders2",
        lambda t: F.expr("CAST(j AS string[])[0] = 'one'"),
        [1],
    ),
}


@pytest.mark.parametrize("table, condition, ids", KNOWN.values(), ids=KNOWN)
def test_known_type(session, table, condition, ids):
    check(session, table, condition, ids)


# Python's `aa[1]` is [30] and `ms[1]` is 'one' in row 1. If the two lookups swap their types, they are
# in row 2.
NESTED = """SELECT * FROM (VALUES
    (1, 0, [[10], [30]], [1], MAP {1: 'one', 2: 'two'}),
    (2, 0, [[30], [10]], [1], MAP {1: 'two', 2: 'one'})
) AS v(id, x, aa, b, ms)"""
# (a lookup that contains another one, one of another type)
MIXED = {
    "not": (
        lambda t: F.concat(t["aa"][1], t["b"])[0] == 30,
        lambda t: ~(t["ms"][1] != "one"),
    ),
    "functions": (
        lambda t: F.concat(t["aa"][1], t["b"])[0] == 30,
        lambda t: F.upper(F.lower(t["ms"][1])) == "ONE",
    ),
    "end of concat": (
        lambda t: F.concat(t["b"], t["aa"][1])[1] == 30,
        lambda t: F.upper(F.lower(t["ms"][1])) == "ONE",
    ),
    "concat in concat": (
        lambda t: F.concat(F.concat(t["aa"][1], t["b"]), t["b"])[0] == 30,
        lambda t: F.upper(F.lower(F.coalesce(t["ms"][1], F.lit("")))) == "ONE",
    ),
    "three lookups": (
        lambda t: F.concat(F.array(t["aa"][1][0]), t["b"])[0] == 30,
        lambda t: F.upper(F.lower(F.coalesce(t["ms"][1], F.lit("")))) == "ONE",
    ),
    "map in concat": (
        lambda t: F.concat(F.array(t["ms"][1]), F.array(F.lit("x")))[0] == "one",
        lambda t: F.abs(F.abs(F.abs(t["aa"][1][0]))) == 30,
    ),
}


@pytest.mark.parametrize("is_swapped", [False, True], ids=["in order", "swapped"])
@pytest.mark.parametrize("kind", ["update", "delete"])
@pytest.mark.parametrize("first, second", MIXED.values(), ids=MIXED)
def test_lookups_of_several_types(session, first, second, kind, is_swapped):
    session._conn.execute(f"CREATE TABLE nested AS {NESTED}")
    df, (row, other_row) = session.table("nested"), stored(session, "nested", "*")
    condition = second(df) & first(df) if is_swapped else first(df) & second(df)

    if kind == "update":
        df.update({"x": F.lit(5)}, where=condition).execute()
        assert stored(session, "nested", "*") == [(1, 5, *row[2:]), other_row]
    else:
        df.delete(condition).execute()
        assert stored(session, "nested", "*") == [other_row]


@pytest.mark.parametrize("first, second", MIXED.values(), ids=MIXED)
def test_merge_with_lookups_of_several_types(session, first, second):
    skip_without_merge()
    session._conn.execute(f"CREATE TABLE nested AS {NESTED}")
    check(session, "nested", lambda t: first(t) & second(t), [1])


@pytest.mark.parametrize("is_swapped", [False, True], ids=["in order", "swapped"])
def test_update_stores_lookups_of_several_types(session, is_swapped):
    session._conn.execute(f"CREATE TABLE nested AS {NESTED}")
    df = session.table("nested")
    # `F.lower(df["ms"][1])` is refused as a confirmed non-ASCII case-folding difference; use
    # `F.ascii(df["ms"][1])` to keep testing mixed nested array/map lookup pairing in stored values.
    number, letter = F.concat(df["aa"][1], df["b"])[0], F.ascii(df["ms"][1])

    value = letter + number if is_swapped else number + letter
    df.update({"x": value}, where=df["id"] == 1).execute()

    assert stored(session, "nested") == [(1, 30 + ord("o")), (2, 0)]


SUBQUERIES = {
    # `m` belongs to `unread` in all of these, whatever the statement's own `m` is.
    "in": "id IN (SELECT id FROM unread WHERE m[1] = 'one')",
    "not in": "NOT id NOT IN (SELECT id FROM unread WHERE m[1] = 'one')",
    "exists": "EXISTS (SELECT 1 FROM unread WHERE unread.id = {}.id AND m[1] = 'one')",
    "scalar": "id = (SELECT min(id) FROM unread WHERE m[1] = 'one')",
    "scalar map": "(SELECT m FROM unread WHERE unread.id = {}.id)[1] = 'one'",
    "alias": "id IN (SELECT u.id FROM unread AS u WHERE u.m[1] = 'one')",
    "column aliases": "id IN (SELECT i FROM unread AS u(i, y, a, m) WHERE m[0] = 'one' AND a[1] = 'one')",
    "qualified": "id IN (SELECT id FROM unread WHERE unread.m[1] = 'one')",
    "struct": "id IN (SELECT id FROM unread WHERE s.m[1] = 'one')",
    "derived table": "id IN (SELECT id FROM (SELECT * FROM unread) WHERE m[1] = 'one')",
    "cte": "id IN (WITH c AS (SELECT * FROM unread) SELECT id FROM c WHERE m[1] = 'one')",
    "union": "id IN (SELECT id FROM unread WHERE m[1] = 'one' UNION SELECT 9 FROM unread)",
    "unnest": "id IN (SELECT id FROM unread, UNNEST(ms) AS u(p) WHERE p[1] = 'one')",
    "lateral": (
        "id IN (SELECT i FROM keys, LATERAL (SELECT id AS i, m[1] AS p FROM unread) q WHERE p = 'one')"
    ),
    "two tables": (
        "id IN (SELECT u.id FROM unread u JOIN (SELECT id AS other FROM unread2) o "
        "ON u.id = other WHERE m[1] = 'one')"
    ),
    "nested": (
        "id IN (SELECT id FROM unread WHERE id IN (SELECT id FROM unread2 WHERE m[1] = 'one'))"
    ),
    "column names": "id IN (SELECT key FROM keys WHERE names[1] = 'one' AND a[1] = 'one')",
    "struct of one of two tables": (
        "id IN (SELECT key FROM unread JOIN keys ON key = unread.id WHERE st.m[1] = 'one')"
    ),
    "qualified struct": "id IN (SELECT key FROM keys WHERE keys.st.m[1] = 'one')",
    "array and map": "id IN (SELECT id FROM unread WHERE m[1] = 'one' AND a[0] = 'one')",
}


@pytest.mark.parametrize("table", ["orders2", "numbers", "swapped", "Orders"])
@pytest.mark.parametrize("condition", SUBQUERIES.values(), ids=SUBQUERIES)
def test_subquery(session, table, condition):
    check(session, table, lambda t: F.expr(condition.format(table)), [1])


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
        "id IN (SELECT id FROM unread_rows()) AND m[1] = 'one'",
        "rowid < 2 AND m[1] = 'one'",
    ],
)
def test_reference_to_column_of_statement(session, condition):
    check(session, "orders2", lambda t: F.expr(condition), [1])


# SQLFrame leaves these as `main` had them, because it doesn't know the type. This can miss a row.
# (condition, the ids that change since SQLGlot 30.41, and the ones before)
UNKNOWN = {
    "function": (lambda t: F.expr("same(m)[1] = 'one'"), [1], [2]),
    "function in lambda": (
        lambda t: F.expr("size(filter(array(same(m)), p -> p[1] = 'one')) = 1"),
        [1],
        [2],
    ),
    "table function": (
        lambda t: F.expr("id IN (SELECT id FROM unread_rows() WHERE m[1] = 'one')"),
        [1],
        [2],
    ),
    # DuckDB makes JSON of a list and JSON.
    "list or json": (lambda t: F.coalesce("a", "j")[1] == '"one"', [2], []),
    "case": (lambda t: F.when(t["x"] < 9, t["a"]).otherwise(t["j"])[1] == '"one"', [2], []),
    # Here DuckDB makes JSON of a list, and a list of JSON.
    "json path": (lambda t: F.get_json_object(F.array("a"), "$[0]")[1] == '"one"', [2], []),
    "json path from column": (
        lambda t: F.expr("json_extract(array(a), id - id)[1] = '\"one\"'"),
        [2],
        [],
    ),
    "json path with wildcard": (lambda t: F.get_json_object("j", "$[*]")[1] == '"one"', [1], [2]),
    "several json paths": (
        lambda t: t["j"][F.array(F.lit("$[0]"), F.lit("$[1]"))][1] == '"one"',
        [1],
        [2],
    ),
    # DuckDB returns a list of the two largest values.
    "two maximums": (
        lambda t: F.expr(
            '(SELECT max(o.j, 2) FROM orders2 AS o WHERE o.id = orders2.id)[0] = \'["one", "two"]\''
        ),
        [],
        [1],
    ),
    # PySpark doesn't have positions in a text, so there is no right answer.
    "text": (lambda t: t["a"][0][1] == "n", [], [1]),
    # A known and an unknown lookup. Spark finds no row with the first four conditions, and row 1
    # with the others. If only one of the lookups changed, the statement could write a wrong row.
    "array and other array": (
        lambda t: (t["a"][0] == "one") & F.expr("same(a)[1] = 'one'"),
        [],
        [],
    ),
    "map and other map": (lambda t: (t["m"][1] == "one") & F.expr("same(m)[1] = 'two'"), [], []),
    "array and table function": (
        lambda t: (
            (t["a"][0] == "one") & F.expr("id IN (SELECT id FROM unread_rows() WHERE a[1] = 'one')")
        ),
        [],
        [],
    ),
    "map and table function": (
        lambda t: (
            (t["m"][1] == "one") & F.expr("id IN (SELECT id FROM unread_rows() WHERE m[1] = 'two')")
        ),
        [],
        [],
    ),
    "array and same array": (
        lambda t: (t["a"][0] == "one") & F.expr("same(a)[1] = 'two'"),
        [],
        [1],
    ),
    "map and same map": (lambda t: (t["m"][1] == "one") & F.expr("same(m)[2] = 'two'"), [1], []),
    "map in function": (lambda t: F.expr("same(m[1])[1] = 'o'"), [1], [3]),
}


@pytest.mark.parametrize("condition, ids, ids_before", UNKNOWN.values(), ids=UNKNOWN)
def test_unknown_type_leaves_statement_as_before(session, condition, ids, ids_before):
    check(session, "orders2", condition, ids if UNKNOWN_IS_MAP else ids_before)


# `c[1]` is 20 in row 1 of both. A lookup for the other type finds it in row 2.
ARRAYS = "SELECT * FROM (VALUES (1, 0, [10, 20]), (2, 0, [20, 10]), (3, 0, [70])) AS v(id, x, c)"
MAPS = (
    "SELECT * FROM (VALUES (1, 0, MAP {1: 20, 2: 10}), (2, 0, MAP {1: 10, 2: 20}), "
    "(3, 0, MAP {1: 70})) AS v(id, x, c)"
)
OLD_AND_NEW = pytest.mark.parametrize(
    "old, new", [(ARRAYS, MAPS), (MAPS, ARRAYS)], ids=["array", "map"]
)


def recreate(session, rows):
    session._conn.execute(f"CREATE OR REPLACE TABLE orders AS {rows}")


def overwrite(session, rows):
    session._conn.execute(f"CREATE TABLE new_orders AS {rows}")
    session.table("new_orders").write.mode("overwrite").saveAsTable("orders")


def replace_column(session, rows):
    run = session._conn.execute
    run(f"CREATE TABLE new_orders AS {rows}")
    type_ = run("SELECT typeof(c) FROM new_orders").fetchone()[0]
    run(f"ALTER TABLE orders DROP c; ALTER TABLE orders ADD c {type_}")
    run("UPDATE orders SET c = new_orders.c FROM new_orders WHERE orders.id = new_orders.id")


def shadow(session, rows):
    session._conn.execute(f"CREATE TEMP TABLE orders AS {rows}")


@pytest.fixture
def changing_session(session):
    session._conn.execute("DROP TABLE Orders")
    return session


@OLD_AND_NEW
@pytest.mark.parametrize("change", [recreate, overwrite, replace_column, shadow])
def test_type_changed_after_table_was_read(changing_session, change, old, new):
    session = changing_session
    session._conn.execute(f"CREATE TABLE orders AS {old}")
    before = session.table("orders")
    before.delete(before["c"][1] == 99).execute()

    change(session, new)

    before.update({"x": before["c"][1]}, where=before["c"][1] == 20).execute()
    assert stored(session, "orders") == [(1, 20), (2, 0), (3, 0)]
    check(session, "orders", lambda t: t["c"][1] == 20, [1])


@OLD_AND_NEW
def test_type_changed_after_statement_was_built(changing_session, old, new):
    session = changing_session
    session._conn.execute(f"CREATE TABLE orders AS {old}")
    statements = list(get_statements(session, "orders", lambda t: t["c"][1] == 20))
    for statement in statements:
        recreate(session, new)
        statement.execute()
        changed = [
            id for id, x in [(1, 0), (2, 0), (3, 0)] if (id, x) not in stored(session, "orders")
        ]
        assert changed == [1]


@OLD_AND_NEW
@pytest.mark.parametrize(
    "table, other",
    [
        ("orders", "staging.orders"),
        ("staging.orders", "orders"),
        ("memory.main.orders", "attached.main.orders"),
        ("attached.main.orders", "memory.staging.orders"),
        ("ORDERS", "Staging.Orders"),
    ],
)
def test_other_table_with_the_same_name(changing_session, table, other, old, new):
    if (table, other) == ("staging.orders", "orders") and duckdb.__version__ in ("1.2.0", "1.2.1"):
        pytest.skip("In a subquery of an UPDATE, this DuckDB reads staging.orders for `orders`")
    session = changing_session
    run = session._conn.execute
    run("CREATE SCHEMA staging; ATTACH ':memory:' AS attached")
    run(f"CREATE TABLE {other.lower()} AS {old}")
    run(f"CREATE TABLE {table.lower()} AS {new}")
    session.table(other)

    def condition(df):
        # The other table's `c[1]` is 20 in the same row.
        return (df["c"][1] == 20) & F.expr(
            f"id IN (SELECT o.id FROM {other} AS o WHERE o.c[1] = 20)"
        )

    alias = session.table(table).alias("o")
    alias.update({"x": F.col("o.c")[1]}, where=F.col("o.c")[1] == 20).execute()
    assert stored(session, table) == [(1, 20), (2, 0), (3, 0)]
    check(session, table, condition, [1])
    assert stored(session, other) == [(1, 0), (2, 0), (3, 0)]


@OLD_AND_NEW
def test_unqualified_name_in_other_schema(changing_session, old, new):
    session = changing_session
    session._conn.execute(f"CREATE TABLE orders AS {old}")
    session._conn.execute(f"CREATE SCHEMA staging; CREATE TABLE staging.orders AS {new}")
    session.table("orders")
    session.catalog.setCurrentDatabase("staging")

    check(session, "orders", lambda t: t["c"][1] == 20, [1])

    assert stored(session, "main.orders") == [(1, 0), (2, 0), (3, 0)]


@OLD_AND_NEW
def test_merge_of_two_tables_with_the_same_name(changing_session, old, new):
    skip_without_merge()
    session = changing_session
    session._conn.execute(f"CREATE TABLE orders AS {old}")
    session._conn.execute(f"CREATE SCHEMA staging; CREATE TABLE staging.orders AS {new}")
    target, source = session.table("orders"), session.table("staging.orders")

    clause = WhenMatched(source["c"][1] == 20).update({"x": source["c"][1] + target["c"][1]})
    on = (target["id"] == source["id"]) & (target["c"][1] == 20)
    target.merge(source, on, [clause]).execute()

    assert stored(session, "orders") == [(1, 40), (2, 0), (3, 0)]


@pytest.mark.parametrize("name", ["tables", "databases", "schemas", "variables"])
@pytest.mark.parametrize("schema", ["main", "staging"])
@OLD_AND_NEW
def test_table_with_the_name_of_a_command(changing_session, name, schema, old, new):
    """`DESCRIBE tables` lists all tables, not the columns of the one with this name."""
    session = changing_session
    session._conn.execute(f"SET VARIABLE v = 1; CREATE TABLE {name} AS {old}")
    session._conn.execute(f"CREATE SCHEMA staging; CREATE TABLE staging.{name} AS {new}")
    session.catalog.setCurrentDatabase(schema)

    for table in (name, f"main.{name}", f"staging.{name}"):
        df = session.table(table)
        df.update({"x": df["c"][1]}, where=df["c"][1] == 20).execute()
        assert stored(session, table) == [(1, 20), (2, 0), (3, 0)]
        df.update({"x": F.lit(0)}).execute()
    check(session, name, lambda t: t["c"][1] == 20, [1])


def test_missing_table_does_not_get_the_type_of_another_one(changing_session):
    session = changing_session
    run = session._conn.execute
    run(f"CREATE TABLE orders AS {ARRAYS}")
    run(f"CREATE SCHEMA staging; CREATE TABLE staging.orders AS {MAPS}")
    df = session.table("orders")
    session.table("staging.orders")
    run("DROP TABLE orders")

    with pytest.raises(duckdb.CatalogException, match="does not exist"):
        df.delete(df["c"][1] == 20).execute()

    assert stored(session, "staging.orders") == [(1, 0), (2, 0), (3, 0)]


@pytest.mark.parametrize(
    "condition, tables",
    [
        # DuckDB looks these up in the same way for every type.
        (lambda t: t["x"] == 0, []),
        (lambda t: t["s"]["m"].isNotNull(), []),
        (lambda t: F.element_at(t["m"], 1) == "one", []),
        (lambda t: t["m"].cast("map<int,string>")[1] == "one", ["orders2"]),
        (lambda t: F.array(t["id"])[0] == 1, ["orders2"]),
        (lambda t: (t["m"][1] == "one") & (t["a"][0] == "one"), ["orders2"]),
        (
            lambda t: F.expr("id IN (SELECT id FROM unread WHERE m[1] = 'one')"),
            ["orders2", "unread"],
        ),
    ],
)
def test_types_are_only_read_if_needed(session, sent, condition, tables):
    df = session.table("orders2")
    sent.clear()
    delete = df.delete(condition(df))
    str(delete), repr(delete)
    assert sent == []

    delete.execute()

    assert sorted(sent[:-1]) == [f'DESCRIBE SELECT * FROM "{table}"' for table in tables]
    assert sent[-1].startswith("DELETE")


def changed_lookups(t):
    # SQLGlot writes `a[0]` differently since 30.41, and `m[1]` before.
    return (t["a"][0] == 30) & (t["m"][1] == 5)


# DuckDB can select other rows than Spark with these, now that it gets the right position for `[0]`.
# (condition, a part of the error, the ids that the statement changes before SQLGlot 30.41)
RISKY = {
    "position": (lambda t: F.transform(t["a"], lambda v, i: i)[0] == 1, "from 1", [1, 9]),
    "position, negated": (
        lambda t: ~(F.transform(t["a"], lambda v, i: i)[1] == 1),
        "from 1",
        [1, 9],
    ),
    "position in filter": (
        lambda t: F.filter(t["a"], lambda v, i: i == 1)[0] == 30,
        "from 1",
        [1],
    ),
    "position and other condition": (
        lambda t: (t["id"] == 1) & (F.filter(t["a"], lambda v, i: i == 1)[0] == 30),
        "from 1",
        [1],
    ),
    "position and column with the same name": (
        lambda t: F.filter(t["a"], lambda v, i: i == 1)[0] == t["i"],
        "from 1",
        [1],
    ),
    "position in nested lambda": (
        lambda t: F.transform(t["aa"], lambda r, i: F.transform(r, lambda v, j: j)[0])[0] == 1,
        "from 1",
        [1, 9],
    ),
    "position in SQL": (lambda t: F.expr("transform(a, (v, i) -> i)[0] = 1"), "from 1", [1, 9]),
    "position in subquery": (
        lambda t: F.expr(
            "id IN (SELECT id FROM lists WHERE transform(a, (v, i) -> v + i)[0] = 31)"
        ),
        "from 1",
        [1],
    ),
    "position two before": (
        lambda t: F.filter(t["a"], lambda v, i: t["a"][i - 2] == 20)[0] == 30,
        "from 1",
        [1],
    ),
    "aggregate": (
        lambda t: F.aggregate(t["aa"], F.array(F.lit(99)), lambda p, q: F.concat(p, q))[0] == 10,
        "initial value",
        [1],
    ),
    "comparator": (
        lambda t: (t["a"][0] == 30) & (F.array_sort(t["a"], lambda p, q: q - p)[0] == 10),
        "comparator",
        [1],
    ),
    "slice": (lambda t: F.slice(t["a"], 1, 1)[1] == 10, "slice", [1]),
    "array_distinct": (lambda t: F.array_distinct(t["d"])[0] == 10, "order", [1]),
    "array_prepend": (lambda t: F.array_prepend(t["a"], 7)[0] == 7, "NULL", [1, 4, 9]),
    "flatten": (lambda t: F.flatten(t["aa"])[0] == 10, "NULL", [1, 4]),
    # Spark cuts the fractions off and selects 1 and 9.
    "cast": (
        lambda t: t["f"][0].cast("int") == 3,
        "AS INT)` can have another result on DuckDB than in Spark: a cast to a whole number rounds",
        [4, 9],
    ),
    "cast, negated": (lambda t: ~(t["f"][0].cast("bigint") == 4), "rounds a fraction", [4, 9]),
    "cast in calculation": (
        lambda t: (t["f"][0].cast("int") + 1) * 2 == 8,
        "rounds a fraction",
        [4, 9],
    ),
    "cast in subquery": (
        lambda t: F.expr("id IN (SELECT id FROM lists WHERE int(f[0]) = 3)"),
        "rounds a fraction",
        [4, 9],
    ),
    # Spark only selects 1, because the first two characters of 'ab' are 'ab'.
    "substring": (
        lambda t: F.substring(t["s"][0], 0, 2) == "a",
        ", 0, 2)` can have another result on DuckDB than in Spark: `substring` takes a start of 0",
        [1, 4],
    ),
    "substring, negated": (
        lambda t: ~(F.substring(t["s"][0], 0, 2) == "ab"),
        "a start of 0",
        [1, 4, 9],
    ),
    "substring in when": (
        lambda t: F.when(F.substring(t["s"][0], 0, 2) == "a", 1).otherwise(0) == 1,
        "a start of 0",
        [1, 4],
    ),
    # Spark only selects 1, because a division by 0 is NULL.
    "division": (
        lambda t: t["a"][0] / t["i"] >= 1,
        "[0] / lists.i` can have another result on DuckDB than in Spark: a division by 0 returns",
        [1, 9],
    ),
    "division, negated": (lambda t: ~(t["a"][0] / t["i"] < 1), "division by 0", [1, 9]),
    "division or other condition": (
        lambda t: (t["id"] == 1) | (t["a"][0] / t["i"] > 1),
        "division by 0",
        [1, 9],
    ),
    "division with another check": (
        lambda t: (t["i"] >= 0) & (t["a"][0] / t["i"] >= 1),
        "division by 0",
        [1, 9],
    ),
}


@pytest.mark.parametrize("condition, reason, ids_before", RISKY.values(), ids=RISKY)
def test_condition_with_lookup_that_could_select_other_rows(
    session, sent, condition, reason, ids_before
):
    if UNKNOWN_IS_MAP:
        check_refused(session, sent, "lists", condition, reason)
    changing = lambda t: changed_lookups(t) & condition(t)
    check_refused(session, sent, "lists", changing, reason)
    # An unknown type elsewhere leaves the lookups as before, but it doesn't make this one safe.
    unknown = lambda t: changing(t) & F.expr("same(d)[1] = 5")
    check_refused(session, sent, "lists", unknown, reason)

    if not UNKNOWN_IS_MAP:
        # SQLGlot already wrote these lookups like this before, so the statement still runs.
        check(session, "lists", condition, ids_before)


NEGATIVE = lambda column: F.filter(column, lambda v: v < 0)  # No list has such an element.

# DuckDB selects other rows than Spark with these. Most only differ if a list, or an element in it,
# is NULL.
# (condition, a part of the error, the ids that the statement changes without other lookups)
DIFFERENT = {
    "position": (lambda t: F.size(F.filter(t["a"], lambda v, i: i == 0)) == 1, "from 1", []),
    "aggregate": (
        lambda t: F.aggregate(t["a"], F.lit(5), lambda p, q: p + q) == 65,
        "initial value",
        [],
    ),
    "reduce": (
        lambda t: F.reduce(t["a"], F.lit(5), lambda p, q: p + q) == 65,
        "initial value",
        [],
    ),
    "false as text": (
        lambda t: F.array_contains(t["b"], 5) == "false",
        "false instead of NULL",
        [1, 9],
    ),
    "sequence": (lambda t: F.size(F.sequence(t["id"], F.lit(3))) == 2, "count down", []),
    "array_prepend": (lambda t: F.size(F.array_prepend(t["a"], 7)) == 1, "`array_prepend`", [4]),
    "flatten": (lambda t: F.size(F.flatten(t["aa"])) == 1, "`flatten`", [4, 9]),
    "not array_contains": (lambda t: ~F.array_contains(t["b"], 5), "`array_contains`", [1, 9]),
    "not arrays_overlap": (
        lambda t: ~F.arrays_overlap(t["b"], F.array(F.lit(5))),
        "`arrays_overlap`",
        [1, 9],
    ),
    "array_position is 0": (
        lambda t: F.array_position(t["a"], 5) == 0,
        "`array_position`",
        [1, 4, 9],
    ),
    "array_position of NULL": (
        lambda t: F.array_position(t["b"], F.element_at(t["m"], 2)) >= 0,
        "`array_position`",
        [1, 4, 9],
    ),
    "array_remove of NULL": (
        lambda t: F.size(F.array_remove(t["a"], F.element_at(t["m"], 2))) >= 0,
        "`array_remove`",
        [1, 9],
    ),
    "array_union": (
        lambda t: F.size(F.array_union(t["a"], F.array(F.lit(1)))) == 1,
        "`array_union`",
        [4],
    ),
    "array_except": (
        lambda t: F.size(F.array_except(t["b"], t["a"])) == 2,
        "`array_except`",
        [1],
    ),
    "array_intersect": (
        lambda t: F.size(F.array_intersect(t["b"], t["b"])) == 2,
        "`array_intersect`",
        [1],
    ),
    "array_max": (lambda t: F.array_max(t["b"]) == 701, "`array_max`", []),
    "array_join": (
        lambda t: F.array_join(F.array(F.lit(None).cast("string")), ",") == "",
        "`array_join`",
        [],
    ),
    "arrays_zip": (
        lambda t: F.size(F.arrays_zip(NEGATIVE(t["a"]), NEGATIVE(t["b"]))) == 1,
        "`arrays_zip`",
        [1, 9],
    ),
    "limit of split": (
        lambda t: F.size(F.split(F.lit("a,b,c"), ",", 2)) == 3,
        "limit of `split`",
        [1, 4, 9],
    ),
    "limit of split and position": (
        lambda t: F.split(F.lit("a,b,c"), ",", 2)[1] == "b",
        "limit of `split`",
        [1, 4, 9],
    ),
    "split before a line break": (
        lambda t: F.size(F.split(F.lit("a,\n"), ",$")) == 1,
        "treat line breaks in another way",
        [1, 4, 9],
    ),
    "split case-insensitively": (
        lambda t: F.size(F.split(F.lit("É,é"), "(?i)é")) == 3,
        "uppercase and lowercase",
        [1, 4, 9],
    ),
    "split at a word": (
        lambda t: F.size(F.split(F.lit("éa"), r"\ba")) == 2,
        "the edge of a word",
        [1, 4, 9],
    ),
    "regexp_extract_all": (
        lambda t: F.size(F.regexp_extract_all(F.lit("a\rb"), F.lit(".+"), 0)) == 1,
        "treat line breaks in another way",
        [1, 4, 9],
    ),
    "regexp_extract_all at a word": (
        lambda t: F.size(F.regexp_extract_all(F.lit("éa"), F.lit(r"\ba"), 0)) == 1,
        "the edge of a word",
        [1, 4, 9],
    ),
    "less than": (lambda t: t["b"] < F.array(F.lit(701), F.lit(5)), "another order", [1]),
    "list as text": (lambda t: t["b"].cast("string") == "[701, NULL]", "as text", [9]),
    "map as text": (lambda t: t["m"].cast("string") == "{1=7}", "as text", [9]),
    "cast": (lambda t: F.element_at(t["f"], 1).cast("int") == 3, "rounds a fraction", [4, 9]),
    "cast in lambda": (
        lambda t: F.size(F.filter(t["f"], lambda v: v.cast("int") == 3)) == 1,
        "rounds a fraction",
        [4, 9],
    ),
    "substring": (
        lambda t: F.substring(F.element_at(t["s"], 1), 0, 2) == "a",
        "a start of 0",
        [1, 4],
    ),
    "left": (
        lambda t: F.left(F.element_at(t["s"], 1), t["id"] - 5) == "a",
        "below 0",
        [4],
    ),
    "division": (
        lambda t: F.element_at(t["a"], 1) / t["i"] >= 1,
        "division by 0",
        [1, 9],
    ),
    "division or a check for a text": (
        lambda t: (t["i"] != "0") | (F.element_at(t["a"], 1) / t["i"] >= 1),
        "division by 0",
        [1, 9],
    ),
    "remainder": (
        lambda t: F.element_at(t["f"], 1) % t["i"] > 1,
        "division by 0",
        [1, 4, 9],
    ),
    # DuckDB gives both structs the fields `id` and `x`, and fills the missing ones with NULL.
    "structs": (
        lambda t: F.struct(t["id"]) < F.struct(t["x"]),
        "the names of their fields",
        [1, 4, 9],
    ),
}


@pytest.mark.parametrize("condition, reason, ids", DIFFERENT.values(), ids=DIFFERENT)
def test_other_condition_that_could_select_other_rows(session, sent, condition, reason, ids):
    changing = lambda t: changed_lookups(t) & condition(t)
    check_refused(session, sent, "lists", changing, reason)
    unknown = lambda t: changing(t) & F.expr("same(d)[1] = 5")
    check_refused(session, sent, "lists", unknown, reason)

    # Without a lookup, or with element_at(), the statement is the same as before and still runs.
    check(session, "lists", lambda t: condition(t) & (t["id"] > 0), ids)


@pytest.mark.parametrize(
    "condition, reason",
    [
        (lambda t: t["a"][t["id"]] == 10, "plain numbers"),
        # DuckDB can't run this one if SQLGlot is older than 30.5.
        (
            lambda t: F.aggregate(t["a"], F.lit(0), lambda p, q: p + q, lambda p: p * 2) == 120,
            "finish function",
        ),
    ],
    ids=["position from column", "finish"],
)
def test_condition_is_refused_next_to_changed_lookups(session, sent, condition, reason):
    check_refused(session, sent, "lists", lambda t: changed_lookups(t) & condition(t), reason)


# Next to a lookup that changes, Spark and DuckDB select row 1 with these.
SAFE = {
    "one parameter": lambda t: F.transform(t["a"], lambda v: v + 1)[0] == 31,
    "unused position": lambda t: F.transform(t["a"], lambda v, i: v)[0] == 30,
    "position in other array": lambda t: F.filter(t["a"], lambda v, i: t["a"][i] == 10)[0] == 10,
    "next position": lambda t: F.filter(t["a"], lambda v, i: t["a"][i + 1] == 10)[0] == 30,
    "last position": lambda t: F.filter(t["a"], lambda v, i: t["a"][i - 1] == 10)[0] == 20,
    "aggregate function": lambda t: F.expr("id IN (SELECT min(id) FROM lists)"),
    "sort_array": lambda t: F.sort_array(t["a"])[0] == 10,
    "array_sort": lambda t: F.array_sort(t["a"])[0] == 10,
    "sequence": lambda t: F.sequence(F.lit(1), F.lit(3))[2] == 3,
    "beginning of slice": lambda t: F.slice(t["a"], 2, 2)[1] == 20,
    "array_contains": lambda t: F.array_contains(t["a"], 20) | (t["id"] == 4),
    "not in list without NULL": lambda t: ~F.array_contains(F.array_compact(t["b"]), 5),
    "not in keys": lambda t: ~F.array_contains(F.map_keys(t["m"]), 3),
    "not in list or NULL": lambda t: ~F.coalesce(F.array_contains(t["b"], 5), F.lit(False)),
    "arrays_overlap": lambda t: F.arrays_overlap(t["a"], F.array(F.lit(20))),
    "array_position": lambda t: F.array_position(t["a"], 10) == 2,
    "position in array": lambda t: F.array_position(t["a"], 10) > 0,
    "array_max": lambda t: F.array_max(F.array_compact(t["a"])) == 30,
    "array_join": lambda t: F.array_join(F.sort_array(t["a"]), ",") == "10,20,30",
    "array_except": lambda t: F.array_contains(F.array_except(t["a"], t["b"]), 10),
    "common elements": lambda t: F.size(F.array_intersect(t["a"], F.array(F.lit(20)))) > 0,
    "nothing in common": lambda t: F.size(F.array_intersect(t["a"], F.array(F.lit(5)))) == 0,
    "array_append": lambda t: F.array_append(t["a"], 7)[3] == 7,
    # SQL passes on what `F.array_prepend` leaves out.
    "array_prepend in SQL": lambda t: F.expr("array_prepend(a, 7)[0] = 7"),
    "concat": lambda t: F.concat(t["a"], t["b"])[3] == 1,
    "element_at in concat": lambda t: F.element_at(F.concat(t["a"], t["b"]), 1) == 30,
    "not in array": lambda t: F.size(F.filter(t["a"], lambda v: v == 5)) == 0,
    "arrays_zip": lambda t: F.size(F.arrays_zip(t["b"], F.array(F.lit(1)))) == 2,
    "split": lambda t: F.size(F.split(F.lit("a,b,c"), ",")) == 3,
    "split by a pattern": lambda t: F.size(F.split(F.lit("a, b;c"), r"\s*,\s*|;")) == 3,
    "split by escaped backslash and b": lambda t: F.size(F.split(F.lit(r"a\bb"), r"\\b")) == 2,
    "split by escaped backslash and s": lambda t: F.size(F.split(F.lit(r"a\sb"), r"\\s")) == 2,
    "split by class with flag text": lambda t: F.size(F.split(F.lit("a?b"), "[(?i)]")) == 2,
    "limit of split below 0": lambda t: F.split(F.lit("a,b,c"), ",", -1)[1] == "b",
    "element before the limit of split": lambda t: F.split(F.lit("a,b,c"), ",", 3)[1] == "b",
    "cast of a whole number": lambda t: t["a"][0].cast("bigint").cast("string") == "30",
    "cast after floor": lambda t: F.floor(t["f"][0]).cast("int") == 3,
    "substring": lambda t: F.substring(t["s"][0], 1, 2) == "a",
    "substring from the end": lambda t: F.substring(t["s"][0], -1, 1) == "a",
    "division by a constant": lambda t: t["a"][0] / 2 == 15,
    "division after a check": lambda t: (t["i"] != 0) & (t["a"][0] / t["i"] == 1),
    "division in when": lambda t: F.when(t["i"] > 0, t["a"][0] / t["i"].cast("double")) == 1,
    "division by nullif": lambda t: t["a"][0] / F.nullif(t["i"], F.lit(0)) == 1,
    "try_divide": lambda t: F.try_divide(t["a"][0], t["i"]) == 1,
    "remainder of whole numbers": lambda t: t["a"][0] % t["id"] < 5,
    "cast of a size in SQL": lambda t: F.expr("CAST(size(a) AS INT) = 3"),
    "structs": lambda t: F.struct(t["a"][0].alias("v")) == F.struct(t["i"].alias("v")),
    "day": lambda t: F.day(F.lit("2024-01-05").cast("date")) == 5,
}


@pytest.mark.parametrize("condition", SAFE.values(), ids=SAFE)
def test_condition_that_selects_the_same_rows_as_spark(session, condition):
    check(session, "lists", lambda t: changed_lookups(t) & condition(t), [1])


# Next to a lookup that changes, these select row 1, but older versions leave out NULL.
# (condition, whether the version is new enough, a part of the error)
LEAVES_OUT_NULL = {
    "size of array_distinct": (
        lambda t: F.size(F.array_distinct(t["d"])) == 2,
        DUCKDB_VERSION >= (1, 3),
        "before DuckDB 1.3",
    ),
    "sorted array_distinct": (
        lambda t: F.sort_array(F.array_distinct(t["d"]))[1] == 10,
        DUCKDB_VERSION >= (1, 3),
        "before DuckDB 1.3",
    ),
    "element of array_distinct": (
        lambda t: F.array_contains(F.array_distinct(t["d"]), 10),
        DUCKDB_VERSION >= (1, 3),
        "before DuckDB 1.3",
    ),
    "array_remove": (
        lambda t: F.size(F.array_remove(t["b"], 5)) == 2,
        SQLGLOT_VERSION >= (30, 34),
        "before SQLGlot 30.34",
    ),
}


@pytest.mark.parametrize(
    "condition, is_right, reason", LEAVES_OUT_NULL.values(), ids=LEAVES_OUT_NULL
)
def test_function_that_leaves_out_null_in_older_versions(
    session, sent, condition, is_right, reason
):
    changing = lambda t: changed_lookups(t) & condition(t)
    if is_right:
        check(session, "lists", changing, [1])
    else:
        check_refused(session, sent, "lists", changing, reason)


def test_exists_in_sql(session, sent):
    # Spark returns NULL if no element is 5 but one is NULL, and DuckDB returns false.
    session._conn.execute(
        "CREATE TABLE nulls AS SELECT 1 AS id, 0 AS x, [30, NULL] AS a, MAP {1: 5} AS m "
        "UNION ALL SELECT 2, 0, [30, 10], MAP {1: 5}"
    )
    in_sql = lambda text: lambda t: changed_lookups(t) & F.expr(text)
    for condition in (
        lambda t: ~F.expr("exists(a, x -> x = 5)") & changed_lookups(t),
        in_sql("NOT (x = 1 OR exists(a, x -> x = 5))"),
        in_sql("exists(a, x -> x = 5) IS NULL"),
    ):
        check_refused(session, sent, "nulls", condition, "`exists` returns false instead of NULL")

    if SQLGLOT_VERSION >= (30, 32):  # Older versions leave the condition of exists() out.
        check(session, "nulls", in_sql("NOT coalesce(exists(a, x -> x = 10), false)"), [1])
        check(session, "nulls", in_sql("exists(a, x -> x = 10)"), [2])
    else:
        check_refused(
            session, sent, "nulls", in_sql("exists(a, x -> x = 10)"), "lambda of `exists`"
        )


def test_slice_in_sql(session, sent):
    condition = lambda t: changed_lookups(t) & F.expr("slice(a, 2, 2)[1] = 20")
    if parse_one("slice(a, 2, 2)", read="spark").args.get("is_length"):
        check(session, "lists", condition, [1])
    else:
        # Older versions of SQLGlot take the length for the end.
        check_refused(session, sent, "lists", condition, "slice")


@pytest.mark.parametrize(
    "condition, ids",
    [
        (lambda t: (t["a"][0] if not UNKNOWN_IS_MAP else t["m"][1] * 6) == 30, [1]),
        (lambda t: F.element_at(t["a"], 1) == 30, [1]),
        (lambda t: F.expr("same(m)[1] = 5 OR same(a)[0] = 30"), [1]),
        (lambda t: t["id"] < 9, [1]),
    ],
    ids=["same lookup", "element_at", "unknown type", "no lookup"],
)
@pytest.mark.parametrize(
    "risky",
    [
        lambda t: F.aggregate(t["a"], F.lit(0), lambda p, q: p + q) == 60,
        # Spark doesn't select row 1 here, but it was selected before too.
        lambda t: F.size(F.filter(t["a"], lambda v, i: i > 1)) == 2,
        lambda t: F.element_at(t["f"], 1).cast("int") == 4,
    ],
    ids=["aggregate", "position", "cast"],
)
def test_risky_condition_with_unchanged_lookups_still_runs(session, condition, ids, risky):
    check(session, "lists", lambda t: condition(t) & risky(t), ids)


@OLD_AND_NEW
def test_risk_depends_on_the_type_when_the_statement_runs(changing_session, sent, old, new):
    session = changing_session
    session._conn.execute(f"CREATE TABLE orders AS {old}")
    df = session.table("orders")
    risky = F.size(F.filter(F.array(df["id"]), lambda v, i: i == 1)) == 1
    statement = df.delete((df["c"][1] == 20) & risky)
    recreate(session, new)
    sent.clear()

    if UNKNOWN_IS_MAP == (new == MAPS):
        # SQLGlot already wrote this lookup in the same way before.
        statement.execute()
        assert stored(session, "orders") == [(2, 0), (3, 0)]
    else:
        with pytest.raises(ValueError, match="from 1"):
            statement.execute()
        assert [sql.startswith(READS_TYPES) for sql in sent] == [True]
        assert stored(session, "orders") == [(1, 0), (2, 0), (3, 0)]


def test_query_with_risky_condition_still_runs(session):
    df = session.table("lists")
    query = df.where(changed_lookups(df) & (df["f"][0].cast("int") == 4)).select("id")
    assert [row.id for row in query.collect()] == [1]


@pytest.mark.parametrize(
    "risky, reason",
    [
        (lambda t: F.size(F.filter(t["a"], lambda v, i: i == 1)) == 1, "from 1"),
        (lambda t: F.element_at(t["f"], 1).cast("int") == 4, "rounds a fraction"),
        (lambda t: F.substring(F.element_at(t["s"], 1), 0, 2) == "", "a start of 0"),
        (lambda t: F.element_at(t["a"], 1) / t["i"] >= 1, "division by 0"),
    ],
    ids=["position", "cast", "substring", "division"],
)
def test_merge_with_condition_in_source_that_could_be_wrong(session, sent, risky, reason):
    skip_without_merge()
    target, lists = session.table("orders2"), session.table("lists")
    source = lists.where(risky(lists))
    before = stored(session, "orders2")
    on = (target["id"] == source["id"]) & (target["a"][0] == "one") & (target["m"][1] == "one")
    merge = target.merge(source, on, [WhenMatched().update({"x": F.lit(6)})])
    sent.clear()

    with pytest.raises(ValueError, match=reason):
        merge.execute()

    assert all(sql.startswith(READS_TYPES) for sql in sent)
    assert stored(session, "orders2") == before


def test_error_names_the_operation_and_the_way_out(session):
    df = session.table("lists")
    risky = F.size(F.filter(df["a"], lambda v, i: i == 0)) == 1

    with pytest.raises(ValueError) as error:
        df.delete(changed_lookups(df) & risky).execute()

    assert str(error.value) == (
        "SQLFrame didn't run this statement, so no rows were changed. `FILTER(lists.a, (v, i) -> i "
        "= 0)` can have another result on DuckDB than in Spark: DuckDB counts the position that it "
        "passes to a lambda from 1 instead of 0. The statement could then write other rows or "
        "values. To run it anyway, use `F.element_at(array, position + 1)` or "
        "`F.element_at(map, key)` instead of `[...]`, which SQLFrame doesn't check."
    )
    unchecked = (F.element_at(df["a"], 1) == 30) & (F.element_at(df["m"], 1) == 5)
    df.delete(unchecked & risky).execute()
    assert stored(session, "lists") == [(1, 0), (4, 0), (9, 0)]  # DuckDB finds no position 0.


@pytest.mark.parametrize(
    "condition, reason",
    [
        (lambda i: i == F.col("i"), None),
        (lambda i: (i == F.col("i")) & (F.expr("same(a)")[0] == 30), "Can't tell if"),
        (lambda i, p: (i == F.col("i")) & (p == 1), "from 1"),
        (lambda null: null == 30, None),
        (lambda null, p: (null == 10) & (p == 1), "from 1"),
        (lambda case, p: (case == 10) & (p == 1), "from 1"),
    ],
    ids=["safe", "unknown type", "position", "null", "null and position", "case and position"],
)
def test_parameter_that_sql_took_for_something_else(session, sent, condition, reason):
    # Before, both `i` were the parameter and `null` was NULL, so there is no earlier result to keep.
    in_filter = lambda t: F.size(F.filter("a", condition)) == 1
    if reason:
        check_refused(session, sent, "lists", in_filter, reason)
    else:
        check(session, "lists", in_filter, [1])


def test_column_in_argument_of_table_function(session, sent):
    # A function can't return `a` itself, so this is the column of the statement's table.
    check(session, "lists", lambda t: F.expr("(SELECT MAX(unnest) FROM UNNEST(aa[0])) = 10"), [1])
    in_function = F.expr("(SELECT COUNT(*) FROM UNNEST(GREATEST(a, b))) > 0")
    check_refused(
        session, sent, "lists", lambda t: changed_lookups(t) & in_function, "another order"
    )


def test_types_are_known_without_a_lookup(session, sent):
    # Before, `null` was NULL, so nothing selected a row.
    in_filter = lambda t: F.size(F.filter(t["a"], lambda null: null == 30)) == 1
    condition = lambda t: in_filter(t) & (t["b"] < F.array(F.lit(701), F.lit(5)))
    check_refused(session, sent, "lists", condition, "another order")


def test_parameter_with_the_name_of_a_qualified_column(session):
    # `lists.i` never was the parameter, so this still runs. As before, DuckDB passes 1 with the 30.
    in_filter = lambda t: F.filter(t["a"], lambda i, p: (i == t["i"]) & (p == 1))
    check(session, "lists", lambda t: F.size(in_filter(t)) == 1, [1])


# (condition in DuckDB's own SQL, where positions start at 1, the ids that have to change)
DUCKDB_SQL = {
    "map": ("m[2] = 'one'", [2]),
    "array": ("a[1] = 'one'", [1]),
    "last position": ("a[-1] = 'one'", [2]),
    "range": ("a[1:1] = ['one']", [1]),
    "json": ("j[0] = '\"one\"'", [1]),
    "unknown map": ("same(m)[2] = 'one'", [2]),
    "unknown array": ("same(a)[1] = 'one'", [1]),
    "subquery": ("id IN (SELECT id FROM unread2 WHERE m[2] = 'one' AND a[2] = 'one')", [2]),
}


@pytest.mark.parametrize("condition, ids", DUCKDB_SQL.values(), ids=DUCKDB_SQL)
def test_condition_in_sql_of_duckdb(session, sent, condition, ids):
    session.input_dialect = Dialect.get_or_raise("duckdb")
    assert native(session, condition, "orders2") == ids
    check(session, "orders2", lambda t: F.expr(condition), ids)
    # Next to lookups in Python, which are the same as in Spark for every dialect
    lookups = lambda t: (t["a"][0] != "three") & (t["m"][1] != "three") & (t["j"][0] != '"three"')
    if "same(" in condition:
        check_refused(session, sent, "unread", lambda t: lookups(t) & F.expr(condition), "same")
    else:
        check(session, "unread", lambda t: lookups(t) & F.expr(condition), ids)


def test_merge_with_source_in_sql_of_duckdb(session):
    skip_without_merge()
    session.input_dialect = Dialect.get_or_raise("duckdb")
    target, source = session.table("orders2"), session.table("unread").where("m[2] = 'one'")

    clause = WhenMatched(target["a"][0] == "two").update({"x": F.lit(6)})
    target.merge(source, target["id"] == source["id"], [clause]).execute()

    assert stored(session, "orders2") == [(1, 0), (2, 6), (3, 0)]


# (table, value, what it is in row 1 and in row 3)
LOOKUPS = [
    ("orders2", lambda t: t["m"][1], "one", "three"),
    ("orders2", lambda t: t["a"][1], "two", "four"),
    ("Orders", lambda t: t["m"][1], "one", "three"),
    ("Orders", lambda t: t["a"][1], "two", "four"),
    ("orders2", lambda t: F.sort_array(t["a"])[1], "two", "three"),
]


def test_update_and_merge_refuse_cast_same_macro_in_stored_value(session, sent):
    """Unverified macros/UDFs such as `same(...)` are refused in affected stored values even when cast."""
    session._conn.execute("ALTER TABLE orders2 ALTER x TYPE VARCHAR")
    df = session.table("orders2")
    before = stored(session, "orders2", "*")
    changing = (df["a"][0] == "one") & (df["m"][1] == "one")
    sent.clear()
    with pytest.raises(
        ValueError, match="no rows were changed.*`same`.*for affected stored values"
    ):
        df.update({"x": SAME(df["a"]).cast("array<string>")[1]}, where=changing).execute()
    assert all(sql.startswith(READS_TYPES) for sql in sent)
    assert stored(session, "orders2", "*") == before

    if HAS_MERGE:
        session._conn.execute("CREATE TABLE target_same AS SELECT unnest([1, 2]) AS id, '0' AS x")
        target, source = session.table("target_same"), session.table("orders2")
        before_t = stored(session, "target_same", "*")
        sent.clear()
        clauses = [
            WhenMatched((source["a"][0] == "one") & (source["m"][1] == "one")).update(
                {"x": SAME(source["a"]).cast("array<string>")[1]}
            ),
            WhenNotMatched().insert(
                {"id": source["id"], "x": SAME(source["a"]).cast("array<string>")[1]}
            ),
        ]
        with pytest.raises(
            ValueError, match="no rows were changed.*`same`.*for affected stored values"
        ):
            target.merge(source, target["id"] == source["id"], clauses).execute()
        assert all(sql.startswith(READS_TYPES) for sql in sent)
        assert stored(session, "target_same", "*") == before_t


@pytest.mark.parametrize("table, value, text, _", LOOKUPS)
def test_update_stores_lookup(session, table, value, text, _):
    session._conn.execute(f"ALTER TABLE {table} ALTER x TYPE VARCHAR")
    df = session.table(table)

    df.update({"x": value(df)}, where=df["a"][0] == "one").execute()

    assert stored(session, table) == [(1, text), (2, "0"), (3, "0")]


@pytest.mark.parametrize(
    "value, condition, expected, expected_before",
    [
        # Spark stores 'two' in row 1. If SQLFrame can't, it must not store anything else.
        (lambda t: SAME(t["a"])[1], lambda t: t["a"][0] == "one", "0", "two"),
        (lambda t: t["a"][1], lambda t: F.expr("same(a)[0] = 'one'"), "0", "two"),
        (lambda t: SAME(t["m"])[2], lambda t: t["m"][1] == "one", "two", "0"),
        (lambda t: t["m"][2], lambda t: F.expr("same(m)[1] = 'one'"), "two", "0"),
    ],
)
def test_update_with_known_and_unknown_type(session, value, condition, expected, expected_before):
    session._conn.execute("ALTER TABLE orders2 ALTER x TYPE VARCHAR")
    df = session.table("orders2")

    df.update({"x": value(df)}, where=(df["id"] == 1) & condition(df)).execute()

    expected = expected if UNKNOWN_IS_MAP else expected_before
    assert stored(session, "orders2") == [(1, expected), (2, "0"), (3, "0")]


@pytest.mark.parametrize(
    # merge() can't read a table if session.table() doesn't find its columns.
    "table, value, text, inserted",
    [lookup for lookup in LOOKUPS if lookup[0] != "Orders"],
)
def test_merge_stores_lookup(session, table, value, text, inserted):
    skip_without_merge()
    session._conn.execute("CREATE TABLE target AS SELECT unnest([1, 2]) AS id, '0' AS x")
    target, source = session.table("target"), session.table(table)

    clauses = [
        WhenMatched(source["a"][0] == "one").update({"x": value(source)}),
        WhenNotMatched().insert({"id": source["id"], "x": value(source)}),
    ]
    target.merge(source, target["id"] == source["id"], clauses).execute()

    assert stored(session, "target") == [(1, text), (2, "0"), (3, inserted)]


@pytest.mark.parametrize("unknown", ["on", "condition", "value", "source"])
def test_merge_with_known_and_unknown_type(session, unknown):
    skip_without_merge()
    # Spark stores 'two' in row 1. Reading only some of these lookups right would be worse than none.
    session._conn.execute("ALTER TABLE orders2 ALTER x TYPE VARCHAR")
    target, source = session.table("orders2"), session.table("unread")
    lookup = lambda df, place, i: (SAME(df["a"]) if place == unknown else df["a"])[i]
    source = source.select("id", "a", lookup(source, "source", 0).alias("first"))
    on = (target["id"] == source["id"]) & (lookup(target, "on", 0) == "one")
    condition = (lookup(source, "condition", 0) == "one") & (source["first"] == "one")
    clause = WhenMatched(condition).update({"x": lookup(source, "value", 1)})

    target.merge(source, on, [clause]).execute()

    expected = "0" if UNKNOWN_IS_MAP else "two"
    assert stored(session, "orders2") == [(1, expected), (2, "0"), (3, "0")]


ONES = lambda p: p[1] == "one"


@pytest.mark.parametrize(
    "table, value, expected",
    [
        ("orders2", lambda t: F.size(F.filter(t["ms"], ONES)) + 5, 6),
        ("Orders", lambda t: F.size(F.filter(t["ms"], ONES)) + 5, 6),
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
        # There is no element before the first one.
        ("orders2", lambda t: F.size(F.filter(t["a"], lambda p: t["a"][t["x"] - 2] == p)) + 5, 5),
        # element_at() starts at 1 for both.
        (
            "orders2",
            lambda t: F.size(F.filter(t["a"], lambda p: F.element_at(t["m"], 1) == p)) + 0,
            1,
        ),
        (
            "orders2",
            lambda t: F.size(F.filter(F.array(t["s"]), lambda p: p["m"][1] == "one")) + 5,
            6,
        ),
        # These casts, substrings and divisions are the same in Spark.
        ("lists", lambda t: F.transform(t["f"], lambda v: F.floor(v).cast("int"))[0] + 5, 8),
        ("lists", lambda t: F.size(F.filter(t["s"], lambda v: F.substring(v, 1, 2) == "a")) + 5, 6),
        ("lists", lambda t: F.size(F.filter(t["a"], lambda v: v / 2 == t["a"][1] / 2)) + 5, 6),
    ],
)
def test_update_stores_value_with_lambda(session, table, value, expected):
    df = session.table(table)
    others = [(id, 0) for id, _ in stored(session, table)[1:]]
    df.update({"x": value(df)}, where=df["id"] == 1).execute()
    assert stored(session, table) == [(1, expected), *others]


@pytest.mark.parametrize(
    "value,name",
    [
        (
            lambda t: F.size(F.filter(SAME(t["ms"]).cast("array<map<int,string>>"), ONES)) + 5,
            "same",
        ),
        (
            lambda t: (
                F.size(F.filter(SAME(t["ms"]), lambda p: p.cast("map<int,string>")[1] == "one")) + 5
            ),
            "same",
        ),
        (lambda t: F.transform(t["a"], lambda x: F.length(F.md5(x)))[0], "md5"),
        (lambda t: F.transform(t["a"], lambda x: F.abs(F.sin(F.length(x))))[0], "sin"),
        (lambda t: F.transform(t["a"], lambda x: SAME(F.length(x)))[0], "same"),
    ],
)
def test_unverified_stored_lambda_refuses_the_entire_write(session, sent, value, name):
    session._execute("CREATE TABLE lambda_src AS SELECT * FROM orders2")
    session._execute("DELETE FROM orders2 WHERE id = 2")
    target, src = session.table("orders2"), session.table("lambda_src")
    before = stored(session, "orders2", "*")
    statements = [
        lambda: target.update(
            {"id": target["id"] + 10, "x": value(target)}, where=target["id"] == 1
        ),
        lambda: target.merge(
            src,
            target["id"] == src["id"],
            [
                WhenMatched(target["id"] == 1).update({"x": F.lit(7)}),
                WhenMatched().update({"x": value(src)}),
            ],
        ),
        lambda: target.merge(
            src,
            target["id"] == src["id"],
            [
                WhenMatched().update({"x": F.lit(7)}),
                WhenNotMatched().insert({"id": src["id"], "x": value(src)}),
            ],
        ),
    ]
    for build in statements if HAS_MERGE else statements[:1]:
        sent.clear()
        with pytest.raises(ValueError, match="no rows were changed") as error:
            build().execute()
        assert f"`{name}`" in str(error.value) and "for affected stored values" in str(error.value)
        assert all(sql.startswith(READS_TYPES) for sql in sent)
        assert stored(session, "orders2", "*") == before


# (the value, a part of the error)
UNSAFE = {
    "map or array": (
        lambda t: F.size(F.filter(SAME(t["ms"]), ONES)) + 0,
        "Can't tell if",
    ),
    "map or array outside": (
        lambda t: F.size(F.filter(t["a"], lambda p: p == SAME(t["m"])[1])) + 0,
        "Can't tell if",
    ),
    "unknown position": (
        lambda t: F.size(F.filter(t["a"], lambda p: p == SAME(t["m"])[t["id"]])) + 0,
        "Can't tell if",
    ),
    # PySpark raises an error for a position in a text.
    "text": (lambda t: F.size(F.filter(t["a"], lambda p: p[0] == "o")) + 0, "Can't tell if"),
    # DuckDB counts these positions from 1.
    "transform position": (lambda t: F.transform(t["a"], lambda p, i: i)[0], "several parameters"),
    "filter position": (
        lambda t: F.size(F.filter(t["a"], lambda p, i: i < 1)) + 0,
        "several parameters",
    ),
    # SQLFrame doesn't pass these on to DuckDB.
    "aggregate from 5": (
        lambda t: F.aggregate(F.array(t["id"]), F.lit(5), lambda p, q: p + q) + 0,
        "several parameters",
    ),
    "reduce from 5": (
        lambda t: F.reduce(F.array(t["id"]), F.lit(5), lambda p, q: p + q) + 0,
        "several parameters",
    ),
    "array_sort order": (
        lambda t: F.array_sort(F.array(t["id"], t["x"]), lambda p, q: q - p)[0],
        "several parameters",
    ),
    # DuckDB returns more elements, or in another order.
    "slice": (
        lambda t: F.transform(F.slice(F.array(t["id"], t["x"]), 1, 1), lambda p: p + 1)[1],
        "slice",
    ),
    "array_distinct": (
        lambda t: F.transform(F.array_distinct(F.array(t["id"], t["x"])), lambda p: p + 1)[1],
        "order",
    ),
    # Spark stores 1 in row 1 for the first two, 'on' isn't 'o', and a division by 0 is NULL.
    "cast": (
        lambda t: F.transform(F.array(t["id"] * 1.5), lambda p: p.cast("int"))[0] + 0,
        "rounds a fraction",
    ),
    "cast next to a lambda": (
        lambda t: F.size(F.filter(t["a"], lambda p: p == "one")) * (t["id"] * 1.5).cast("int"),
        "rounds a fraction",
    ),
    "substring": (
        lambda t: F.size(F.filter(t["a"], lambda p: F.substring(p, 0, 2) == "o")) + 0,
        "a start of 0",
    ),
    "division": (
        lambda t: F.size(F.filter(F.array(t["id"]), lambda p: p / t["x"] > 1)) + 0,
        "instead of NULL",
    ),
    "implicit div into int": (
        lambda t: F.transform(F.array(t["id"] * 30), lambda v: v / 4)[0],
        "rounds a fraction",
    ),
    "implicit shadowed div into int": (
        lambda t: F.transform(F.array(t["id"] * 30), lambda id: id / 4)[0],
        "rounds a fraction",
    ),
    "implicit float into int from filter": (
        lambda t: F.when(F.size(F.filter(t["a"], lambda p: p == "one")) > 0, F.lit(2.7)).otherwise(
            F.lit(0.0)
        ),
        "rounds a fraction",
    ),
}


@pytest.mark.parametrize("value, reason", UNSAFE.values(), ids=UNSAFE)
def test_value_that_could_be_wrong_is_refused(session, value, reason):
    target, source = session.table("numbers"), session.table("orders2")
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
    for statement in statements if HAS_MERGE else statements[:1]:
        with pytest.raises(ValueError, match=reason):
            statement()


@pytest.mark.parametrize(
    "condition, reason",
    [
        (lambda t: F.expr("same(a)[1] = 'one'"), "Can't tell if"),
        (lambda t: F.size(F.filter(t["a"], lambda v, i: i == 0)) == 1, "from 1"),
    ],
)
def test_value_with_lambda_and_condition_that_could_be_wrong(session, condition, reason):
    # Storing such a value never worked before, so there is no earlier result to keep.
    df = session.table("orders2")
    with pytest.raises(ValueError, match=reason):
        df.update({"x": F.size(F.filter(df["ms"], ONES)) + 0}, where=condition(df))


@pytest.mark.parametrize(
    "condition, reason",
    [
        (lambda t: t["b"] < F.array(F.lit(701), F.lit(5)), "another order"),
        (lambda t: t["f"][0].cast("int") == 3, "rounds a fraction"),
        # There is no lookup in these.
        (lambda t: (t["id"] * 0.7).cast("int") == 3, "rounds a fraction"),
        (lambda t: F.substring(t["id"].cast("string"), 0, 2) == "", "a start of 0"),
        (lambda t: t["id"] / t["x"] > 25, "instead of NULL"),
    ],
    ids=["order", "cast", "cast without a lookup", "substring", "division"],
)
def test_value_with_lambda_and_condition_that_depends_on_type(session, sent, condition, reason):
    df = session.table("lists")
    value = F.size(F.filter(df["a"], lambda v: v > 10)) + 0
    sent.clear()
    with pytest.raises(ValueError, match=f"no rows were changed.*{reason}"):
        df.update({"x": value}, where=condition(df))
    assert all(sql.startswith(READS_TYPES) for sql in sent)


@pytest.mark.parametrize(
    "values, condition, reason",
    [
        # The value isn't stored in the rows that Spark selects,
        (
            lambda t: {"x": t["a"][0] + t["m"][1]},
            lambda t: F.aggregate(t["a"], F.lit(5), lambda p, q: p + q) == 60,
            "initial value",
        ),
        # or the right row gets another value.
        (
            lambda t: {"x": F.size(F.slice(t["a"], 1, 1))},
            lambda t: (t["a"][0] == 30) & (t["m"][1] == 5),
            "slice",
        ),
        (
            lambda t: {"x": F.slice(t["a"], 1, 1)[1] + t["m"][1]},
            lambda t: t["id"] == 1,
            "slice",
        ),
        # Before, both `i` were the parameter, so there is no earlier result to keep.
        (
            lambda t: {"x": F.element_at(t["f"], 1).cast("int") + 0},
            lambda t: F.size(F.filter(t["a"], lambda i: i == F.col("i"))) == 1,
            "rounds a fraction",
        ),
    ],
    ids=["rows", "value", "lookup in value", "statement that failed before"],
)
def test_update_that_could_store_other_values_than_spark(session, sent, values, condition, reason):
    df = session.table("lists")
    before = stored(session, "lists", "*")
    sent.clear()

    with pytest.raises(ValueError, match="no rows were changed") as error:
        df.update(values(df), where=condition(df)).execute()

    assert reason in str(error.value)
    assert all(sql.startswith(READS_TYPES) for sql in sent)
    assert stored(session, "lists", "*") == before


# Risky scalar values in UPDATE (both via a lookup in the value and via a lookup in WHERE) are
# refused before DML so a corrected lookup cannot silently store wrong values.
def _create_scalar_values_table(session):
    session._execute(
        "CREATE TABLE sv ("
        "id INT, x INT, d DOUBLE[], a INT[], n INT, s VARCHAR[], num VARCHAR[], "
        "dec DECIMAL(10, 2), v DOUBLE, txt VARCHAR, neg INT, pos INT, m MAP(INT, INT), "
        "out_dbl DOUBLE, out_str VARCHAR, out_bool BOOLEAN)"
    )
    for row in [
        (
            1,
            0,
            [2.7, 9.5],
            [30, 10],
            0,
            ["ab", "c"],
            ["2.7"],
            2.70,
            2.7,
            "abc",
            -1,
            2,
            1,
            -1.0,
            "init",
            False,
        ),
        (
            2,
            0,
            [3.0, 2.0],
            [30, 20],
            2,
            ["cd", "e"],
            ["42"],
            2.50,
            3.0,
            "def",
            1,
            2,
            1,
            -1.0,
            "init",
            False,
        ),
        (
            9,
            0,
            [700.2, 1.0],
            [7, 1],
            1,
            ["zz", "a"],
            ["7"],
            700.20,
            700.2,
            "zz",
            1,
            2,
            2,
            -1.0,
            "init",
            False,
        ),
    ]:
        session._cur.execute(
            "INSERT INTO sv VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, MAP([1], [?]), ?, ?, ?)",
            row,
        )


RISKY_SCALAR_VALUES = {
    # 2.7 rounds to 3 instead of 2 (Spark cuts the fraction off).
    "cast double in value": (
        lambda t: {"out_dbl": t["d"][0].cast("int") + t["m"][1]},
        lambda t: t["id"] == 1,
        "rounds a fraction",
    ),
    "cast double via where lookup": (
        lambda t: {"out_dbl": t["v"].cast("int") + 0},
        lambda t: (t["a"][0] == 30) & (t["m"][1] == 1),
        "rounds a fraction",
    ),
    "cast text in value": (
        lambda t: {"out_dbl": t["num"][0].cast("int") + t["m"][1]},
        lambda t: t["id"] == 1,
        "rounds a fraction",
    ),
    "cast in when value": (
        lambda t: {"out_dbl": F.when(t["d"][0].cast("int") == 3, 1.0).otherwise(0.0) + t["m"][1]},
        lambda t: t["id"] == 1,
        "rounds a fraction",
    ),
    "cast in unchanged where next to changed value": (
        lambda t: {"x": t["a"][0] + t["m"][1]},
        lambda t: t["v"].cast("int") == 3,
        "rounds a fraction",
    ),
    # DuckDB returns infinity instead of NULL for division by 0.
    "division by zero column in value": (
        lambda t: {"out_dbl": t["a"][0] / t["n"] + t["m"][1]},
        lambda t: t["id"] == 1,
        "division by 0",
    ),
    "division by zero column via where lookup": (
        lambda t: {"out_dbl": t["v"] / t["n"]},
        lambda t: (t["a"][0] == 30) & (t["m"][1] == 1),
        "division by 0",
    ),
    "division by zero literal in value": (
        lambda t: {"out_dbl": t["a"][0] / F.lit(0) + t["m"][1]},
        lambda t: t["id"] == 1,
        "division by 0",
    ),
    "decimal division scale via where lookup": (
        lambda t: {"out_dbl": (t["dec"] / 3) + 0},
        lambda t: (t["a"][0] == 30) & (t["m"][1] == 1),
        "the last digits",
    ),
    # Substring from 0 or negative length in left().
    "substring from 0 in value": (
        lambda t: {"out_dbl": F.length(F.substring(t["s"][0], 0, 2)) + t["m"][1]},
        lambda t: t["id"] == 1,
        "a start of 0",
    ),
    "substring from 0 via where lookup": (
        lambda t: {"out_dbl": F.length(F.substring(t["txt"], 0, 2)) + 0},
        lambda t: (t["a"][0] == 30) & (t["m"][1] == 1),
        "a start of 0",
    ),
    "left negative length in value": (
        lambda t: {"out_dbl": F.length(F.left(t["s"][0], t["neg"])) + t["m"][1]},
        lambda t: t["id"] == 1,
        "below 0",
    ),
    # Struct comparisons with different field names or NULL ordering.
    "struct comparison in value": (
        lambda t: {"out_dbl": F.when(F.struct(t["n"]) < F.struct(t["id"]), t["a"][0]) + t["m"][1]},
        lambda t: t["id"] == 1,
        "the names of their fields",
    ),
    "struct comparison via where lookup": (
        lambda t: {"out_bool": F.struct(t["n"]) < F.struct(t["id"])},
        lambda t: (t["a"][0] == 30) & (t["m"][1] == 1),
        "the names of their fields",
    ),
    # Multiple assignments: one safe, one unsafe — the entire UPDATE must stop before DML.
    "multiple assignments with one unsafe": (
        lambda t: {"x": t["a"][0] + t["m"][1], "out_dbl": t["d"][0].cast("int") + t["m"][1]},
        lambda t: t["id"] == 1,
        "rounds a fraction",
    ),
    "multiple assignments with predicate lookup": (
        lambda t: {"x": F.lit(5), "out_dbl": t["v"].cast("int") + 0},
        lambda t: (t["a"][0] == 30) & (t["m"][1] == 1),
        "rounds a fraction",
    ),
}


@pytest.mark.parametrize(
    "values, condition, reason", RISKY_SCALAR_VALUES.values(), ids=RISKY_SCALAR_VALUES
)
def test_update_with_risky_scalar_value_is_refused(session, sent, values, condition, reason):
    _create_scalar_values_table(session)
    df = session.table("sv")
    before = stored(session, "sv", "*")
    sent.clear()

    with pytest.raises(ValueError, match="no rows were changed") as error:
        df.update(values(df), where=condition(df)).execute()

    assert reason in str(error.value)
    assert "F.element_at" in str(error.value)
    assert all(sql.startswith(READS_TYPES) for sql in sent)
    assert stored(session, "sv", "*") == before


def test_merge_with_risky_scalar_value_is_refused(session, sent):
    skip_without_merge()
    _create_scalar_values_table(session)
    session._execute("CREATE TABLE sv_src AS SELECT * FROM sv")
    target, source = session.table("sv"), session.table("sv_src")
    before = stored(session, "sv", "*")

    for clauses, reason in [
        (
            [
                WhenMatched(target["id"] == 2).update({"x": F.lit(5)}),
                WhenMatched((target["a"][0] == 30) & (target["m"][1] == 1)).update(
                    {"out_dbl": source["v"].cast("int") + 0}
                ),
            ],
            "rounds a fraction",
        ),
        (
            [
                WhenMatched(target["id"] == 1).update({"x": F.lit(5)}),
                WhenNotMatched((source["a"][0] == 30) & (source["m"][1] == 1)).insert(
                    {"id": source["id"] + 100, "out_dbl": source["v"] / source["n"]}
                ),
            ],
            "division by 0",
        ),
    ]:
        sent.clear()
        with pytest.raises(ValueError, match="no rows were changed") as error:
            target.merge(source, target["id"] == source["id"], clauses).execute()
        assert reason in str(error.value)
        assert all(sql.startswith(READS_TYPES) for sql in sent)
        assert stored(session, "sv", "*") == before


@pytest.mark.parametrize(
    "values, condition, col, expected",
    [
        (
            lambda t: {"out_dbl": F.floor(t["d"][0]).cast("int") + 0},
            lambda t: (t["a"][0] == 30) & (t["m"][1] == 1),
            "out_dbl",
            [(1, 2.0), (2, 3.0), (9, -1.0)],
        ),
        (
            lambda t: {"out_dbl": t["a"][0].cast("bigint") + 0},
            lambda t: (t["a"][0] == 30) & (t["m"][1] == 1),
            "out_dbl",
            [(1, 30.0), (2, 30.0), (9, -1.0)],
        ),
        (
            lambda t: {"out_dbl": F.length(F.substring(t["s"][0], 1, 2)) + 0},
            lambda t: (t["a"][0] == 30) & (t["m"][1] == 1),
            "out_dbl",
            [(1, 2.0), (2, 2.0), (9, -1.0)],
        ),
        (
            lambda t: {"out_dbl": t["a"][0] / 2},
            lambda t: (t["a"][0] == 30) & (t["m"][1] == 1),
            "out_dbl",
            [(1, 15.0), (2, 15.0), (9, -1.0)],
        ),
        (
            lambda t: {"out_dbl": t["a"][0] / F.nullif(t["n"], F.lit(0))},
            lambda t: (t["a"][0] == 30) & (t["m"][1] == 1),
            "out_dbl",
            [(1, None), (2, 15.0), (9, -1.0)],
        ),
        (
            lambda t: {"out_dbl": F.try_divide(t["a"][0], t["n"]) + 0},
            lambda t: (t["a"][0] == 30) & (t["m"][1] == 1),
            "out_dbl",
            [(1, None), (2, 15.0), (9, -1.0)],
        ),
        (
            lambda t: {
                "out_dbl": F.when(t["n"] != 0, t["a"][0] / t["n"]).otherwise(F.lit(0.0)) + 0
            },
            lambda t: (t["a"][0] == 30) & (t["m"][1] == 1),
            "out_dbl",
            [(1, 0.0), (2, 15.0), (9, -1.0)],
        ),
        (
            lambda t: {"out_dbl": t["a"][0] / t["n"]},
            lambda t: (t["n"] != 0) & (t["a"][0] == 30) & (t["m"][1] == 1),
            "out_dbl",
            [(1, -1.0), (2, 15.0), (9, -1.0)],
        ),
        (
            lambda t: {"out_bool": F.struct(t["a"][0].alias("v")) == F.struct(t["pos"].alias("v"))},
            lambda t: (t["a"][0] == 30) & (t["m"][1] == 1),
            "out_bool",
            [(1, False), (2, False), (9, False)],
        ),
    ],
    ids=[
        "floor cast",
        "int to bigint",
        "substring from 1",
        "div by constant",
        "div by nullif",
        "try_divide",
        "when-guarded div",
        "where-guarded div",
        "struct eq same fields",
    ],
)
def test_update_with_safe_scalar_alternatives_still_runs(session, values, condition, col, expected):
    _create_scalar_values_table(session)
    df = session.table("sv")
    df.update(values(df), where=condition(df)).execute()
    assert stored(session, "sv", f"id, {col}") == expected


def test_update_unaffected_scalar_controls_still_run(session, sent):
    # No lookup at all: completely unaffected.
    _create_scalar_values_table(session)
    df = session.table("sv")
    df.update({"out_dbl": df["v"].cast("int") + 0}, where=df["id"] == 1).execute()
    assert stored(session, "sv", "id, out_dbl") == [(1, 3.0), (2, -1.0), (9, -1.0)]

    # Explicit element_at() way-out: untouched.
    session._execute("DROP TABLE sv")
    _create_scalar_values_table(session)
    df = session.table("sv")
    df.update({"out_dbl": F.element_at(df["d"], 1).cast("int") + 0}, where=df["id"] == 1).execute()
    assert stored(session, "sv", "id, out_dbl") == [(1, 3.0), (2, -1.0), (9, -1.0)]

    # Standalone array-only cast in value: refused on SQLGlot >= 30.41 (where d[0] changed),
    # unchanged on SQLGlot < 30.41 (where d[0] was already d[1]).
    session._execute("DROP TABLE sv")
    _create_scalar_values_table(session)
    df = session.table("sv")
    before = stored(session, "sv", "*")
    if UNKNOWN_IS_MAP:
        sent.clear()
        with pytest.raises(ValueError, match="no rows were changed.*rounds a fraction"):
            df.update({"out_dbl": df["d"][0].cast("int") + 0}, where=df["id"] == 1).execute()
        assert all(sql.startswith(READS_TYPES) for sql in sent)
        assert stored(session, "sv", "*") == before
    else:
        df.update({"out_dbl": df["d"][0].cast("int") + 0}, where=df["id"] == 1).execute()
        assert stored(session, "sv", "id, out_dbl") == [(1, 3.0), (2, -1.0), (9, -1.0)]


def test_unsafe_sibling_values(session, sent):
    df = session.table("lists")
    values = {"x": df["a"][0] + df["m"][1], "i": F.size(F.slice(df["a"], 1, 1)) + 0}

    # Checking only x used to store 2 instead of 1 for the slice in i.
    check_stopped(session, sent, "lists", lambda: df.update(values, where=df["id"] == 1), "slice")

    _create_scalar_values_table(session)
    sv = session.table("sv")
    values = {"x": sv["a"][0] + sv["m"][1], "out_dbl": sv["v"].cast("int") + 0}
    check_stopped(
        session, sent, "sv", lambda: sv.update(values, where=sv["id"] == 1), "rounds a fraction"
    )


@pytest.mark.parametrize(
    "lookup, bracket",
    [(lambda p: p[1], True), (lambda p: F.element_at(p, 2), False)],
    ids=["bracket", "element_at"],
)
def test_lookup_in_unix_seconds(session, sent, lookup, bracket):
    run = session._conn.execute
    run("SET TimeZone = 'UTC'")
    run("CREATE TABLE times AS SELECT 1 AS id, 0 AS x, [[to_timestamp(7), to_timestamp(8)]] AS ts")
    df = session.table("times")
    value = F.size(F.filter(df["ts"], lambda p: F.unix_seconds(lookup(p)) == 8)) + 5

    before = stored(session, "times", "*")
    sent.clear()
    # Old SQLGlot parses the text of this function again and shifts a bracket twice.
    reason = (
        "needs SQLGlot 30.41"
        if bracket and not UNKNOWN_IS_MAP
        else "`unix_seconds`.*for affected stored values"
    )
    with pytest.raises(ValueError, match=f"no rows were changed.*{reason}"):
        df.update({"x": value}).execute()
    assert all(sql.startswith(READS_TYPES) for sql in sent)
    assert stored(session, "times", "*") == before


@pytest.mark.parametrize(
    "condition, ids",
    [
        (lambda t: F.size(F.split(t["txt"], r"\s+")) == 2, [1, 2]),
        (lambda t: F.size(F.split(t["txt"], r"\S+")) == 3, [1, 2]),
        (lambda t: F.size(F.split(t["txt"], r"[\s,]+")) == 2, [1, 2, 4]),
        (lambda t: F.size(F.split(t["txt"], r"[^\s]+")) == 3, [1, 2]),
        (lambda t: F.size(F.split(t["txt"], r"\s*,\s*")) == 2, [4]),
        (lambda t: F.size(F.regexp_extract_all(t["txt"], F.lit(r"\s+"), 0)) == 1, [1, 2]),
        (lambda t: F.size(F.regexp_extract_all(t["txt"], F.lit(r"\S+"), 0)) == 2, [1, 2]),
    ],
    ids=[
        "split \\s+",
        "split \\S+",
        "split [\\s,]+",
        "split [^\\s]+",
        "split \\s*,\\s*",
        "extract_all \\s+",
        "extract_all \\S+",
    ],
)
def test_whitespace_patterns_match_spark(session, condition, ids):
    session._execute("CREATE TABLE ws (id INT, x INT, a INT[], m MAP(INT, INT), txt VARCHAR)")
    for row in [
        (1, 0, [30], 5, "a b"),
        (2, 0, [30], 5, "a\x0bb"),
        (3, 0, [30], 5, "a\u00a0b"),
        (4, 0, [30], 5, "a,b"),
        (9, 0, [7], 9, "a b"),
    ]:
        session._cur.execute("INSERT INTO ws VALUES (?, ?, ?, MAP([1], [?]), ?)", row)

    check(session, "ws", lambda t: ((t["a"][0] == 30) & (t["m"][1] == 5)) & condition(t), ids)


@pytest.mark.parametrize("pattern", [r"[\S,]+", r"[a\S]+"])
def test_unrewritable_whitespace_pattern_is_refused(session, sent, pattern):
    session._execute("CREATE TABLE ws (id INT, x INT, a INT[], m MAP(INT, INT), txt VARCHAR)")
    session._cur.execute(
        "INSERT INTO ws VALUES (?, ?, ?, MAP([1], [?]), ?)", (1, 0, [30], 5, "a\x0bb")
    )
    changing = lambda t: (t["a"][0] == 30) & (t["m"][1] == 5)
    check_refused(
        session,
        sent,
        "ws",
        lambda t: changing(t) & (F.size(F.split(t["txt"], pattern)) == 2),
        "whitespace characters",
    )
    # Without a changed lookup, the statement stays unchanged and still runs.
    unchanged = lambda t: (F.element_at(t["a"], 1) == 30) & (F.size(F.split(t["txt"], r"\s+")) == 2)
    check(session, "ws", unchanged, [])


@pytest.mark.parametrize(
    "condition, reason",
    [
        (lambda t: F.size(F.split(t["txt"], "(?m)^b")) == 2, "flags"),
        (lambda t: F.size(F.split(t["txt"], "(?m:^b)")) == 2, "flags"),
        (lambda t: F.size(F.split(t["txt"], r"(?x)\s+")) == 2, "flags"),
        (lambda t: F.size(F.split(t["txt"], "(?x)[ ,]")) == 2, "flags"),
        (lambda t: F.size(F.split(t["txt"], r"(?U)\w+")) == 2, "flags"),
        (lambda t: F.size(F.split(t["txt"], "(?d)^b")) == 2, "flags"),
        (lambda t: F.size(F.regexp_extract_all(t["txt"], F.lit("(?m)^b"), 0)) == 1, "flags"),
        (lambda t: F.size(F.regexp_extract_all(t["txt"], F.lit(r"(?U)\w+"), 0)) == 2, "flags"),
        (lambda t: F.size(F.regexp_extract_all(t["txt"], F.lit(r"\s*"), 0)) == 4, "empty text"),
        (lambda t: F.size(F.regexp_extract_all(t["txt"], F.lit("a*"), 0)) == 4, "empty text"),
        (lambda t: F.size(F.regexp_extract_all(t["txt"], F.lit("a?"), 0)) == 4, "empty text"),
        (lambda t: F.size(F.regexp_extract_all(t["txt"], F.lit("(?:)"), 0)) == 4, "empty text"),
        (lambda t: F.size(F.regexp_extract_all(t["txt"], F.lit(""), 0)) == 4, "empty text"),
    ],
    ids=[
        "split (?m)^b",
        "split (?m:^b)",
        "split (?x)\\s+",
        "split (?x)[ ,]",
        "split (?U)\\w+",
        "split (?d)^b",
        "extract (?m)^b",
        "extract (?U)\\w+",
        "extract \\s* emoji",
        "extract a* emoji",
        "extract a? emoji",
        "extract (?:) emoji",
        "extract empty emoji",
    ],
)
def test_expanded_regex_patterns_are_refused(session, sent, condition, reason):
    session._execute("CREATE TABLE rx (id INT, x INT, a INT[], m MAP(INT, INT), txt VARCHAR)")
    session._cur.execute(
        "INSERT INTO rx VALUES (?, ?, ?, MAP([1], [?]), ?)", (1, 0, [30], 5, "a\U0001f600b")
    )
    changing = lambda t: (t["a"][0] == 30) & (t["m"][1] == 5)
    check_refused(session, sent, "rx", lambda t: changing(t) & condition(t), reason)


def test_expanded_regex_safe_controls_still_run(session):
    session._execute("CREATE TABLE rx (id INT, x INT, a INT[], m MAP(INT, INT), txt VARCHAR)")
    for row in [
        (1, 0, [30], 5, "a\U0001f600b"),
        (2, 0, [30], 5, "123"),
        (9, 0, [7], 9, "a\U0001f600b"),
    ]:
        session._cur.execute("INSERT INTO rx VALUES (?, ?, ?, MAP([1], [?]), ?)", row)
    changing = lambda t: (t["a"][0] == 30) & (t["m"][1] == 5)
    check(
        session,
        "rx",
        lambda t: changing(t) & (F.size(F.regexp_extract_all(t["txt"], F.lit("[a-z]+"), 0)) == 2),
        [1],
    )
    check(
        session,
        "rx",
        lambda t: changing(t) & (F.size(F.regexp_extract_all(F.lit("abc"), F.lit("a*"), 0)) == 4),
        [1, 2],
    )
    check(
        session,
        "rx",
        lambda t: changing(t) & (F.size(F.regexp_extract_all(t["txt"], F.lit("(?-m:^b)"), 0)) == 0),
        [1, 2],
    )


def _create_dest_type_table(session):
    session._execute(
        "CREATE TABLE dt ("
        "id INT, x INT, n INT, sm SMALLINT, bg BIGINT, out_dbl DOUBLE, txt VARCHAR, "
        "a INT[], d DOUBLE[], s_num VARCHAR[], v DOUBLE, m MAP(INT, INT))"
    )
    for row in [
        (1, 0, 0, 0, 0, -1.0, "init", [30, 10], [2.7, -2.7], ["1_000", "0x10"], 2.7, 1),
        (2, 0, 0, 0, 0, -1.0, "init", [30, 20], [-2.7, 3.0], ["0x10", "42"], 3.0, 1),
        (9, 0, 0, 0, 0, -1.0, "init", [7, 1], [700.2, 1.0], ["42", "7"], 700.2, 2),
    ]:
        session._cur.execute(
            "INSERT INTO dt VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, MAP([1], [?]))", row
        )


RISKY_IMPLICIT_DESTINATIONS = {
    "div into INT": (
        lambda t: {"n": t["a"][0] / 4 + t["m"][1] - 1},
        lambda t: t["id"] == 1,
        "rounds a fraction",
    ),
    "negative div into INT": (
        lambda t: {"n": (-t["a"][0]) / 4 + t["m"][1] - 1},
        lambda t: t["id"] == 1,
        "rounds a fraction",
    ),
    "double lookup into INT": (
        lambda t: {"n": t["d"][0] + t["m"][1] - 1},
        lambda t: t["id"] == 1,
        "rounds a fraction",
    ),
    "negative double lookup into INT": (
        lambda t: {"n": t["d"][1] + t["m"][1] - 1},
        lambda t: t["id"] == 1,
        "rounds a fraction",
    ),
    "literal 2.7 into INT with changed predicate": (
        lambda t: {"n": F.lit(2.7)},
        lambda t: (t["a"][0] == 30) & (t["m"][1] == 1),
        "rounds a fraction",
    ),
    "literal -2.7 into INT with changed predicate": (
        lambda t: {"n": F.lit(-2.7)},
        lambda t: (t["a"][0] == 30) & (t["m"][1] == 1),
        "rounds a fraction",
    ),
    "div into SMALLINT": (
        lambda t: {"sm": t["a"][0] / 4},
        lambda t: (t["a"][0] == 30) & (t["m"][1] == 1),
        "rounds a fraction",
    ),
    "div into BIGINT": (
        lambda t: {"bg": t["a"][0] / 4},
        lambda t: (t["a"][0] == 30) & (t["m"][1] == 1),
        "rounds a fraction",
    ),
    "double lookup into VARCHAR": (
        lambda t: {"txt": t["d"][0]},
        lambda t: (t["a"][0] == 30) & (t["m"][1] == 1),
        "look different as text",
    ),
    "literal 1e10 into VARCHAR with changed predicate": (
        lambda t: {"txt": F.lit(1e10)},
        lambda t: (t["a"][0] == 30) & (t["m"][1] == 1),
        "look different as text",
    ),
    "text 1_000 into INT": (
        lambda t: {"n": t["s_num"][0]},
        lambda t: (t["a"][0] == 30) & (t["m"][1] == 1),
        "rounds a fraction",
    ),
    "text 1_000 into DOUBLE": (
        lambda t: {"out_dbl": t["s_num"][0]},
        lambda t: (t["a"][0] == 30) & (t["m"][1] == 1),
        "1_000",
    ),
    "explicit cast text 1_000 to DOUBLE": (
        lambda t: {"out_dbl": t["s_num"][0].cast("double") + 0},
        lambda t: (t["a"][0] == 30) & (t["m"][1] == 1),
        "1_000",
    ),
    "multiple assignments with one risky destination": (
        lambda t: {"x": t["a"][0] + t["m"][1], "n": t["v"]},
        lambda t: (t["a"][0] == 30) & (t["m"][1] == 1),
        "rounds a fraction",
    ),
    "known fraction alongside an unknown lookup": (
        lambda t: {"n": t["v"], "x": SAME(t["a"])[0]},
        lambda t: (t["a"][0] == 30) & (t["m"][1] == 1),
        "rounds a fraction",
    ),
    "unknown UDF return into INT": (
        lambda t: {"n": SAME(t["d"][0])},
        lambda t: (t["a"][0] == 30) & (t["m"][1] == 1),
        "`same`",
    ),
}


@pytest.mark.parametrize(
    "values, condition, reason",
    RISKY_IMPLICIT_DESTINATIONS.values(),
    ids=RISKY_IMPLICIT_DESTINATIONS,
)
def test_update_implicit_destination_conversion_is_refused(
    session, sent, values, condition, reason
):
    _create_dest_type_table(session)
    df = session.table("dt")
    before = stored(session, "dt", "*")
    sent.clear()

    with pytest.raises(ValueError, match="no rows were changed") as error:
        df.update(values(df), where=condition(df)).execute()

    assert reason in str(error.value)
    assert "F.element_at" in str(error.value)
    assert all(sql.startswith(READS_TYPES) for sql in sent)
    assert stored(session, "dt", "*") == before


def test_update_implicit_destination_with_stale_table_type_is_refused(session, sent):
    session._execute("CREATE TABLE stale_dt (id INT, n DOUBLE, a INT[], m MAP(INT, INT))")
    session._cur.execute("INSERT INTO stale_dt VALUES (1, 0.0, [30], MAP([1], [1]))")
    df = session.table("stale_dt")  # sees n as DOUBLE
    # Recreate table with n as INT before running UPDATE.
    session._execute("CREATE OR REPLACE TABLE stale_dt (id INT, n INT, a INT[], m MAP(INT, INT))")
    session._cur.execute("INSERT INTO stale_dt VALUES (1, 0, [30], MAP([1], [1]))")
    before = stored(session, "stale_dt", "*")
    sent.clear()

    with pytest.raises(ValueError, match="no rows were changed.*rounds a fraction"):
        df.update({"n": df["a"][0] / 4}, where=(df["a"][0] == 30) & (df["m"][1] == 1)).execute()

    assert all(sql.startswith(READS_TYPES) for sql in sent)
    assert stored(session, "stale_dt", "*") == before


def test_merge_implicit_destination_conversion_is_refused(session, sent):
    skip_without_merge()
    _create_dest_type_table(session)
    session._execute("CREATE TABLE dt_src AS SELECT * FROM dt")
    target, source = session.table("dt"), session.table("dt_src")
    before = stored(session, "dt", "*")
    changing = (target["a"][0] == 30) & (target["m"][1] == 1)

    for clauses, src_df, reason in [
        (
            [
                WhenMatched(target["id"] == 2).update({"x": F.lit(5)}),
                WhenMatched(changing).update({"n": source["a"][0] / 4}),
            ],
            source,
            "rounds a fraction",
        ),
        (
            [WhenMatched().update({"n": F.col("val")})],
            source.select("id", (source["a"][0] / 4 + source["m"][1] - 1).alias("val")),
            "rounds a fraction",
        ),
        (
            [
                WhenMatched(target["id"] == 1).update({"x": F.lit(5)}),
                WhenNotMatched((source["a"][0] == 30) & (source["m"][1] == 1)).insert(
                    {"id": source["id"] + 100, "n": source["a"][0] / 4}
                ),
            ],
            source,
            "rounds a fraction",
        ),
        (
            [WhenMatched(changing).update_all()],
            source.select(
                "id",
                "x",
                (source["a"][0] / 4).alias("n"),
                "sm",
                "bg",
                "out_dbl",
                "txt",
                "a",
                "d",
                "s_num",
                "v",
                "m",
            ),
            "rounds a fraction",
        ),
        (
            [WhenNotMatched((source["a"][0] == 30) & (source["m"][1] == 1)).insert_all()],
            source.select(
                (source["id"] + 100).alias("id"),
                "x",
                (source["a"][0] / 4).alias("n"),
                "sm",
                "bg",
                "out_dbl",
                "txt",
                "a",
                "d",
                "s_num",
                "v",
                "m",
            ),
            "rounds a fraction",
        ),
    ]:
        sent.clear()
        with pytest.raises(ValueError, match="no rows were changed") as error:
            target.merge(src_df, target["id"] == src_df["id"], clauses).execute()
        assert reason in str(error.value)
        assert all(sql.startswith(READS_TYPES) for sql in sent)
        assert stored(session, "dt", "*") == before


def test_update_safe_destination_conversions_still_run(session, sent):
    _create_dest_type_table(session)
    df = session.table("dt")
    changing = (df["a"][0] == 30) & (df["m"][1] == 1)

    # Provably whole floor(a[0] / 4) + 0 into INT stores 7 (matching Spark).
    df.update({"n": F.floor(df["a"][0] / 4) + 0}, where=changing).execute()
    assert stored(session, "dt", "id, n") == [(1, 7), (2, 7), (9, 0)]

    # Widening INT -> BIGINT and INT literal -> INT stay allowed.
    df.update({"bg": df["a"][0], "n": F.lit(2)}, where=changing).execute()
    assert stored(session, "dt", "id, bg, n") == [(1, 30, 2), (2, 30, 2), (9, 0, 0)]

    # The implicit DOUBLE-to-INT cast in a sibling previously rounded 2.7 up to 3.
    check_stopped(
        session,
        sent,
        "dt",
        lambda: df.update({"x": df["a"][0] + df["m"][1], "n": df["v"]}, where=df["id"] == 1),
        "rounds a fraction",
    )
    df.update({"n": df["v"]}, where=df["id"] == 1).execute()
    assert stored(session, "dt", "id,x,n") == [(1, 0, 3), (2, 0, 2), (9, 0, 0)]

    # Narrowing overflow raises a database conversion error (0 rows changed), matching Spark INSERT.
    before = stored(session, "dt", "*")
    with pytest.raises(duckdb.ConversionException):
        df.update({"sm": F.lit(100000)}, where=changing).execute()
    assert stored(session, "dt", "*") == before


def test_merge_safe_aliased_floor_destination_still_runs(session):
    _create_dest_type_table(session)
    df = session.table("dt")
    changing = (df["a"][0] == 30) & (df["m"][1] == 1)

    # An aliased whole-number expression like bare F.floor(...) is not falsely refused.
    assert df.update({"n": F.floor(df["a"][0] / 4)}, where=changing).expression is not None

    skip_without_merge()
    session._execute("CREATE TABLE dt_src_safe AS SELECT * FROM dt")
    target, source = session.table("dt"), session.table("dt_src_safe")
    target.merge(
        source,
        target["id"] == source["id"],
        [WhenMatched(changing).update({"n": F.floor(source["a"][0] / 4)})],
    ).execute()
    assert stored(session, "dt", "id, n") == [(1, 7), (2, 7), (9, 0)]


def test_stored_lambda_implicit_destination_conversions(session, sent):
    _create_dest_type_table(session)
    df = session.table("dt")
    before = stored(session, "dt", "*")

    for vals, reason in [
        ({"n": F.transform(df["a"], lambda v: v / 4)[0]}, "rounds a fraction"),
        ({"a": F.transform(df["a"], lambda v: v / 4)}, "rounds a fraction"),
        ({"txt": F.transform(df["d"], lambda d: d * 1e10)[0]}, "look different as text"),
    ]:
        sent.clear()
        with pytest.raises(ValueError, match="no rows were changed") as error:
            df.update(vals, where=df["id"] == 1).execute()
        assert reason in str(error.value)
        assert all(sql.startswith(READS_TYPES) for sql in sent)
        assert stored(session, "dt", "*") == before

    # Safe whole-number stored lambdas into INT still run and match Spark.
    df.update(
        {"n": F.transform(df["a"], lambda a: F.floor(a / 4).cast("int"))[0]},
        where=df["id"] == 1,
    ).execute()
    df.update(
        {"n": F.transform(df["a"], lambda v: v * 2)[0]},
        where=df["id"] == 2,
    ).execute()
    assert stored(session, "dt", "id, n") == [(1, 7), (2, 60), (9, 0)]


def _create_fn_policy_table(session):
    session._execute("CREATE OR REPLACE MACRO my_udf(v) AS v + 1")
    session._execute(
        "CREATE OR REPLACE TABLE fn_t ("
        "id INT, x INT, a INT[], m MAP(INT, INT), k DOUBLE, v DOUBLE, v2 DOUBLE, "
        "dec DECIMAL(10, 2), s VARCHAR, dt DATE, d1 DATE, d2 DATE)"
    )
    session._cur.executemany(
        "INSERT INTO fn_t VALUES (?, ?, ?, MAP([1], [?]), ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (1, 0, [30], 1, 0.0, 2.5, 1.005, 5.75, "ab", "2024-01-07", "2024-01-15", "2024-02-10"),
            (2, 0, [30], 1, 2.0, 3.0, 2.0, 6.25, "cd", "2024-01-08", "2024-01-01", "2024-03-01"),
            (9, 0, [7], 2, 0.0, 2.5, 1.005, 1.00, "zz", "2024-01-07", "2024-01-15", "2024-02-10"),
        ],
    )


UNVERIFIED_DUCK_CONDITIONS = {
    "ln(0)": (lambda t: F.ln(t["k"]).isNotNull(), "ln"),
    "log(0)": (lambda t: F.log(t["k"]).isNotNull(), "ln"),
    "log(2, k)": (lambda t: F.log(2.0, t["k"]).isNotNull(), "log"),
    "log2(0)": (lambda t: F.log2(t["k"]).isNotNull(), "log"),
    "log10(0)": (lambda t: F.log10(t["k"]).isNotNull(), "log"),
    "dayofweek": (lambda t: F.dayofweek(t["dt"]) > 1, "dayofweek"),
    "months_between": (lambda t: F.months_between(t["d2"], t["d1"]) < 1, "months_between"),
    "rint(2.5)": (lambda t: F.rint(t["v"]) == 3, "`rint`"),
    "round(1.005, 2)": (lambda t: F.round(t["v2"], 2) == 1.0, "`round`"),
    "typeof": (lambda t: F.typeof(t["id"]) != "int", "typeof"),
    "hash": (lambda t: F.hash(t["id"]) != 0, "hash"),
    "custom UDF SQL": (lambda t: F.expr("my_udf(id) > 0"), "my_udf"),
    "custom UDF cast": (lambda t: F.expr("CAST(same(m) AS map<int,int>)[1] = 1"), "same"),
    "nested unverified": (lambda t: F.abs(F.ln(t["k"])).isNotNull(), "ln"),
    "SQL text ln": (lambda t: F.expr("ln(k) + 1 IS NOT NULL"), "ln"),
    "signum(NaN)": (lambda t: F.signum(t["v"]) == 0, "sign"),
    "overlay": (lambda t: F.overlay(t["s"], F.lit("XY"), F.lit(2), F.lit(-1)) == "aXY", "overlay"),
    "format_string": (lambda t: F.format_string("%s!", t["s"]) == "ab!", "format_string"),
    "locate(pos=0)": (lambda t: F.locate("a", t["s"], 0) == 1, "locate"),
    "date_format(SSS)": (lambda t: F.date_format(t["dt"], "SSS") == "000", "date_format"),
    "to_date(fmt)": (lambda t: F.to_date(t["s"], "dd-MM-yyyy").isNotNull(), "to_date"),
    "to_timestamp(fmt)": (
        lambda t: F.to_timestamp(t["s"], "yyyy-MM-dd").isNotNull(),
        "to_timestamp",
    ),
    "unix_timestamp": (
        lambda t: F.unix_timestamp(F.lit("5.1.2024"), "d.M.yyyy") > t["id"],
        "unix_timestamp",
    ),
    "date_trunc": (lambda t: F.date_trunc("week", t["dt"]) == t["dt"], "date_trunc"),
    "get_json_object": (lambda t: F.get_json_object(t["s"], "$.a").isNull(), "get_json_object"),
    "trim(nbsp)": (lambda t: F.trim(t["s"]) == "ab", "trim"),
    "upper(eszett)": (lambda t: F.upper(t["s"]) == "SS", "upper"),
    "upper(non-ascii)": (lambda t: F.upper(t["s"]) == "É", "upper"),
    "lower(turkish-I)": (lambda t: F.lower(t["s"]) == "i", "lower"),
    "extract(second)": (
        lambda t: F.expr("EXTRACT(SECOND FROM CAST('2024-01-05 14:05:09.5' AS TIMESTAMP)) = 9"),
        "extract(second)",
    ),
    "year(string)": (lambda t: F.expr("year(s) = 2024"), "is a date there"),
    "date_add(string)": (lambda t: F.expr("date_add(s, 1) > dt"), "date_add"),
}


@pytest.mark.parametrize(
    "condition, reason",
    UNVERIFIED_DUCK_CONDITIONS.values(),
    ids=UNVERIFIED_DUCK_CONDITIONS,
)
def test_unverified_function_in_affected_write_condition_is_refused(
    session, sent, condition, reason
):
    _create_fn_policy_table(session)
    changing = lambda t: (t["a"][0] == 30) & (t["m"][1] == 1)
    check_refused(session, sent, "fn_t", lambda t: changing(t) & condition(t), reason)


def test_unverified_function_in_merge_source_is_refused(session, sent):
    skip_without_merge()
    _create_fn_policy_table(session)
    session._execute("CREATE TABLE fn_src AS SELECT * FROM fn_t")
    target, src = session.table("fn_t"), session.table("fn_src")
    before = stored(session, "fn_t", "*")
    filtered_src = src.where((src["a"][0] == 30) & (src["m"][1] == 1) & F.ln(src["k"]).isNotNull())
    sent.clear()
    with pytest.raises(ValueError, match="no rows were changed.*ln"):
        target.merge(
            filtered_src,
            target["id"] == filtered_src["id"],
            [WhenMatched().update({"x": F.lit(5)})],
        ).execute()
    assert all(sql.startswith(READS_TYPES) for sql in sent)
    assert stored(session, "fn_t", "*") == before


def test_verified_controls_and_unaffected_writes_still_run(session):
    _create_fn_policy_table(session)
    changing = lambda t: (t["a"][0] == 30) & (t["m"][1] == 1)

    # Known-safe verified controls in affected writes still run and match Spark.
    for cond, expected in [
        (lambda t: F.abs(t["v"]) > 2.6, [2]),
        (lambda t: F.floor(t["v"]) == 2, [1]),
        (lambda t: F.round(t["v"]) == 3, [1, 2]),
        (lambda t: F.round(t["dec"], 1) == 5.8, [1]),
        (lambda t: F.upper(t["s"]) == "AB", [1]),
        (lambda t: F.instr(t["s"], "a") == 1, [1]),
        (lambda t: F.ascii(t["s"]) == ord("a"), [1]),
        (lambda t: F.year(t["dt"]) == 2024, [1, 2]),
        (lambda t: F.day(t["dt"]) == 7, [1]),
    ]:
        _create_fn_policy_table(session)
        check(session, "fn_t", lambda t, c=cond: changing(t) & c(t), expected)

    # Reads (SELECT) and unaffected writes (no lookup / element_at) still allow unverified functions.
    _create_fn_policy_table(session)
    df = session.table("fn_t")
    assert df.where((df["k"] > 0) & F.ln(df["k"]).isNotNull()).select("id").collect() == [(2,)]
    assert df.where(F.typeof(df["id"]).isNotNull()).select("id").orderBy("id").collect() == [
        (1,),
        (2,),
        (9,),
    ]
    df.update({"x": F.lit(5)}, where=(df["id"] == 1) & (F.rint(df["v"]) == 3)).execute()
    df.update(
        {"x": F.lit(7)},
        where=(F.element_at(df["a"], 1) == 30) & (F.round(df["v2"], 2) == 1.0),
    ).execute()
    assert stored(session, "fn_t") == [(1, 7), (2, 0), (9, 0)]


def test_stored_lambda_with_unverified_condition_is_refused(session, sent):
    _create_fn_policy_table(session)
    df = session.table("fn_t")
    before = stored(session, "fn_t", "*")
    sent.clear()
    with pytest.raises(ValueError, match="no rows were changed.*ln"):
        df.update(
            {"x": F.size(F.filter(df["a"], lambda v: v > 10)) + 0},
            where=F.ln(df["k"]).isNotNull(),
        )
    assert all(sql.startswith(READS_TYPES) for sql in sent)
    assert stored(session, "fn_t", "*") == before


def _create_review_duck_table(session):
    session._execute(
        "CREATE OR REPLACE TABLE rev_t ("
        "id INT, x INT, out_n INT, out_d DOUBLE, out_s VARCHAR, "
        "a INT[], m MAP(INT, INT), v DOUBLE, f FLOAT, dec DECIMAL(10, 2), "
        "n INT, s VARCHAR, s2 VARCHAR, d1 DATE, d2 DATE)"
    )
    session._cur.executemany(
        "INSERT INTO rev_t VALUES (?, ?, ?, ?, ?, ?, MAP([1], [?]), ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (
                1,
                0,
                0,
                0.0,
                "",
                [30, 10],
                1,
                float("nan"),
                0.1,
                0.1,
                3,
                "a_b",
                "a_b",
                "2024-01-31",
                "2024-02-01",
            ),
            (
                2,
                0,
                0,
                0.0,
                "",
                [30, 10],
                1,
                5.5,
                0.5,
                0.5,
                4,
                "axb",
                "a%b",
                "2024-01-05",
                "2024-03-09",
            ),
            (
                3,
                0,
                0,
                0.0,
                "",
                [7, 10],
                2,
                float("nan"),
                0.1,
                0.1,
                3,
                "a_b",
                "a_b",
                "2024-01-31",
                "2024-02-01",
            ),
        ],
    )


def test_review_duckdb_floor_ceil_nan_matches_spark(session):
    """Spark returns 0 for floor(NaN) and ceil(NaN) with ANSI off and on."""
    changing = lambda t: (t["a"][0] == 30) & (t["m"][1] == 1)

    for cond, expected_deleted in [
        (lambda t: F.floor(t["v"]) > 2, [2]),
        (lambda t: F.floor(t["v"]) == 0, [1]),
        (lambda t: F.ceil(t["v"]) >= 3, [2]),
        (lambda t: F.ceil(t["v"]) == 0, [1]),
    ]:
        _create_review_duck_table(session)
        df = session.table("rev_t")
        df.delete(changing(df) & cond(df)).execute()
        remaining = [row[0] for row in stored(session, "rev_t", "id")]
        assert remaining == [i for i in (1, 2, 3) if i not in expected_deleted]

    # Stored floor(NaN) / ceil(NaN) into both DOUBLE and INT must store 0 (and keep row 3 untouched).
    _create_review_duck_table(session)
    df = session.table("rev_t")
    df.update(
        {"out_n": F.floor(df["v"]) + 0, "out_d": F.ceil(df["v"]) + 0},
        where=changing(df),
    ).execute()
    assert stored(session, "rev_t", "id, out_n, out_d") == [
        (1, 0, 0.0),
        (2, 5, 6.0),
        (3, 0, 0.0),
    ]


def test_review_duckdb_python_float_literals_match_spark(session, sent):
    """Python float literals are DOUBLE in Spark, not SQL DECIMAL."""
    changing = lambda t: (t["a"][0] == 30) & (t["m"][1] == 1)

    for cond in [
        lambda t: t["n"] * 0.1 == 0.3,
        lambda t: t["f"] == 0.1,
        lambda t: t["f"].isin(0.1, 0.2),
        lambda t: t["f"] == -0.1,
    ]:
        _create_review_duck_table(session)
        df = session.table("rev_t")
        df.delete(changing(df) & cond(df)).execute()
        assert stored(session, "rev_t", "id") == [(1,), (2,), (3,)]

    # SQL decimal literals or DECIMAL columns compared against FLOAT must still be refused before DML.
    for cond in [
        lambda t: F.expr("f = 0.1"),
        lambda t: F.expr("f IN (0.1, 0.2)"),
        lambda t: t["f"] == t["dec"],
    ]:
        _create_review_duck_table(session)
        df = session.table("rev_t")
        before = stored(session, "rev_t", "id, out_n, out_d, out_s")
        sent.clear()
        with pytest.raises(ValueError, match="no rows were changed.*`float`"):
            df.delete(changing(df) & cond(df)).execute()
        assert all(sql.startswith(READS_TYPES) for sql in sent)
        assert stored(session, "rev_t", "id, out_n, out_d, out_s") == before


def test_review_duckdb_confirmed_stored_values_refused_before_dml(session, sent):
    """Confirmed Spark-differing functions in stored values must refuse before any write."""
    changing = lambda t: (t["a"][0] == 30) & (t["m"][1] == 1)
    cases = [
        ({"out_d": lambda t: F.ln(t["v"]) + 0}, "`ln`"),
        ({"out_d": lambda t: F.months_between(t["d2"], t["d1"]) + 0}, "`months_between`"),
        ({"out_s": lambda t: F.call_function("dayname", t["d1"])}, "`dayname`"),
        ({"out_s": lambda t: F.upper(t["s"])}, "`upper`"),
        ({"out_s": lambda t: F.lower(t["s"])}, "`lower`"),
        ({"out_s": lambda t: F.trim(t["s"])}, "`trim`"),
        ({"out_n": lambda t: F.bit_count(t["n"])}, "`bit_count`"),
        ({"out_s": lambda t: F.typeof(t["n"])}, "`typeof`"),
        ({"out_s": lambda t: F.date_format(t["d1"], "SSS")}, "`date_format`"),
    ]
    for assign_spec, expected_reason in cases:
        _create_review_duck_table(session)
        df = session.table("rev_t")
        before = stored(session, "rev_t", "id, out_n, out_d, out_s")
        sent.clear()
        with pytest.raises(ValueError, match="no rows were changed") as error:
            df.update({k: fn(df) for k, fn in assign_spec.items()}, where=changing(df)).execute()
        assert expected_reason in str(error.value)
        assert all(sql.startswith(READS_TYPES) for sql in sent)
        assert stored(session, "rev_t", "id, out_n, out_d, out_s") == before

    if HAS_MERGE:
        _create_review_duck_table(session)
        session._execute("CREATE TABLE rev_src AS SELECT * FROM rev_t")
        target, src = session.table("rev_t"), session.table("rev_src")
        before = stored(session, "rev_t", "id, out_d")
        for clauses in [
            [WhenMatched(changing(src)).update({"out_d": F.ln(src["v"]) + 0})],
            [
                WhenNotMatched(changing(src)).insert(
                    {"id": src["id"] + 100, "out_d": F.ln(src["v"]) + 0}
                )
            ],
        ]:
            sent.clear()
            with pytest.raises(ValueError, match="no rows were changed.*`ln`"):
                target.merge(src, target["id"] == src["id"], clauses).execute()
            assert all(sql.startswith(READS_TYPES) for sql in sent)
            assert stored(session, "rev_t", "id, out_d") == before


def test_review_duckdb_like_datediff_dates_and_error_formatting(session, sent):
    changing = lambda t: (t["a"][0] == 30) & (t["m"][1] == 1)

    # Escaped LIKE/ILIKE, column LIKE, scaled floor/ceil, and boundary-counting datediff units refused.
    for cond, reason in [
        (lambda t: ~t["s"].like("a\\_b"), "escape"),
        (lambda t: ~t["s"].like("a\\%b"), "escape"),
        (lambda t: t["s"].ilike("a\\_b"), "escape"),
        (lambda t: t["s"].like(t["s2"]), "escape"),
        (lambda t: F.expr("datediff(month, d1, d2) > 0"), "datediff"),
        (lambda t: F.expr("datediff(quarter, d1, d2) > 0"), "datediff"),
        (lambda t: F.expr("datediff(year, d1, d2) > 0"), "datediff"),
        (lambda t: F.expr("floor(v, 1) > 2"), "scale"),
        (lambda t: F.expr("ceil(v, 1) > 2"), "scale"),
    ]:
        _create_review_duck_table(session)
        df = session.table("rev_t")
        before = stored(session, "rev_t", "id, out_n, out_d, out_s")
        sent.clear()
        with pytest.raises(ValueError, match="no rows were changed") as error:
            df.delete(changing(df) & cond(df)).execute()
        assert reason in str(error.value)
        assert all(sql.startswith(READS_TYPES) for sql in sent)
        assert stored(session, "rev_t", "id, out_n, out_d, out_s") == before

    # Safe LIKE, Python datetime.date literals, SQL date_add(d, 3), and verified datediff units run.
    for cond, expected_deleted in [
        (lambda t: t["s"].like("a%"), [1, 2]),
        (lambda t: t["d1"] == F.lit(datetime.date(2024, 1, 31)), [1]),
        (lambda t: t["d1"] >= F.lit(datetime.date(2024, 1, 31)), [1]),
        (lambda t: t["d1"].isin(datetime.date(2024, 1, 31)), [1]),
        (lambda t: F.expr("date_add(d1, 3) > d2"), [1]),
        (lambda t: F.expr("datediff(day, d1, d2) > 10"), [2]),
        (lambda t: F.expr("datediff(week, d1, d2) > 1"), [2]),
    ]:
        _create_review_duck_table(session)
        df = session.table("rev_t")
        df.delete(changing(df) & cond(df)).execute()
        remaining = [row[0] for row in stored(session, "rev_t", "id")]
        assert remaining == [i for i in (1, 2, 3) if i not in expected_deleted]

    # Capitalized "Storing ..." and no internal generated `t<digits>.` MERGE source alias in errors.
    _create_review_duck_table(session)
    df = session.table("rev_t")
    with pytest.raises(ValueError) as error:
        df.update({"out_n": F.lit(2.7)}, where=changing(df)).execute()
    assert "no rows were changed. Storing " in str(error.value)
    assert not re.search(r"\bt\d{6,}\.", str(error.value))

    if HAS_MERGE:
        session._execute("CREATE TABLE rev_src_err AS SELECT * FROM rev_t")
        target, src = session.table("rev_t"), session.table("rev_src_err")
        filtered = src.select("id", "a", "m", "d1", "v")
        with pytest.raises(ValueError) as error:
            target.merge(
                filtered,
                target["id"] == filtered["id"],
                [WhenMatched(changing(filtered)).update({"out_d": F.ln(filtered["v"])})],
            ).execute()
        assert not re.search(r"\bt\d{6,}\.", str(error.value))
        assert not re.search(r"\br[0-9a-f]{32}\.", str(error.value))


def test_stored_lambda_confirmed_unsafe_functions_refused_before_dml(session, sent):
    """Confirmed Spark-differing functions inside stored lambdas must refuse before DML."""
    session._execute(
        "CREATE OR REPLACE TABLE lam_val ("
        "id INT, out_d DOUBLE, out_s VARCHAR, a INT[], v DOUBLE[], s_arr VARCHAR[], m MAP(INT, INT))"
    )
    session._cur.executemany(
        "INSERT INTO lam_val VALUES (?, ?, ?, ?, ?, ?, MAP([1], [?]))",
        [
            (1, 0.0, "", [30, 10], [0.0, 1.0], ["ß", "a"], 1),
            (2, 0.0, "", [30, 10], [1.0, 2.0], ["ab", "cd"], 1),
            (3, 0.0, "", [7, 10], [0.0, 1.0], ["ß", "a"], 2),
        ],
    )
    df = session.table("lam_val")
    changing = (df["a"][0] == 30) & (df["m"][1] == 1)
    before = stored(session, "lam_val", "id, out_d, out_s")

    for vals, reason in [
        ({"out_d": F.transform(df["v"], lambda x: F.ln(x))[0]}, "`ln`"),
        ({"out_d": F.transform(df["a"], lambda y: F.ln(y - 30))[0]}, "`ln`"),
        ({"out_s": F.transform(df["s_arr"], lambda y: F.upper(y))[0]}, "`upper`"),
    ]:
        sent.clear()
        with pytest.raises(ValueError, match="no rows were changed") as error:
            df.update(vals, where=changing).execute()
        assert reason in str(error.value)
        assert all(sql.startswith(READS_TYPES) for sql in sent)
        assert stored(session, "lam_val", "id, out_d, out_s") == before

    # Safe stored lambda with floor(NaN) matches Spark (returns 0 for NaN, keeps row 3 untouched).
    session._execute(
        "CREATE OR REPLACE TABLE lam_nan ("
        "id INT, out_d DOUBLE, a INT[], v DOUBLE[], m MAP(INT, INT)); "
        "INSERT INTO lam_nan VALUES "
        "(1, 0.0, [30, 10], [CAST('NaN' AS DOUBLE), 1.5], MAP([1], [1])), "
        "(2, 0.0, [30, 10], [5.5, 1.5], MAP([1], [1])), "
        "(3, 0.0, [7, 10], [CAST('NaN' AS DOUBLE), 1.5], MAP([1], [2]))"
    )
    df_nan = session.table("lam_nan")
    df_nan.update(
        {"out_d": F.transform(df_nan["v"], lambda x: F.floor(x))[0]},
        where=(df_nan["a"][0] == 30) & (df_nan["m"][1] == 1),
    ).execute()
    assert stored(session, "lam_nan", "id, out_d") == [(1, 0.0), (2, 5.0), (3, 0.0)]


def _update_sql(session, sql):
    statement = parse_one(sql, read="spark")
    assert isinstance(statement, exp.Update)
    LazyExpression(statement, session).execute()


def _create_function_table(session):
    session._execute(
        "CREATE OR REPLACE TABLE fn_values ("
        "id INT, x INT, out_n BIGINT, out_d DOUBLE, out_s VARCHAR, out_b BOOLEAN, "
        "out_dt DATE, out_a INT[], a INT[], s_arr VARCHAR[], m MAP(INT, INT), "
        "v DOUBLE, s VARCHAR, dt DATE, ts TIMESTAMP)"
    )
    session._cur.executemany(
        "INSERT INTO fn_values VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, MAP([1], [?]), ?, ?, ?, ?)",
        [
            (
                1,
                0,
                0,
                0.0,
                "",
                False,
                "2024-01-01",
                [0],
                [30, 10],
                ["ab", "cd"],
                1,
                2.5,
                "ab",
                "2024-01-07",
                "2024-01-05 00:00:01.7",
            ),
            (
                2,
                0,
                0,
                0.0,
                "",
                False,
                "2024-01-01",
                [0],
                [30, 10],
                ["ef", "gh"],
                1,
                4.0,
                "ef",
                "2024-01-08",
                "2024-01-05 00:00:02.0",
            ),
            (
                9,
                0,
                0,
                0.0,
                "",
                False,
                "2024-01-01",
                [0],
                [7, 10],
                ["zz", "yy"],
                2,
                2.5,
                "zz",
                "2024-01-07",
                "2024-01-05 00:00:01.7",
            ),
        ],
    )


def test_duckdb_unverified_stored_values_refused_before_dml(session, sent):
    """Unverified functions in affected stored values must stop the entire write before DML."""
    changing = lambda t: (t["a"][0] == 30) & (t["m"][1] == 1)

    session._conn.create_function("my_udf", lambda v: v + 1, ["INTEGER"], "INTEGER")
    # 1. Previously-working unverified functions, macros, UDFs, SQL text, nested calls, unix_seconds.
    # Also verifies DuckDB unix_seconds rounds .7 up (1704412802 vs Spark 1704412801).
    session._execute("SET TimeZone = 'UTC'")
    assert (
        session.sql("SELECT CAST('2024-01-05 00:00:01.7' AS TIMESTAMP) AS ts")
        .select(F.unix_seconds("ts"))
        .collect()[0][0]
        == 1704412802
    )

    # Use cast / arithmetic / SQL expr forms so UpdateSupportMixin emits alias-free SQL that would
    # genuinely execute on DuckDB if not refused.
    unverified_assignments = [
        ({"out_s": lambda t: F.md5(t["s"]).cast("string")}, "md5"),
        ({"out_d": lambda t: F.sin(t["v"]) + 0}, "sin"),
        ({"out_d": lambda t: F.exp(t["v"]) + 0}, "exp"),
        ({"out_d": lambda t: F.sqrt(t["v"]) + 0}, "sqrt"),
        ({"out_s": lambda t: F.reverse(t["s"]).cast("string")}, "reverse"),
        ({"out_s": lambda t: F.expr(f"repeat({t['s'].expression.sql()}, 2)")}, "repeat"),
        ({"out_d": lambda t: F.cos(t["v"]) + 0}, "cos"),
        ({"out_b": lambda t: F.startswith(t["s"], F.lit("a")).cast("boolean")}, "starts_with"),
        ({"out_s": lambda t: F.sha1(t["s"]).cast("string")}, "sha"),
        ({"out_n": lambda t: F.nvl2(t["v"], F.lit(1), F.lit(2)) + 0}, "nvl2"),
        ({"out_n": lambda t: F.unix_seconds(t["ts"]) + 0}, "unix_seconds"),
        ({"out_s": lambda t: F.concat(F.lit("!"), F.md5(t["s"])).cast("string")}, "md5"),
        ({"out_d": lambda t: F.abs(F.sin(t["v"])) + 0}, "sin"),
        ({"out_s": lambda t: F.expr(f"md5({t['s'].expression.sql()})")}, "md5"),
        ({"out_n": lambda t: F.call_function("my_udf", t["id"]) + 0}, "my_udf"),
        ({"out_s": lambda t: F.expr(f"same({t['s'].expression.sql()})")}, "same"),
        # Multi-column UPDATE: later unverified assignment must stop the entire statement (no partial write).
        ({"x": lambda t: F.lit(5), "out_s": lambda t: F.md5(t["s"]).cast("string")}, "md5"),
    ]
    for assign_spec, fn_name in unverified_assignments:
        _create_function_table(session)
        df = session.table("fn_values")
        before = stored(session, "fn_values", "*")
        sent.clear()
        with pytest.raises(ValueError, match="no rows were changed") as error:
            df.update({k: fn(df) for k, fn in assign_spec.items()}, where=changing(df)).execute()
        msg = str(error.value)
        assert fn_name in msg and "for affected stored values" in msg, (fn_name, msg)
        assert all(sql.startswith(READS_TYPES) for sql in sent)
        assert stored(session, "fn_values", "*") == before

    # 2. Lookup correction in the assignment itself (condition unchanged: WHERE id = 1) -> refused, 0 partial writes.
    _create_function_table(session)
    df = session.table("fn_values")
    before = stored(session, "fn_values", "*")
    sent.clear()
    with pytest.raises(ValueError, match="no rows were changed.*`md5`.*for affected stored values"):
        df.update(
            {
                "x": F.lit(5),
                "out_s": F.concat(F.md5(df["s_arr"][0]), df["m"][1].cast("string")).cast("string"),
            },
            where=df["id"] == 1,
        ).execute()
    assert all(sql.startswith(READS_TYPES) for sql in sent)
    assert stored(session, "fn_values", "*") == before

    sent.clear()
    with pytest.raises(ValueError, match="no rows were changed.*`sin`.*for affected stored values"):
        _update_sql(
            session, "UPDATE fn_values SET x = 7, out_d = abs(sin(a[0] + m[1])) WHERE id = 1"
        )
    assert all(sql.startswith(READS_TYPES) for sql in sent)
    assert stored(session, "fn_values", "*") == before

    # 3. MERGE: multi-clause update, insert, update_all, and insert_all -> 0 partial writes.
    if HAS_MERGE:
        _create_function_table(session)
        session._execute("CREATE TABLE fn_values_src AS SELECT * FROM fn_values")
        target, src = session.table("fn_values"), session.table("fn_values_src")
        before = stored(session, "fn_values", "*")
        src_with_md5 = src.select(
            "id",
            "x",
            "out_n",
            "out_d",
            F.md5(src["s"]).alias("out_s"),
            "out_b",
            "out_dt",
            "out_a",
            "a",
            "s_arr",
            "m",
            "v",
            "s",
            "dt",
            "ts",
        )
        for clauses, s_df in [
            (
                [
                    WhenMatched(target["id"] == 2).update({"x": F.lit(5)}),
                    WhenMatched(changing(src)).update({"out_s": F.md5(src["s"]).cast("string")}),
                ],
                src,
            ),
            (
                [
                    WhenMatched(target["id"] == 1).update({"x": F.lit(5)}),
                    WhenNotMatched(changing(src)).insert(
                        {"id": src["id"] + 100, "out_s": F.md5(src["s"]).cast("string")}
                    ),
                ],
                src,
            ),
            (
                [
                    WhenMatched().update(
                        {"x": F.lit(7), "out_d": F.sin(src["a"][0] + src["m"][1])}
                    ),
                    WhenNotMatched().insert({"id": src["id"]}),
                ],
                src,
            ),
            (
                [
                    WhenMatched().update({"x": F.lit(7)}),
                    WhenNotMatched().insert(
                        {"id": src["id"], "out_d": F.sin(src["a"][0] + src["m"][1])}
                    ),
                ],
                src,
            ),
            ([WhenMatched(changing(target)).update_all()], src_with_md5),
            ([WhenNotMatched(changing(src_with_md5)).insert_all()], src_with_md5),
        ]:
            sent.clear()
            with pytest.raises(ValueError, match="no rows were changed.*`(md5|sin)`"):
                target.merge(s_df, target["id"] == s_df["id"], clauses).execute()
            assert all(sql.startswith(READS_TYPES) for sql in sent)
            assert stored(session, "fn_values", "*") == before

    # 4. Safe controls: verified stored values, reads, unaffected writes.
    _create_function_table(session)
    df = session.table("fn_values")
    df.update(
        {
            "x": F.length(df["s"]) + F.ascii(df["s"]) + F.size(df["a"]),
            "out_n": F.year(df["dt"]) + F.coalesce(F.nullif(df["id"], F.lit(99)), F.lit(0)),
            "out_d": F.abs(df["v"]) + F.floor(df["v"]) + F.ceil(df["v"]) + F.round(df["v"]),
        },
        where=changing(df),
    ).execute()
    _update_sql(
        session,
        "UPDATE fn_values SET out_s = concat(substring(s, 1, 2), '!'), "
        "out_dt = date_add(dt, 1), out_a = array_append(a, 3) "
        "WHERE a[0] = 30 AND m[1] = 1",
    )
    rows = stored(session, "fn_values", "id, x, out_n, out_d, out_s, out_dt, out_a")
    assert rows[0] == (
        1,
        2 + ord("a") + 2,
        2025,
        10.5,
        "ab!",
        datetime.date(2024, 1, 8),
        [30, 10, 3],
    )
    assert rows[1] == (
        2,
        2 + ord("e") + 2,
        2026,
        16.0,
        "ef!",
        datetime.date(2024, 1, 9),
        [30, 10, 3],
    )
    assert rows[2] == (9, 0, 0, 0.0, "", datetime.date(2024, 1, 1), [0])

    # Only x has a corrected lookup. Both assignments must pass verification.
    _create_function_table(session)
    df = session.table("fn_values")
    check_stopped(
        session,
        sent,
        "fn_values",
        lambda: df.update(
            {"x": df["a"][0] + df["m"][1], "out_d": F.sin(df["v"]) + 0},
            where=df["id"] == 1,
        ),
        "`sin`",
    )

    # Reads and unaffected writes (no lookup / element_at) keep working with unverified functions.
    assert len(df.select(F.md5(df["s"])).collect()) == 3
    df.update({"out_d": F.sin(df["v"]) + 0}, where=df["id"] == 2).execute()
    df.update({"out_d": F.sin(df["v"]) + 0}, where=F.element_at(df["a"], 1) == 7).execute()
    rows_unaff = stored(session, "fn_values", "id, out_d")
    assert rows_unaff[1][1] == pytest.approx(math.sin(4.0))
    assert rows_unaff[2][1] == pytest.approx(math.sin(2.5))
    _update_sql(session, "UPDATE fn_values SET out_s = md5(s) WHERE id = 2")
    assert len(stored(session, "fn_values", "id, out_s")[1][1]) == 32


def test_duckdb_floor_ceil_extremes_and_bigint_overflow(session, sent):
    check_floor_ceil(session, sent, F, duckdb.ConversionException)


def test_update_sql_expressions_with_unqualified_target_columns(session, sent):
    _create_function_table(session)
    t = session.table("fn_values")
    before = stored(session, "fn_values", "*")
    for expr, condition, name in [
        ("sin(v)", "a[0] = 30 AND m[1] = 1", "sin"),
        ("abs(my_udf(a[0] + m[1]))", "id = 1", "my_udf"),
        ("same(v)", "a[0] = 30 AND m[1] = 1", "same"),
    ]:
        sent.clear()
        with pytest.raises(
            ValueError, match=f"no rows were changed.*`{name}`.*for affected stored values"
        ):
            t.update({"x": F.lit(5), "out_d": F.expr(expr)}, where=F.expr(condition)).execute()
        assert all(sql.startswith(READS_TYPES) for sql in sent)
        assert stored(session, "fn_values", "*") == before
    t.update({"out_d": F.expr("floor(v)")}, where=F.expr("a[0] = 30 AND m[1] = 1")).execute()
    assert stored(session, "fn_values", "id, out_d") == [(1, 2), (2, 4), (9, 0)]


def test_unix_seconds_element_at_stored_value(session, sent):
    session._execute(
        "CREATE TABLE seconds_input AS SELECT 1 AS id, 0 AS x, [30] AS a, "
        "MAP([1],[1]) AS m, [TIMESTAMP '2024-01-05 00:00:01.7'] AS ts"
    )
    t = session.table("seconds_input")
    before = stored(session, "seconds_input", "*")
    sent.clear()
    with pytest.raises(
        ValueError, match="no rows were changed.*`unix_seconds`.*for affected stored values"
    ):
        t.update(
            {"x": F.unix_seconds(F.element_at(t["ts"], 1)) + 0},
            where=(t["a"][0] == 30) & (t["m"][1] == 1),
        ).execute()
    assert all(sql.startswith(READS_TYPES) for sql in sent)
    assert stored(session, "seconds_input", "*") == before


@pytest.mark.parametrize("fn, expected", [(F.floor, 2), (F.ceil, 3)])
def test_stored_lambda_floor_ceil_native_results(session, sent, fn, expected):
    session._execute("""
        CREATE TABLE lambda_fc (id INT, a DOUBLE[], out_d DOUBLE, out_i BIGINT, txt VARCHAR);
        INSERT INTO lambda_fc VALUES (1, ['NaN'::DOUBLE], -1, -1, ''),
            (2, ['Infinity'::DOUBLE], -1, -1, ''), (3, ['-Infinity'::DOUBLE], -1, -1, ''),
            (4, [1e30], -1, -1, ''), (5, [-1e30], -1, -1, ''), (6, [2.7], -1, -1, ''),
            (7, [NULL], -1, -1, ''), (8, [4.1], -1, -1, 'keep')
    """)
    t = session.table("lambda_fc")

    def direct():
        # The final operation is an unscaled FLOOR or CEIL.
        return fn(F.transform(t["a"], lambda x: x)[0])

    def value():
        return F.transform(t["a"], lambda x: fn(x))[0]

    sent.clear()
    t.update({"out_d": direct()}, where=t.id < 8).execute()
    assert sum(sql.startswith("UPDATE") for sql in sent) == 1
    assert stored(session, "lambda_fc", "id, out_d") == [
        (1, 0),
        (2, float("inf")),
        (3, float("-inf")),
        (4, 1e30),
        (5, -1e30),
        (6, expected),
        (7, None),
        (8, -1),
    ]
    t.update({"out_i": value()}, where=t.id.isin(1, 6, 7)).execute()
    before = stored(session, "lambda_fc", "id, out_d, out_i, txt")
    assert [r[2] for r in before] == [0, -1, -1, -1, -1, expected, None, -1]
    for bad_id in (2, 3, 4, 5):
        sent.clear()
        with pytest.raises(duckdb.ConversionException):
            t.update(
                {"txt": F.lit("changed"), "out_i": direct()}, where=t.id.isin(1, bad_id)
            ).execute()
        assert sum(sql.startswith("UPDATE") for sql in sent) == 1
        assert stored(session, "lambda_fc", "id, out_d, out_i, txt") == before
    sent.clear()
    with pytest.raises(ValueError, match="no rows were changed.*as text"):
        t.update({"txt": value()}, where=t.id < 8).execute()
    assert all(sql.startswith(READS_TYPES) for sql in sent)
    assert stored(session, "lambda_fc", "id, out_d, out_i, txt") == before

    # Moving the function inside transform changes the element type to LONG.
    # PySpark 4.3 ANSI off clamps it before either destination conversion.
    sent.clear()
    t.update({"out_d": value(), "out_i": value()}, where=t.id < 8).execute()
    amounts = [0, 2**63 - 1, -(2**63), 2**63 - 1, -(2**63), expected, None, -1]
    assert stored(session, "lambda_fc", "id, out_d, out_i") == [
        (i, float(n) if n is not None else None, n) for i, n in enumerate(amounts, 1)
    ]
    t.delete((t.id < 8) & ((value() > 2**63 - 1) | (t.id == 6))).execute()
    assert stored(session, "lambda_fc", "id") == [(i,) for i in (1, 2, 3, 4, 5, 7, 8)]
    assert sum(sql.startswith(("UPDATE", "DELETE")) for sql in sent) == 2


def test_sibling_functions(session, sent):
    check_sibling_functions(session, sent, F)


def test_unicode_like(session, sent):
    check_unicode_like(session, sent, F)


def test_lookup_decimal_literals(session, sent):
    session._execute("""
        CREATE TABLE money(id INT, a INT[], m MAP(INT,INT), n DECIMAL(10,2));
        INSERT INTO money VALUES (1, [30], MAP {1:1}, NULL), (2, [7], MAP {1:1}, NULL)
    """)
    t = session.table("money")
    w = (t.a[0] == 30) & (t.m[1] == 1)
    for val, want in [
        (1.005, "1.01"),
        (-1.005, "-1.01"),
        (2.675, "2.68"),
        (Decimal("1.005"), "1.01"),
    ]:
        for cond in (w, t.id == 1):
            sent.clear()
            t.update({"n": F.lit(val)}, where=cond).execute()
            assert sum(q.startswith("UPDATE") for q in sent) == 1
            assert stored(session, "money", "id,n") == [(1, Decimal(want)), (2, None)]
            session._execute("UPDATE money SET n=NULL")


def test_composed_real_decimal(session, sent):
    session._execute("""
        CREATE TABLE real_values(id INT, a INT[], m MAP(INT,INT), f REAL, x BOOLEAN);
        INSERT INTO real_values VALUES (1,[30],MAP {1:1},0.1,NULL),(2,[30],MAP {1:1},0.5,NULL),
            (3,[7],MAP {1:1},0.1,NULL)
    """)
    t = session.table("real_values")
    w = (t.a[0] == 30) & (t.m[1] == 1)
    for sql in [
        "coalesce(f,0.1)=0.1",
        "f + 0.1 > 0.2",
        "greatest(f,0.1)=0.1",
        "if(id>0,f,0.1)=0.1",
        "array_contains(array(0.1,0.2),f)",
    ]:
        check_stopped(session, sent, "real_values", lambda: t.delete(w & F.expr(sql)), "`float`")
        check_stopped(
            session, sent, "real_values", lambda: t.update({"x": F.expr(sql)}, where=w), "`float`"
        )
    for condition in (F.expr("coalesce(f,0.5)=0.5"), t.f == 0.5):
        t.update({"x": condition}, where=w).execute()
        assert stored(session, "real_values") == [(1, False), (2, True), (3, None)]


def test_lower_in_mixed_stored_lookup(session, sent):
    session._execute(f"CREATE TABLE nested AS {NESTED}")
    df = session.table("nested")
    value = F.concat(df["aa"][1], df["b"])[0] + F.ascii(F.lower(df["ms"][1]))
    check_stopped(
        session, sent, "nested", lambda: df.update({"x": value}, where=df["id"] == 1), "lower"
    )


def test_stored_lambda_unicode_like(session, sent):
    session._execute("""
        CREATE TABLE words(id INT, sa TEXT[], x BOOLEAN);
        INSERT INTO words VALUES (1,['İstanbul'],NULL),(2,['istanbul'],NULL),(3,['ΟΔΟΣ'],NULL)
    """)
    t = session.table("words")
    for pat in ("_stanbul", "οδοσ"):
        value = F.transform(t.sa, lambda s: s.ilike(pat))[0]
        check_stopped(
            session, sent, "words", lambda: t.update({"x": value}, where=t.id <= 2), "ILIKE"
        )
    t.update({"x": F.transform(t.sa, lambda s: s.ilike("ab"))[0]}).execute()
    assert stored(session, "words") == [(1, False), (2, False), (3, False)]


@pytest.mark.parametrize("fn", [F.floor, F.ceil, F.round])
def test_rounding_precision(session, sent, fn):
    check_rounding_precision(session, sent, F, fn)


def test_integer_intermediates(session, sent):
    check_integer_intermediates(session, sent, F)


def test_mixed_rounding(session, sent):
    check_mixed_rounding(session, F)


def test_nested_real_arrays(session, sent):
    session._execute("""
        CREATE TABLE nested_real(id INT, a INT[], m MAP(INT, INT), f REAL[][], d DOUBLE, x BOOLEAN);
        INSERT INTO nested_real VALUES (1,[30],MAP {1:1},[[0.1]],0.1,NULL),
            (2,[30],MAP {1:1},[[0.5]],0.5,NULL), (3,[7],MAP {1:1},[[0.1]],0.1,NULL)
    """)
    t = session.table("nested_real")
    for comparison in (
        t.f == F.array(F.array(t.d)),
        F.array(F.array(t.d)) == t.f,
        t.f.isin(F.array(F.array(t.d))),
    ):
        gate = (t.a[0] == 30) & (t.m[1] == 1)
        t.update({"x": comparison}, where=gate).execute()
        assert stored(session, "nested_real") == [(1, False), (2, True), (3, None)]
    t.delete(gate & (t.id == 1) & F.array_contains(t.f, F.array(t.d))).execute()
    assert stored(session, "nested_real") == [(1, False), (2, True), (3, None)]
    t.update({"x": t.f == F.array(F.array(F.lit(0.1)))}, where=gate).execute()
    assert stored(session, "nested_real") == [(1, False), (2, False), (3, None)]
    check_stopped(
        session,
        sent,
        "nested_real",
        lambda: t.delete(gate & F.expr("f=array(array(0.1))")),
        "float",
    )


def test_real_array_comparisons(session, sent):
    session._execute("""
        CREATE TABLE real_arrays(id INT, a INT[], m MAP(INT,INT), f REAL, fa REAL[], x BOOLEAN);
        INSERT INTO real_arrays VALUES (1,[30],MAP {1:1},0.1,[0.1],NULL),
            (2,[30],MAP {1:1},0.5,[0.5],NULL), (3,[7],MAP {1:1},0.1,[0.1],NULL)
    """)
    t = session.table("real_arrays")
    w = (t.a[0] == 30) & (t.m[1] == 1)
    check_stopped(
        session,
        sent,
        "real_arrays",
        lambda: t.delete(w & F.expr("array_contains(fa,0.1)")),
        "float",
    )
    check_stopped(
        session,
        sent,
        "real_arrays",
        lambda: t.update({"x": F.expr("array_contains(fa,0.1)")}, where=w),
        "array_contains",
    )
    tenth = F.array(F.lit(0.1))
    for comparison in (
        lambda: t.fa == tenth,
        lambda: tenth == t.fa,
        lambda: F.array(t.f) == tenth,
        lambda: t.fa.isin(tenth),
    ):
        # Older DuckDB needs an explicit conversion of the REAL array, even
        # when the other operand is already a Python DOUBLE.
        sent.clear()
        t.delete(w & comparison()).execute()
        t.update({"x": comparison()}, where=w).execute()
        assert stored(session, "real_arrays") == [(1, False), (2, False), (3, None)]
        assert sum(sql.startswith(("DELETE", "UPDATE")) for sql in sent) == 2
    t.delete(w & F.array_contains(t.fa, 0.1)).execute()
    for test in (t.f == 0.1, F.array(t.f.cast("double")) == tenth):
        t.update({"x": test}, where=w).execute()
        assert stored(session, "real_arrays") == [(1, False), (2, False), (3, None)]
    t.update({"x": t.fa == F.array(F.lit(0.5))}, where=w).execute()
    assert stored(session, "real_arrays") == [(1, False), (2, True), (3, None)]


@pytest.mark.parametrize("fn", [F.floor, F.ceil, F.round])
def test_stored_rounding_precision(session, sent, fn):
    session._execute("""
        CREATE TABLE round_lists(id INT,b BIGINT[],v DOUBLE[],i BIGINT,d DECIMAL(22,2),x BOOLEAN);
        INSERT INTO round_lists(id,b,v) VALUES (1,[9007199254740993],[9007199254740991]),
            (2,[-9007199254740993],[-9007199254740991]),(3,[9007199254740993],[2.5])
    """)
    t = session.table("round_lists")
    sent.clear()
    t.update(
        {
            "i": F.transform(t.b, lambda x: fn(F.ceil(x)))[0],
            "d": F.transform(t.v, lambda x: fn(x))[0],
            "x": F.transform(t.b, lambda x: fn(x) == 2**53)[0],
        },
        where=t.id < 3,
    ).execute()
    assert sum(sql.startswith("UPDATE") for sql in sent) == 1
    assert stored(session, "round_lists", "id,i,d,x") == [
        (1, 2**53 + 1, 2**53 - 1, False),
        (2, -(2**53 + 1), 1 - 2**53, False),
        (3, None, None, None),
    ]


def test_real_array_in_stored_transform(session, sent):
    session._execute("""
        CREATE TABLE captured(id INT, a INT[], m MAP(INT,INT), fa REAL[], x BOOLEAN);
        INSERT INTO captured VALUES (1,[30],MAP {1:1},[0.1],NULL),
            (2,[30],MAP {1:1},[0.5],NULL), (3,[7],MAP {1:1},[0.1],NULL)
    """)
    t = session.table("captured")
    gate = (t.a[0] == 30) & (t.m[1] == 1)
    check_stopped(
        session,
        sent,
        "captured",
        lambda: t.update(
            {"x": F.expr("transform(fa, i -> array_contains(fa, 0.1))[0]")}, where=gate
        ),
        "array_contains",
    )

    def compare():
        return t.update(
            {"x": F.transform(t.fa, lambda v: F.array(v) == F.array(F.lit(0.1)))[0]}, where=t.id < 3
        )

    compare().execute()
    assert stored(session, "captured") == [(1, False), (2, False), (3, None)]
    t.update(
        {"x": F.transform(t.fa, lambda v: F.array(v) == F.array(F.lit(0.5)))[0]}, where=t.id < 3
    ).execute()
    assert stored(session, "captured") == [(1, False), (2, True), (3, None)]


def test_exact_in_stored_transform(session, sent):
    session._execute("""
        CREATE TABLE captured_long(id INT, v DOUBLE[], b BIGINT, n DECIMAL(24,0), x BOOLEAN);
        INSERT INTO captured_long VALUES (1,[9007199254740992],9007199254740993,NULL,NULL),
            (2,[-9007199254740992],-9007199254740993,NULL,NULL), (3,[1],1,NULL,NULL)
    """)
    t = session.table("captured_long")
    for expr in (
        F.transform(t.v, lambda v: F.floor(v) == t.b)[0],
        F.expr("transform(v,y -> ceil(y) = b)[0]"),
        F.transform(t.v, lambda v: F.round(F.floor(v)) == 2**53 + 1)[0],
    ):
        t.update(
            {"x": expr, "n": F.transform(t.v, lambda v: F.floor(v) + 1)[0]}, where=t.id < 3
        ).execute()
        assert stored(session, "captured_long", "id,x,n") == [
            (1, False, 2**53 + 1),
            (2, False, 1 - 2**53),
            (3, None, None),
        ]


def test_indexed_long(session, sent):
    check_indexed_long(session, sent, F)


def test_wide_double(session, sent):
    check_wide_double(session, sent, F)


def test_indexed_long_predicate(session, sent):
    session._execute("""
        CREATE TABLE items(id INT, a INT[], m MAP(INT,INT), v DOUBLE[], b BIGINT);
        INSERT INTO items VALUES (1,[30],MAP {1:1},[9007199254740992],9007199254740993),
            (2,[30],MAP {1:1},[1],1), (3,[7],MAP {1:1},[1],1)
    """)
    t = session.table("items")
    gate = (t.a[0] == 30) & (t.m[1] == 1)
    t.update({"b": F.lit(2)}, where=gate & (t.id == 2)).execute()
    t.delete((t.a[0] == 30) & F.expr("transform(v, x -> floor(x))[0] = b")).execute()
    assert stored(session, "items", "id") == [(1,), (2,), (3,)]
    t.update({"b": F.lit(1)}, where=gate & (t.id == 2)).execute()
    t.delete(gate & (F.transform(t.v, lambda v: F.ceil(v))[0] == t.b)).execute()
    assert stored(session, "items", "id") == [(1,), (3,)]


def test_indexed_long_in_stored_transform(session, sent):
    session._execute("""
        CREATE TABLE amounts(id INT, v DOUBLE[], b BIGINT, n DECIMAL(24,2), x BOOLEAN);
        INSERT INTO amounts VALUES
            (1,[9007199254740992],9007199254740993,NULL,NULL),
            (2,[-9007199254740992],-9007199254740993,NULL,NULL),
            (3,[576460752303423616],1,NULL,NULL),
            (4,[9223372036854774784],1,NULL,NULL),
            (5,[1],1,NULL,NULL)
    """)
    t = session.table("amounts")
    for value in (
        F.transform(t.v, lambda x: F.floor(x))[0],
        F.expr("transform(v,x -> ceil(x))[0]"),
    ):
        for predicate in (
            value.copy() == t.b,
            t.b == value.copy(),
            value.copy().isin(2**53 + 1, -(2**53 + 1)),
        ):
            t.update({"x": predicate, "n": F.round(value.copy() * 1)}, where=t.id < 5).execute()
            assert stored(session, "amounts", "id,n,x") == [
                (1, 2**53, False),
                (2, -(2**53), False),
                (3, 576460752303423616, False),
                (4, 9223372036854774784, False),
                (5, None, None),
            ]

    t.update(
        {"n": F.round(F.transform(t.v, lambda x: F.floor(x) + t.id)[0] * 1)}, where=t.id < 5
    ).execute()
    assert stored(session, "amounts", "id,n") == [
        (1, 2**53 + 1),
        (2, -(2**53) + 2),
        (3, 576460752303423619),
        (4, 9223372036854774788),
        (5, None),
    ]


def test_merge_with_indexed_lambda_parameter(session, sent):
    skip_without_merge()
    session._execute("""
        CREATE TABLE measure_source(id INT, a INT[], m MAP(INT,INT), v DOUBLE[], x DOUBLE, b BIGINT);
        INSERT INTO measure_source VALUES
            (1,[30],MAP {1:1},[9007199254740992],1,9007199254740993),
            (2,[30],MAP {1:1},[2],1,2), (3,[7],MAP {1:1},[1],1,1);
        CREATE TABLE measure_target(id INT, n DECIMAL(24,2), z BOOLEAN);
        INSERT INTO measure_target VALUES (1,NULL,NULL), (3,NULL,NULL)
    """)
    t, dst = session.table("measure_source"), session.table("measure_target")

    def assignment():
        return {
            "n": F.round(F.transform(t.v, lambda x: F.floor(x))[0] * 1),
            "z": F.transform(t.v, lambda x: F.ceil(x))[0] == t.b,
        }

    gate = (t.a[0] == 30) & (t.m[1] == 1)
    sent.clear()
    dst.merge(
        t,
        dst.id == t.id,
        [
            WhenMatched(gate.copy()).update(assignment()),
            WhenNotMatched(gate.copy()).insert({"id": t.id, **assignment()}),
        ],
    ).execute()
    assert sum(q.startswith("MERGE") for q in sent) == 1
    assert stored(session, "measure_target", "id,n,z") == [
        (1, 2**53, False),
        (2, 2, True),
        (3, None, None),
    ]


def test_array_branches(session, sent):
    check_array_branches(session, sent, F)


def test_repeated_assignment(session, sent):
    check_repeated_assignment(session, sent, F)


def test_stored_transform_branch(session, sent):
    session._execute("""
        CREATE TABLE nested_values(id INT, a INT[], m MAP(INT, INT), va DOUBLE[], ba BIGINT[],
            x BIGINT, z BOOLEAN, n DECIMAL(24,2), i INT);
        INSERT INTO nested_values VALUES
            (1,[30],MAP {1:1},[9007199254740992],[9007199254740993],11,NULL,NULL,0),
            (2,[30],MAP {1:1},[576460752303423616],[576460752303423616],11,NULL,NULL,0),
            (3,[7],MAP {1:1},[1],[1],11,NULL,NULL,0)
    """)
    t = session.table("nested_values")
    selected = F.coalesce(F.transform(t.va, lambda x: F.floor(x)), t.ba)
    sent.clear()
    t.update(
        {"z": t.ba == selected.copy(), "n": F.round(selected[0] * 1), "i": t.a[0] + t.m[1]},
        where=t.id < 3,
    ).execute()
    assert sum(s.startswith("UPDATE") for s in sent) == 1
    assert stored(session, "nested_values", "id,z,n,i") == [
        (1, False, 2**53, 31),
        (2, True, 576460752303423616, 31),
        (3, None, None, 0),
    ]
    inner = F.transform(t.va, lambda x: F.ceil(x))
    for elements in (
        F.transform(inner.copy(), lambda x: x + 0),
        F.transform(F.coalesce(inner.copy(), t.ba), lambda x: x),
    ):
        session._execute("UPDATE nested_values SET n=NULL")
        t.update({"n": F.round(elements[0] * 1)}, where=t.id < 3).execute()
        assert stored(session, "nested_values", "id,n") == [
            (1, 2**53),
            (2, 576460752303423616),
            (3, None),
        ]


def test_rounded_array_consumer(session, sent):
    check_rounded_array_consumer(session, sent, F, "slice")


@pytest.mark.parametrize("compact", [False, True])
def test_array_min_rounded_double(session, sent, compact):
    session._execute("""
        CREATE TABLE sample(id INT, a INT[], m MAP(INT,INT), v DOUBLE, va DOUBLE[], n DECIMAL(24,2));
        INSERT INTO sample VALUES
            (1,[30],MAP {1:1},'576460752303423616',[1.0],NULL),
            (2,[30],MAP {1:1},-2.5,[1.0],NULL),
            (3,[7],MAP {1:1},1,[1.0],NULL),
            (4,[30],MAP {1:1},'NaN',[1.0],NULL)
    """)
    t = session.table("sample")
    values = F.coalesce(F.array(t.v), t.va)
    value = F.array_min(F.array_compact(values) if compact else values)
    sent.clear()
    t.update({"n": F.round(value * 1)}, where=(t.a[0] == 30) & (t.m[1] == 1)).execute()
    # A genuine DOUBLE follows Spark's decimal conversion even for a minimum.
    assert stored(session, "sample", "id,n") == [
        (1, 576460752303423620),
        (2, -3),
        (3, None),
        (4, None),
    ]
    assert sum(s.startswith("UPDATE") for s in sent) == 1


@pytest.mark.parametrize(
    "item",
    [
        lambda t, a: F.array_min(F.array_compact(a)),
        lambda t, a: F.expr("array_min(array_compact(array(floor(v))))"),
        lambda t, a: F.expr("array_min(nullif(array(floor(v)), array(cast(0 as bigint))))"),
    ],
    ids=["compact", "compact_sql", "nullif"],
)
def test_compacted_extremum(session, sent, item):
    check_rounded_array_consumer(session, sent, F, item)


@pytest.mark.parametrize(
    "item",
    [
        lambda t, a: F.array_min(F.array(a)[0]),
        lambda t, a: F.expr("array_min(array(array(floor(v)))[0])"),
    ],
    ids=["api", "sql"],
)
def test_nested_extremum(session, sent, item):
    check_rounded_array_consumer(session, sent, F, item)


@pytest.mark.parametrize(
    "item",
    [
        lambda t, a: F.array_remove(a, 0)[0],
        lambda t, a: F.expr("array_remove(array(floor(v)),0)[0]"),
        lambda t, a: F.array_compact(a)[0],
        lambda t, a: F.expr("array_compact(array(floor(v)))[0]"),
    ],
    ids=["remove", "remove_sql", "compact", "compact_sql"],
)
def test_removed_array_element(session, sent, item):
    check_rounded_array_consumer(session, sent, F, item)


def test_untranslated_array_union(session, sent):
    session._execute("""
        CREATE TABLE choices(id INT, a INT[], m MAP(INT, INT), ba BIGINT[]);
        INSERT INTO choices VALUES (1,[30],MAP {1:1},NULL),(2,[7],MAP {1:1},NULL)
    """)
    t = session.table("choices")
    check_stopped(
        session,
        sent,
        "choices",
        lambda: t.update(
            {"ba": F.expr("array_union(array(1), array(1))")},
            where=(t.a[0] == 30) & (t.m[1] == 1),
        ),
        "array_union",
    )


@pytest.mark.parametrize(
    "removed, amount",
    [("double", 576460752303423620), ("float", 576460752303423490)],
)
def test_array_remove_common_type(session, sent, removed, amount):
    session._execute("""
        CREATE TABLE samples(id INT, a INT[], m MAP(INT, INT), v DOUBLE, b BIGINT, n DECIMAL(24,2));
        INSERT INTO samples VALUES
            (1,[30],MAP {1:1},9007199254740992,9007199254740993,NULL),
            (2,[30],MAP {1:1},-9007199254740992,-9007199254740993,NULL),
            (3,[7],MAP {1:1},1,1,NULL),
            (4,[30],MAP {1:1},'576460752303423616',0,NULL),
            (5,[30],MAP {1:1},'-576460752303423616',0,NULL)
    """)
    t = session.table("samples")
    gate = (t.a[0] == 30) & (t.m[1] == 1)
    value = F.expr(f"round(array_remove(array(floor(v)), cast(0 as {removed}))[0] * 1)")
    if SQLGLOT_VERSION < (30, 34):
        check_stopped(
            session, sent, "samples", lambda: t.update({"n": value}, where=gate), "array_remove"
        )
        return
    sent.clear()
    t.update({"n": value.copy()}, where=gate.copy()).execute()
    assert stored(session, "samples", "id,n") == [
        (1, 2**53),
        (2, -(2**53)),
        (3, None),
        (4, amount),
        (5, -amount),
    ]
    # Both FLOAT and DOUBLE coerce the array and b before equality.
    t.delete(gate & (value == t.b)).execute()
    assert stored(session, "samples", "id") == [(3,), (4,), (5,)]
    assert sum(s.startswith(("DELETE", "UPDATE")) for s in sent) == 2


@pytest.mark.parametrize("array", ["ba", "array(b)"])
def test_remove_double_from_bigint_array(session, sent, array):
    session._execute("""
        CREATE TABLE prices(id INT, a INT[], m MAP(INT, INT), b BIGINT, ba BIGINT[], n DECIMAL(24,2));
        INSERT INTO prices SELECT id, [IF(id=5, 7, 30)], MAP {1:1}, b, [b], NULL
        FROM (VALUES (1, 9007199254740991), (2, 9007199254740997),
                     (3, -9007199254740991), (4, -9007199254740997), (5, 42)) AS pairs(id,b)
    """)
    t = session.table("prices")
    value = F.expr(f"round(array_remove({array}, cast(0 as double))[0] * 1)")
    gate = (t.a[0] == 30) & (t.m[1] == 1)
    if SQLGLOT_VERSION < (30, 34):
        check_stopped(
            session, sent, "prices", lambda: t.update({"n": value}, where=gate), "array_remove"
        )
        return
    sent.clear()
    t.update({"n": value}, where=gate).execute()
    assert stored(session, "prices", "id,n") == [
        (1, Decimal("9007199254740991.00")),
        (2, Decimal("9007199254740996.00")),
        (3, Decimal("-9007199254740991.00")),
        (4, Decimal("-9007199254740996.00")),
        (5, None),
    ]
    assert sum(sql.startswith("UPDATE") for sql in sent) == 1


def test_remove_keeps_unchanged_lookup(session, sent):
    session._execute("""
        CREATE TABLE pairs(id INT, b BIGINT, ba BIGINT[]);
        INSERT INTO pairs VALUES (1,10,[10]), (2,20,[30])
    """)
    t = session.table("pairs")
    sent.clear()
    t.delete(
        (t.id < 3) & (F.expr("round(array_remove(ba, cast(0 as double))[0] * 1)") == t.b)
    ).execute()
    assert stored(session, "pairs", "id") == [(2,)]
    assert sum(sql.startswith("DELETE") for sql in sent) == 1


@pytest.mark.parametrize(
    "operation", ["positive", "negative", "minimum", "cast", "sql_floor", "sql_ceil"]
)
def test_rounded_arithmetic(session, sent, operation):
    check_rounded_arithmetic(session, sent, F, operation)


@pytest.mark.parametrize("fn", ["floor", "ceil"])
@pytest.mark.parametrize(
    "wrapper",
    [
        "round",
        "nullif",
        "cast(round({f}) as bigint)",
        "cast(nullif({f}, 0L) as bigint)",
        "nullif(cast({f} as bigint), 0L)",
        "cast(cast({f} as decimal(20,0)) as bigint)",
        "decimal_again",
        "cast({fn}(rawdec) as bigint)",
        "cast({fn}(cast(rawlong as decimal(22,2))) as bigint)",
        "cast({fn}(cast({f} as decimal(22,2))) as bigint)",
        "cast(nullif({fn}(cast({f} as decimal(22,2))), 0) as bigint)",
        "cast(round({fn}(cast({f} as decimal(22,2)))) as bigint)",
        "cast(array({fn}(cast({f} as decimal(22,2))))[0] as bigint)",
    ],
)
def test_wrapped_long(session, sent, fn, wrapper):
    check_wrapped_long(session, sent, F, fn, wrapper)


def test_long_calculation(session, sent):
    check_long_calculation(session, sent, F)


def test_malformed_json_object_keys(session, sent):
    session._execute("""
        CREATE TABLE docs(id INT, r INT[], k MAP(INT, INT), j VARCHAR);
        INSERT INTO docs VALUES
            (1,[1],MAP {1:1},''),
            (2,[1],MAP {1:1},'{"a":1,"b":2,"c":3}'),
            (3,[0],MAP {1:1},'{"x":1,"y":2,"z":3}'),
            (4,[1],MAP {1:1},'oops'),
            (5,[1],MAP {1:1},NULL)
    """)
    t = session.table("docs")
    sent.clear()
    t.delete((t.r[0] > 0) & (t.k[1] > 0) & ~(F.size(F.json_object_keys(t.j)) != 3)).execute()
    assert stored(session, "docs", "id") == [(1,), (3,), (4,), (5,)]
    assert sum(sql.startswith("DELETE") for sql in sent) == 1


def test_newly_bound_sql_does_not_fall_back_to_unknown_lookup(session, sent):
    session._execute("""
        CREATE TABLE with_inputs(id INT, a INT[], m MAP(INT, INT), v DOUBLE,
            ba BIGINT[], n DECIMAL(24, 2));
        INSERT INTO with_inputs VALUES
            (1,[30],MAP {1:1},9007199254740992,[7],0),
            (2,[7],MAP {1:1},-9007199254740992,[7],999)
    """)
    t = session.table("with_inputs")
    check_stopped(
        session,
        sent,
        "with_inputs",
        lambda: t.update(
            {"n": F.round(F.expr("array_insert(ba, 1, floor(v))[0]") * 1)},
            where=(t.a[0] == 30) & (t.m[1] == 1),
        ),
        "Can't tell if",
    )
    t.update({"n": F.expr("floor(v)")}, where=(t.a[0] == 30) & (t.m[1] == 1)).execute()
    assert stored(session, "with_inputs", "id,n") == [(1, 9007199254740992), (2, 999)]


@pytest.mark.parametrize("parsed", [True, False])
def test_json_keys_read_first_complete_object(session, sent, parsed):
    session._execute("""
        CREATE TABLE docs(id INT, r INT[], k MAP(INT, INT), j VARCHAR);
        INSERT INTO docs VALUES
            (1,[1],MAP {1:1},'{"a":1,"b":2,"c":3,}'),
            (2,[1],MAP {1:1},'{"a":1,"b":2,"c":3}'),
            (3,[0],MAP {1:1},'{"x":1,"y":2,"z":3}'),
            (4,[1],MAP {1:1},'{"a":1,"b":2,"c":3}oops'),
            (5,[1],MAP {1:1},'{"a":1,"b":2,"c":3}{}'),
            (6,[1],MAP {1:1},'{''a'':1,''b'':2,''c'':3}'),
            (7,[1],MAP {1:1},'{"a":1,"b":2,"c":NaN}'),
            (8,[1],MAP {1:1},'{"a":1,"b":2,"c":[0,]}'),
            (9,[1],MAP {1:1},'{"a":1,"b":2,"c":3'),
            (10,[1],MAP {1:1},'{"a":1,"b":2,"c": {"nested": [1,2]}}')
    """)
    t = session.table("docs")
    keys = F.expr("json_object_keys(j)") if parsed else F.json_object_keys(t.j)
    sent.clear()
    t.delete((t.r[0] > 0) & (t.k[1] > 0) & ~(F.size(keys) != 3)).execute()
    assert stored(session, "docs", "id") == [(1,), (3,), (7,), (8,), (9,)]
    assert sum(sql.startswith("DELETE") for sql in sent) == 1


def test_first_json_keys_read_in_transaction(session, sent):
    session._execute("""
        CREATE TABLE documents(id INT, a INT[], m MAP(INT, INT), doc VARCHAR);
        INSERT INTO documents VALUES
            (1, [30], MAP {1:1}, '{"a":1,"b":2,"c":3,}'),
            (2, [30], MAP {1:1}, '{"a":1,"b":2,"c":3}extra'),
            (3, [7], MAP {1:1}, '{"a":1,"b":2,"c":3}')
    """)
    t = session.table("documents")

    def delete():
        gate = (t.a[0] == 30) & (t.m[1] == 1)
        t.delete(gate & ~(F.size(F.json_object_keys(t.doc)) != 3)).execute()

    session._execute("BEGIN")
    try:
        session._execute("INSERT INTO documents VALUES (4, [7], MAP {1:1}, NULL)")
        sent.clear()
        delete()
        assert stored(session, "documents", "id") == [(1,), (3,), (4,)]
    finally:
        session._execute("ROLLBACK")
    assert stored(session, "documents", "id") == [(1,), (2,), (3,)]
    delete()
    assert stored(session, "documents", "id") == [(1,), (3,)]
    assert sum(sql.startswith("DELETE") for sql in sent) == 2


def test_no_json_parser_stops_write(session, sent, monkeypatch):
    session._execute("""
        CREATE TABLE documents(id INT, a INT[], m MAP(INT, INT), doc VARCHAR);
        INSERT INTO documents VALUES (1, [30], MAP {1:1}, '{"a":1,"b":2,"c":3}')
    """)
    t = session.table("documents")
    monkeypatch.setattr(session, "_json_keys_function", None, raising=False)
    check_stopped(
        session,
        sent,
        "documents",
        lambda: t.delete((t.a[0] == 30) & (t.m[1] == 1) & (F.size(F.json_object_keys(t.doc)) == 3)),
        "json_object_keys",
    )


def test_unverified_json_argument(session, sent):
    session._execute("""
        CREATE TABLE documents(id INT, a INT[], m MAP(INT, INT));
        INSERT INTO documents VALUES (1, [30], MAP {1:1})
    """)
    t = session.table("documents")
    check_stopped(
        session,
        sent,
        "documents",
        lambda: t.delete((t.a[0] == 30) & (t.m[1] == 1) & (F.size(F.json_object_keys(t.id)) == 3)),
        "json_object_keys",
    )


@pytest.mark.parametrize("parsed", [True, False])
def test_json_keys_limits(session, sent, parsed):
    # PySpark 4.3 with legacy.sizeOfNull=false. The outer object counts
    # toward the nesting limit. Quoted digits and trailing input do not.
    session._execute("CREATE TABLE docs(id INT, a INT[], m MAP(INT, INT), doc VARCHAR)")
    values = [
        "9" * 999,
        "-" + "9" * 1000,
        "9" * 1001,
        "[" * 998 + "1" + "]" * 998,
        "[" * 999 + "1" + "]" * 999,
        "[" * 1000 + "1" + "]" * 1000,
        '{"x":' * 999 + "0" + "}" * 999,
        '{"x":' * 1000 + "0" + "}" * 1000,
        '"' + "9" * 1001 + '"',
        "9" * 999 + "e+1",
        "9" * 1000 + ".0",
        "0." + "1" * 1000,
        "0.1e" + "9" * 999,
        "1",
    ]
    for i, value in enumerate(values, 1):
        doc = '{"a":' + value + ',"b":2,"c":3}'
        session._conn.execute(
            "INSERT INTO docs VALUES (?,[?],MAP {1:1},?)", [i, 7 if i == len(values) else 30, doc]
        )
    t = session.table("docs")
    keys = F.expr("json_object_keys(doc)") if parsed else F.json_object_keys(t.doc)
    sent.clear()
    t.delete((t.a[0] == 30) & (t.m[1] == 1) & ~(F.size(keys) != 3)).execute()
    assert stored(session, "docs", "id") == [(3,), (6,), (8,), (11,), (13,), (14,)]
    assert sum(sql.startswith("DELETE") for sql in sent) == 1


@pytest.mark.parametrize("parsed", [True, False])
def test_json_field_name_length(session, sent, parsed):
    session._execute("CREATE TABLE docs(id INT, a INT[], m MAP(INT, INT), doc VARCHAR)")
    # Spark measures each decoded field name in UTF-16 code units.
    docs = ['{"' + "x" * length + '":1,"b":2,"c":3}' for length in (49999, 50000, 50001, 60000)] + [
        '{"a":[{"' + "漢" * 50000 + '":1}],"b":2,"c":3}',
        '{"a":[{"' + "漢" * 50001 + '":1}],"b":2,"c":3}',
        '{"' + "🙃" * 25000 + '":1,"b":2,"c":3}',
        '{"' + r"\uD83D\uDE43" * 25001 + '":1,"b":2,"c":3}',
        '{"a":"' + "x" * 60000 + '","b":2,"c":3}',
        '{"a":0,"b":2,"c":3}',
    ]
    for i, doc in enumerate(docs, 1):
        session._conn.execute(
            "INSERT INTO docs VALUES (?,[?],MAP {1:1},?)", [i, 7 if i == len(docs) else 30, doc]
        )
    t = session.table("docs")
    keys = F.expr("json_object_keys(doc)") if parsed else F.json_object_keys(t.doc)
    sent.clear()
    t.delete((t.a[0] == 30) & (t.m[1] == 1) & (F.size(keys) == 3)).execute()
    assert stored(session, "docs", "id") == [(3,), (4,), (6,), (8,), (10,)]
    assert sum(sql.startswith("DELETE") for sql in sent) == 1


@pytest.mark.parametrize("lookup", [False, True])
@pytest.mark.parametrize(
    "operation", ["minimum", "remove", "nested", "floating", "widened", "real"]
)
def test_rounded_transform_elements(session, sent, lookup, operation):
    session._execute("""
        CREATE TABLE prices(id INT, v DOUBLE, va DOUBLE[], a INT[], m MAP(INT,INT), n DECIMAL(24,2));
        INSERT INTO prices SELECT id, v, [v], [IF(id = 3, 7, 30)], MAP {1:1}, NULL
        FROM (VALUES
            (1, 576460752303423616::DOUBLE), (2, -576460752303423616::DOUBLE), (3, 42),
            (4, 9223372036854774784::DOUBLE), (5, -9223372036854774784::DOUBLE)
        ) t(id,v)
    """)
    t = session.table("prices")
    values = F.transform(t.va, lambda v: F.floor(v))
    if operation == "minimum":
        item = F.array_min(F.array_compact(values))
    elif operation == "floating":
        item = F.array_min(F.array_compact(F.transform(t.va, lambda v: v)))
    elif operation == "widened":
        item = F.array_remove(values, 0.0)[0]
    elif operation == "real":
        item = F.expr("array_remove(transform(va, x -> floor(x)), cast(0 as float))[0]")
    elif operation == "remove":
        item = F.array_remove(values, 0)[0]
    else:
        item = F.transform(t.va, lambda y: F.array_remove(F.array(F.floor(y)), 0)[0])[0]
    gate = (t.a[0] == 30) & (t.m[1] == 1) if lookup else t.id != 3
    sent.clear()
    if operation not in ("minimum", "floating") and SQLGLOT_VERSION < (30, 34):
        check_stopped(
            session,
            sent,
            "prices",
            lambda: t.update({"n": F.round(item * 1)}, where=gate),
            "array_remove",
        )
        return
    t.update({"n": F.round(item * 1)}, where=gate).execute()
    # Spark keeps the rounded LONG with an integral removal argument.
    # A DOUBLE argument gives the same type as starting with DOUBLE elements.
    if operation == "real":
        amount, limit = 576460752303423490, 9223372036854776000
    elif operation in ("floating", "widened"):
        amount, limit = 576460752303423620, 9223372036854774800
    else:
        amount, limit = 576460752303423616, 9223372036854774784
    assert stored(session, "prices", "id,n") == [
        (1, amount),
        (2, -amount),
        (3, None),
        (4, limit),
        (5, -limit),
    ]
    assert sum(s.startswith("UPDATE") for s in sent) == 1


@pytest.mark.parametrize("lookup", [False, True])
@pytest.mark.parametrize("parsed", [False, True])
@pytest.mark.parametrize("inside", [False, True])
def test_remove_at_transform_boundary(session, sent, lookup, parsed, inside):
    session._execute("""
        CREATE TABLE prices(id INT, a INT[], m MAP(INT, INT), ba BIGINT[], n DECIMAL(24,2));
        INSERT INTO prices SELECT id, [IF(id=5, 7, 30)], MAP {1:1}, [b], NULL
        FROM (VALUES (1, 9007199254740991), (2, 9007199254740997),
                     (3, -9007199254740991), (4, -9007199254740997), (5, 42)) AS pairs(id,b)
    """)
    t = session.table("prices")
    if inside:
        value = (
            F.expr("round(transform(ba, x -> array_remove(array(x), cast(0 as double))[0])[0] * 1)")
            if parsed
            else F.round(F.transform(t.ba, lambda x: F.array_remove(F.array(x), 0.0)[0])[0] * 1)
        )
    else:
        value = (
            F.expr("round(array_remove(transform(ba, x -> x), cast(0 as double))[0] * 1)")
            if parsed
            else F.round(F.array_remove(F.transform(t.ba, lambda x: x), 0.0)[0] * 1)
        )
    gate = (t.a[0] == 30) & (t.m[1] == 1) if lookup else t.id != 5
    if SQLGLOT_VERSION < (30, 34):
        check_stopped(
            session, sent, "prices", lambda: t.update({"n": value}, where=gate), "array_remove"
        )
        return
    sent.clear()
    t.update({"n": value}, where=gate).execute()
    assert stored(session, "prices", "id,n") == [
        (1, Decimal("9007199254740991.00")),
        (2, Decimal("9007199254740996.00")),
        (3, Decimal("-9007199254740991.00")),
        (4, Decimal("-9007199254740996.00")),
        (5, None),
    ]
    assert sum(sql.startswith("UPDATE") for sql in sent) == 1
