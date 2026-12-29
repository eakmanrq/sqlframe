"""
Which rows and values UPDATE, DELETE and MERGE write if they look something up in an array or JSON.
The expected rows are written by hand.
"""

from importlib.metadata import version

import psycopg2
import pytest
from sqlglot import Dialect

from sqlframe.base.table import WhenMatched, WhenNotMatched
from sqlframe.postgres import PostgresSession
from sqlframe.postgres import functions as F
from tests.statement_checks import (
    READS_TYPES,
    check,
    check_refused,
    get_statements,
    record_sql,
    stored,
)

pytest_plugins = ["tests.integration.fixtures"]
pytestmark = [
    pytest.mark.postgres,
    pytest.mark.local,
    pytest.mark.xdist_group("postgres_tests"),
]

# If the type of `x` is unknown, SQLGlot writes `x[1]` as it is since 30.41, which is right for JSON.
# Before, it writes `x[2]`, which is right for an array.
UNKNOWN_IS_JSON = tuple(map(int, version("sqlglot").split(".")[:2])) >= (30, 41)


def nested(id, dimensions, place=""):
    """Each element says where it is: '201' is `[0][1]` in row 2."""
    if not dimensions:
        return f"{id}{place}"
    return [nested(id, dimensions - 1, f"{place}{i}") for i in (0, 1)]


def as_json(value):
    return str(value).replace("'", "")


def create_table(session, name, ids):
    # Postgres reports `text[][]` and `text[][][]` as `text[]`.
    rows = " UNION ALL ".join(
        f"SELECT {id} AS id, 0 AS x, ARRAY{nested(id, 1)} AS v1, ARRAY{nested(id, 2)} AS v2, "
        f"ARRAY{nested(id, 3)} AS v3, '{as_json(nested(id, 2))}'::JSONB AS j, "
        f"ARRAY{[as_json(value) for value in nested(id, 2)]}::JSONB[] AS js, "
        f"ARRAY{nested(id, 2)}::JSONB[] AS js2"
        for id in ids
    )
    session._execute(f"CREATE TABLE {name} AS {rows}")


@pytest.fixture
def tables(postgres_session: PostgresSession):
    create_table(postgres_session, "target", [1, 2])
    create_table(postgres_session, "source", [1, 2, 3])
    return postgres_session.table("target"), postgres_session.table("source")


# (the element, the same in Postgres, where it is)
LOOKUPS = {
    "one dimension": (lambda t: t["v1"][1], "v1[2]", "1"),
    "two dimensions": (lambda t: t["v2"][0][1], "v2[1][2]", "01"),
    "two dimensions, second row": (lambda t: t["v2"][1][0], "v2[2][1]", "10"),
    "three dimensions": (lambda t: t["v3"][0][1][1], "v3[1][2][2]", "011"),
    "three dimensions, second row": (lambda t: t["v3"][1][0][1], "v3[2][1][2]", "101"),
    "json": (lambda t: t["j"][0][1], "j[0][1]", "01"),
    "json in array": (lambda t: t["js"][0].cast("jsonb")[1], "(js[1]::JSONB)[1]", "01"),
    "json in two dimensions": (lambda t: t["js2"][0][1], "js2[1][2]", "01"),
}


@pytest.mark.parametrize("lookup, native, place", LOOKUPS.values(), ids=LOOKUPS)
def test_lookup(postgres_session, tables, lookup, native, place):
    target, source = tables
    number = lambda df: lookup(df).cast("int") + 0
    one, two, three = (int(f"{id}{place}") for id in (1, 2, 3))
    assert stored(postgres_session, "target", f"({native})::TEXT::INT") == [(one,), (two,)]

    target.update({"x": number(target)}, where=number(target) == one).execute()
    assert stored(postgres_session, "target") == [(1, one), (2, 0)]

    clauses = [
        WhenMatched(number(source) == two).update({"x": number(source)}),
        WhenNotMatched(number(source) == three).insert({"id": source["id"], "x": number(source)}),
    ]
    on = (target["id"] == source["id"]) & (number(target) == two)
    target.merge(source, on, clauses).execute()
    assert stored(postgres_session, "target") == [(1, one), (2, two), (3, three)]

    target.delete(number(target) == two).execute()
    assert stored(postgres_session, "target") == [(1, one), (3, three)]


@pytest.mark.parametrize("lookup, native, place", LOOKUPS.values(), ids=LOOKUPS)
def test_lookup_in_source_of_merge(postgres_session, tables, lookup, native, place):
    target, source = tables
    source = source.select("id", lookup(source).cast("int").alias("y"))

    clause = WhenMatched(source["id"] == 2).update({"x": source["y"]})
    target.merge(source, target["id"] == source["id"], [clause]).execute()

    assert stored(postgres_session, "target") == [(1, 0), (2, int(f"2{place}"))]


# `a[0]` in Python, `a[1]` in Postgres and `j[0]` in both are 'one' in row 1, and the next in row 2.
WORDS = """SELECT id, 0 AS x, ARRAY[first, second] AS a, JSONB_BUILD_ARRAY(first, second) AS j
FROM (VALUES (1, 'one', 'two'), (2, 'two', 'one'), (3, 'three', 'four')) AS v(id, first, second)"""
# Postgres computes some lists from these differently than Spark. It only knows the dimensions of `v`
# if the table is created with them.
LISTS_TYPES = "id INT, x INT, a INT[], b INT[], v INT[][], n INT, j JSONB"
LISTS = """SELECT * FROM (VALUES
    (1, 0, ARRAY[30, 10, 20], ARRAY[1, 2], ARRAY[[10, 20], [30, 40]], 1, '["one"]'::JSONB),
    (4, 0, NULL, ARRAY[5, 6], ARRAY[[1, 2], [3, 4]], NULL, NULL),
    (9, 0, ARRAY[700, 800, 900], ARRAY[701, NULL], ARRAY[[70, 80], [90, 11]], NULL, NULL)
) AS v(id, x, a, b, v, n, j)"""


@pytest.fixture
def session(postgres_session):
    run = postgres_session._execute
    run(f"CREATE TABLE orders AS {WORDS}")
    run("CREATE TABLE unread AS SELECT * FROM orders")
    # The same names as in `unread`, but other types
    run("CREATE TABLE swapped AS SELECT id, x, j AS a, a AS j FROM orders")
    run(f"CREATE TABLE lists ({LISTS_TYPES})")
    run(f"INSERT INTO lists {LISTS}")
    # SQLFrame doesn't know what this returns.
    run("CREATE FUNCTION same(value ANYELEMENT) RETURNS ANYELEMENT LANGUAGE sql AS 'SELECT value'")
    postgres_session._conn.commit()
    return postgres_session


@pytest.fixture
def sent(session, monkeypatch):
    return record_sql(session, monkeypatch)


# (table, condition, the ids of the rows that have to change)
KNOWN = {
    "array": ("orders", lambda t: t["a"][1] == "one", [2]),
    "json": ("orders", lambda t: t["j"][1] == '"one"', [2]),
    "array and json": ("orders", lambda t: (t["a"][0] == "one") & (t["j"][0] == '"one"'), [1]),
    # `a` belongs to `unread` in the subqueries. The statement's own `a` is JSON.
    "in": ("swapped", lambda t: F.expr("id IN (SELECT id FROM unread WHERE a[1] = 'one')"), [2]),
    "json in subquery": (
        "swapped",
        lambda t: F.expr("id IN (SELECT id FROM unread WHERE j[1] = '\"one\"')"),
        [2],
    ),
    "scalar": (
        "swapped",
        lambda t: F.expr("id = (SELECT MIN(id) FROM unread WHERE a[1] = 'one')"),
        [2],
    ),
    "scalar array": (
        "swapped",
        lambda t: F.expr("(SELECT a FROM unread AS u WHERE u.id = swapped.id)[1] = 'one'"),
        [2],
    ),
    "array and json in subquery": (
        "swapped",
        lambda t: (
            (t["j"][0] == "one")
            & F.expr("id IN (SELECT id FROM unread WHERE a[1] = 'two' AND j[0] = '\"one\"')")
        ),
        [1],
    ),
    "column of statement in subquery": (
        "swapped",
        lambda t: F.expr(
            "EXISTS(SELECT 1 FROM unread AS u WHERE u.id = swapped.id AND swapped.j[1] = 'one')"
        ),
        [2],
    ),
    # The way out if the type is unknown
    "cast to array": ("orders", lambda t: F.expr("CAST(same(a) AS TEXT[])[1] = 'one'"), [2]),
    "cast to json": ("orders", lambda t: F.expr("CAST(same(j) AS JSONB)[1] = '\"one\"'"), [2]),
}


@pytest.mark.parametrize("table, condition, ids", KNOWN.values(), ids=KNOWN)
def test_known_type(session, table, condition, ids):
    check(session, table, condition, ids)


# SQLFrame leaves these as `main` had them, because it doesn't know the type. This can miss a row.
# (condition, the ids that change since SQLGlot 30.41, and the ones before)
UNKNOWN = {
    "array": (lambda t: F.expr("(same(a))[1] = 'one'"), [1], [2]),
    "json": (lambda t: F.expr("(same(j))[1] = '\"one\"'"), [2], []),
    # A known and an unknown lookup. Spark finds no row with the first two conditions, and row 1
    # with the others. If only one of the lookups changed, the statement could write a wrong row.
    "array and other array": (
        lambda t: (t["a"][0] == "one") & F.expr("(same(a))[1] = 'one'"),
        [],
        [],
    ),
    "json and other json": (
        lambda t: (t["j"][0] == '"one"') & F.expr("(same(j))[0] = '\"two\"'"),
        [],
        [],
    ),
    "array and same array": (
        lambda t: (t["a"][0] == "one") & F.expr("(same(a))[1] = 'two'"),
        [],
        [1],
    ),
    "json and same json": (
        lambda t: (t["j"][0] == '"one"') & F.expr("(same(j))[1] = '\"two\"'"),
        [1],
        [],
    ),
}


@pytest.mark.parametrize("condition, ids, ids_before", UNKNOWN.values(), ids=UNKNOWN)
def test_unknown_type_leaves_statement_as_before(session, condition, ids, ids_before):
    check(session, "orders", condition, ids if UNKNOWN_IS_JSON else ids_before)


@pytest.mark.parametrize("unknown", ["on", "condition", "value", "source"])
def test_merge_with_known_and_unknown_type(session, unknown):
    # Spark stores 'two' in row 1. Reading only some of these lookups right would be worse than none.
    def lookup(name, position, place):
        return F.expr(f"(same({name}))[{position}]") if place == unknown else F.col(name)[position]

    session._execute("ALTER TABLE orders ALTER x TYPE TEXT")
    target, source = session.table("orders"), session.table("unread")
    source = source.select("id", F.col("a").alias("b"), lookup("a", 0, "source").alias("first"))
    on = (target["id"] == source["id"]) & (lookup("a", 0, "on") == "one")
    condition = (lookup("b", 0, "condition") == "one") & (F.col("first") == "one")
    clause = WhenMatched(condition).update({"x": lookup("b", 1, "value")})

    target.merge(source, on, [clause]).execute()

    expected = "0" if UNKNOWN_IS_JSON else "two"
    assert stored(session, "orders") == [(1, expected), (2, "0"), (3, "0")]


def changed_lookups(t):
    # SQLGlot writes `a[0]` differently since 30.41, and `j[0]` before.
    return (t["a"][0] == 30) & (t["j"][0] == '"one"')


# Postgres selects other rows than Spark with these. Most only differ if a list, or an element in it,
# is NULL.
# (condition, a part of the error, the ids that the statement changes without other lookups)
DIFFERENT = {
    "size of slice": (lambda t: F.size(F.slice(t["a"], 1, 1)) == 1, "`slice`", []),
    "size of concat": (lambda t: F.size(F.concat(t["a"], t["b"])) == 2, "`concat`", [4]),
    "array_position is 0": (
        lambda t: F.array_position(t["a"], 5) == 0,
        "`array_position`",
        [1, 4, 9],
    ),
    "not arrays_overlap": (
        lambda t: ~F.arrays_overlap(t["b"], F.array(F.lit(5))),
        "`arrays_overlap`",
        [1, 9],
    ),
    "array_remove of NULL": (
        lambda t: F.size(F.array_remove(t["a"], t["n"])) == 3,
        "`array_remove`",
        [1, 9],
    ),
    "element_at from end": (lambda t: F.element_at(t["a"], -1) == 20, "position below 0", []),
    "less than": (lambda t: t["b"] < F.array(F.lit(701), F.lit(5)), "another order", [1, 4]),
    "list as text": (lambda t: t["a"].cast("string") == "{30,10,20}", "as text", [1]),
    # Spark compares `[20, 5]` with the rows of the array, and Postgres 20 and 5 with all elements.
    "two dimensions": (
        lambda t: F.arrays_overlap(t["v"], F.array(F.array(F.lit(20), F.lit(5)))),
        "all elements",
        [1],
    ),
}


@pytest.mark.parametrize("condition, reason, ids", DIFFERENT.values(), ids=DIFFERENT)
def test_condition_that_could_select_other_rows(session, sent, condition, reason, ids):
    changing = lambda t: changed_lookups(t) & condition(t)
    check_refused(session, sent, "lists", changing, reason)
    # An unknown type elsewhere leaves the lookups as before, but it doesn't make this one safe.
    unknown = lambda t: changing(t) & F.expr("(same(a))[1] = 10")
    check_refused(session, sent, "lists", unknown, reason)

    # Without a lookup, or with element_at(), the statement is the same as before and still runs.
    check(session, "lists", condition, ids)


# Postgres selects other rows than Spark with these, now that they get the right position.
# (condition, a part of the error, the ids that the statement changes before SQLGlot 30.41)
RISKY = {
    # This is 30 in Spark, and Postgres would read the 10 from `v[1][1]`.
    "position from column": (lambda t: t["v"][t["n"]][0] == 10, "plain numbers", [1]),
    # No list has four elements, but in Postgres `a[3:5][2]` is a slice with two dimensions.
    "position in slice": (
        lambda t: F.slice(t["a"], 3, 2)[1].isNotNull(),
        "another dimension",
        [1, 9],
    ),
    "row of array": (lambda t: t["v"][0].isNull(), "two dimensions", [1, 4, 9]),
}


@pytest.mark.parametrize("condition, reason, ids_before", RISKY.values(), ids=RISKY)
def test_condition_with_lookup_that_could_select_other_rows(
    session, sent, condition, reason, ids_before
):
    changing = lambda t: changed_lookups(t) & condition(t)
    check_refused(session, sent, "lists", changing, reason)
    if UNKNOWN_IS_JSON:
        check_refused(session, sent, "lists", condition, reason)
    else:
        # SQLGlot already wrote these lookups like this before, so the statement still runs.
        check(session, "lists", condition, ids_before)


# Next to a lookup that changes, Spark and Postgres select row 1 with these.
SAFE = {
    "element_at": lambda t: F.element_at(t["a"], 3) == 20,
    "array_contains": lambda t: F.array_contains(t["a"], 20),
    "array_position": lambda t: F.array_position(t["a"], 10) == 2,
    "arrays_overlap": lambda t: F.arrays_overlap(t["a"], F.array(F.lit(20))),
    "array_remove": lambda t: F.size(F.array_remove(t["a"], 10)) == 2,
    "array_append": lambda t: F.size(F.array_append(t["a"], 7)) == 4,
    "array_max": lambda t: F.array_max(t["a"]) == 30,
    "array_min": lambda t: F.array_min(t["a"]) == 10,
    "concat of text": lambda t: F.concat(t["a"][0].cast("string"), F.lit("!")) == "30!",
    "two dimensions": lambda t: t["v"][1][0] == 30,
    "two dimensions with cast": lambda t: t["v"].cast("array<array<int>>")[1][0] == 30,
    "not NULL": lambda t: t["v"].isNotNull() & t["a"][1].isNotNull(),
}


@pytest.mark.parametrize("condition", SAFE.values(), ids=SAFE)
def test_condition_that_selects_the_same_rows_as_spark(session, condition):
    check(session, "lists", lambda t: changed_lookups(t) & condition(t), [1])


# `c[1]` is 20 in row 1 of both. A lookup for the other type finds it in row 2 or nowhere.
ARRAYS = (
    "SELECT * FROM (VALUES (1, 0, ARRAY[10, 20]), (2, 0, ARRAY[20, 10]), (3, 0, ARRAY[70])) "
    "AS v(id, x, c)"
)
JSONS = (
    "SELECT * FROM (VALUES (1, 0, '[10, 20]'::JSONB), (2, 0, '[20, 10]'), (3, 0, '[70]')) "
    "AS v(id, x, c)"
)
OLD_AND_NEW = pytest.mark.parametrize(
    "old, new", [(ARRAYS, JSONS), (JSONS, ARRAYS)], ids=["array", "json"]
)
IS_20 = lambda t: t["c"][1].cast("int") == 20


def recreate(session, rows):
    session._execute(f"DROP TABLE changing; CREATE TABLE changing AS {rows}")


def overwrite(session, rows):
    session._execute(f"CREATE TABLE new_rows AS {rows}")
    session.table("new_rows").write.mode("overwrite").saveAsTable("changing")


def replace_column(session, rows):
    session._execute(
        f"CREATE TABLE new_rows AS {rows}; ALTER TABLE changing DROP c; "
        f"ALTER TABLE changing ADD c {'JSONB' if rows == JSONS else 'INT[]'}; "
        "UPDATE changing SET c = new_rows.c FROM new_rows WHERE changing.id = new_rows.id"
    )


def shadow(session, rows):
    session._execute(f"CREATE TEMP TABLE changing AS {rows}")


@OLD_AND_NEW
@pytest.mark.parametrize("change", [recreate, overwrite, replace_column, shadow])
def test_type_changed_after_table_was_read(postgres_session, change, old, new):
    session = postgres_session
    session._execute(f"CREATE TABLE changing AS {old}")
    before = session.table("changing")
    before.delete(before["c"][1].cast("int") == 99).execute()

    change(session, new)

    before.update({"x": before["c"][1].cast("int") + 0}, where=IS_20(before)).execute()
    assert stored(session, "changing") == [(1, 20), (2, 0), (3, 0)]
    check(session, "changing", IS_20, [1])


@OLD_AND_NEW
def test_type_changed_after_statement_was_built(postgres_session, old, new):
    session = postgres_session
    session._execute(f"CREATE TABLE changing AS {old}")
    for statement in list(get_statements(session, "changing", IS_20)):
        recreate(session, new)
        statement.execute()
        rows = stored(session, "changing")
        assert [id for id in (1, 2, 3) if (id, 0) not in rows] == [1]


@OLD_AND_NEW
@pytest.mark.parametrize(
    "table, other",
    [
        ("orders", "staging.orders"),
        ("staging.orders", "orders"),
        ("Archive.Orders", "staging.orders"),
    ],
)
def test_other_table_with_the_same_name(postgres_session, table, other, old, new):
    session = postgres_session
    session._execute("CREATE SCHEMA staging; CREATE SCHEMA archive")
    session._execute(f"CREATE TABLE {other} AS {old}")
    session._execute(f"CREATE TABLE {table} AS {new}")
    session.table(other)

    def condition(df):
        # The other table's `c[1]` is 20 in the same row.
        in_other = f"id IN (SELECT o.id FROM {other} AS o WHERE CAST(o.c[1] AS INT) = 20)"
        return IS_20(df) & F.expr(in_other)

    check(session, table, condition, [1])
    assert stored(session, other) == [(1, 0), (2, 0), (3, 0)]


@OLD_AND_NEW
def test_unqualified_name_in_other_schema(postgres_session, old, new):
    session = postgres_session
    session._execute(f"CREATE TABLE changing AS {old}")
    session._execute(f"CREATE SCHEMA staging; CREATE TABLE staging.changing AS {new}")
    session.table("changing")
    session.catalog.setCurrentDatabase("staging")

    check(session, "changing", IS_20, [1])

    assert stored(session, "public.changing") == [(1, 0), (2, 0), (3, 0)]


@OLD_AND_NEW
def test_merge_of_two_tables_with_the_same_name(postgres_session, old, new):
    session = postgres_session
    session._execute(f"CREATE TABLE changing AS {old}")
    session._execute(f"CREATE SCHEMA staging; CREATE TABLE staging.changing AS {new}")
    target, source = session.table("changing"), session.table("staging.changing")

    value = source["c"][1].cast("int") + target["c"][1].cast("int")
    clause = WhenMatched(IS_20(source)).update({"x": value})
    target.merge(source, (target["id"] == source["id"]) & IS_20(target), [clause]).execute()

    assert stored(session, "changing") == [(1, 40), (2, 0), (3, 0)]


@pytest.mark.parametrize(
    "table, prepare, message",
    [
        ("changing", "DROP TABLE changing", 'relation "changing" does not exist'),
        ("changing", "SET ROLE limited", "permission denied for table changing"),
        ("staging.changing", "SET ROLE limited", "permission denied for schema staging"),
    ],
    ids=["missing", "no permission for table", "no permission for schema"],
)
def test_table_that_the_session_cannot_read(postgres_session, table, prepare, message):
    session = postgres_session
    # The same names with another type, which must not be used instead
    session._execute(f"CREATE TABLE changing AS {ARRAYS}")
    session._execute(f"CREATE SCHEMA staging; CREATE TABLE staging.changing AS {JSONS}")
    tables = {name: session.table(name) for name in ("changing", "staging.changing")}
    session._execute(f"CREATE ROLE limited; SAVEPOINT before; {prepare}")

    with pytest.raises(psycopg2.ProgrammingError, match=message):
        tables[table].delete(IS_20(tables[table])).execute()

    session._execute("ROLLBACK TO before")
    for name in tables:
        assert stored(session, name) == [(1, 0), (2, 0), (3, 0)]


@pytest.mark.parametrize(
    "condition, tables",
    [
        (lambda t: t["x"] == 0, []),
        # Postgres reads this in the same way for every type.
        (lambda t: F.element_at(t["a"], 1) == "one", []),
        (lambda t: (t["a"][0] == "one") & (t["j"][0] == '"one"'), ["orders"]),
        (
            lambda t: F.expr("id IN (SELECT id FROM unread WHERE a[0] = 'one')"),
            ["orders", "unread"],
        ),
    ],
)
def test_types_are_only_read_if_needed(session, sent, condition, tables):
    df = session.table("orders")
    sent.clear()
    delete = df.delete(condition(df))
    assert sent == []

    delete.execute()

    *reads, statement = sent
    assert statement.startswith("DELETE")
    assert all(sql.startswith(READS_TYPES) for sql in reads)
    assert (
        sorted(table for table in ("orders", "unread") for sql in reads if table in sql) == tables
    )


@pytest.mark.parametrize(
    "condition",
    ["a[1] = 'one'", "j[0] = '\"one\"'", "(same(a))[1] = 'one'", "(same(j))[0] = '\"one\"'"],
)
def test_condition_in_sql_of_postgres(session, condition):
    session.input_dialect = Dialect.get_or_raise("postgres")
    session._cur.execute(f"SELECT id FROM orders WHERE {condition}")
    assert session._cur.fetchall() == [(1,)]
    check(session, "orders", lambda t: F.expr(condition), [1])
    # Next to lookups in Python, which are the same as in Spark for every dialect
    lookups = lambda t: (t["a"][0] != "three") & (t["j"][0] != '"three"')
    check(session, "unread", lambda t: lookups(t) & F.expr(condition), [1])
