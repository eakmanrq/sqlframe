"""
Which rows and values UPDATE, DELETE and MERGE write if they look something up in an array or JSON.
The expected rows are written by hand.
"""

import datetime
import re
from importlib.metadata import version

import psycopg2
import pytest
from sqlglot import Dialect

from sqlframe.base.table import WhenMatched, WhenNotMatched, WhenNotMatchedBySource
from sqlframe.postgres import PostgresSession
from sqlframe.postgres import functions as F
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
    # Postgres reports `int[][]` and `int[][][]` as `int[]` on CTAS.
    rows = " UNION ALL ".join(
        f"SELECT {id} AS id, 0 AS x, ARRAY{nested(id, 1)}::INT[] AS v1, "
        f"ARRAY{nested(id, 2)}::INT[] AS v2, ARRAY{nested(id, 3)}::INT[] AS v3, "
        f"'{as_json(nested(id, 2))}'::JSONB AS j, "
        f"ARRAY{[as_json(value) for value in nested(id, 2)]}::JSONB[] AS js, "
        f"ARRAY{nested(id, 2)}::JSONB[] AS js2, "
        f"ARRAY{[[as_json(value) for value in row] for row in nested(id, 3)]}::JSONB[] AS js3"
        for id in ids
    )
    session._execute(f"CREATE TABLE {name} AS {rows}")


@pytest.fixture
def tables(postgres_session: PostgresSession):
    create_table(postgres_session, "target", [1, 2])
    create_table(postgres_session, "source", [1, 2, 3])
    return postgres_session.table("target"), postgres_session.table("source")


def place_in_json(t):
    return t["js2"][0][1].cast("int") - t["id"] * 100  # Always 1.


# (the element, the same in Postgres, where it is)
LOOKUPS = {
    "one dimension": (lambda t: t["v1"][1], "v1[2]", "1"),
    "two dimensions": (lambda t: t["v2"][0][1], "v2[1][2]", "01"),
    "two dimensions, second row": (lambda t: t["v2"][1][0], "v2[2][1]", "10"),
    "three dimensions": (lambda t: t["v3"][0][1][1], "v3[1][2][2]", "011"),
    "three dimensions, second row": (lambda t: t["v3"][1][0][1], "v3[2][1][2]", "101"),
    "json": (lambda t: t["j"][0][1], "j[0][1]", "01"),
    "json in array": (lambda t: t["js"][0].cast("jsonb")[1], "(js[1]::JSONB)[1]", "01"),
    "json in array without a cast": (lambda t: t["js"][0][1], "(js[1])[1]", "01"),
    "json in two dimensions": (lambda t: t["js2"][0][1], "js2[1][2]", "01"),
    "json in json in two dimensions": (lambda t: t["js3"][1][0][1], "(js3[2][1])[1]", "101"),
    "json without a binary type": (
        lambda t: t["js"].cast("array<json>")[0][1].cast("string"),
        "(js[1])[1]",
        "01",
    ),
    "json in array at a place from json": (
        lambda t: t["js"][place_in_json(t) - 1][place_in_json(t)],
        "(js[1])[1]",
        "01",
    ),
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
LISTS_TYPES = (
    "id INT, x INT, a INT[], b INT[], v INT[][], n INT, j JSONB, f FLOAT8[], s TEXT[], words TEXT"
)
LISTS = """VALUES
    (1, 0, ARRAY[30, 10, 20], ARRAY[1, 2], ARRAY[[10, 20], [30, 40]], 1, '["one"]'::JSONB,
        ARRAY[3.5, 9], ARRAY['a'], 'x,y'),
    (4, 0, NULL, ARRAY[5, 6], ARRAY[[1, 2], [3, 4]], NULL, NULL, ARRAY[2.7, 9], ARRAY['ab'], 'x,y,'),
    (9, 0, ARRAY[700, 800, 900], ARRAY[701, NULL], ARRAY[[70, 80], [90, 11]], NULL, NULL,
        ARRAY[3, 9], ARRAY['b'], 'x')"""
JANUARY_1 = F.lit("2024-01-01").cast("date")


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
    # Explicit casts to array and JSON
    "cast to array": ("orders", lambda t: F.expr("CAST(a AS TEXT[])[1] = 'one'"), [2]),
    "cast to json": ("orders", lambda t: F.expr("CAST(j AS JSONB)[1] = '\"one\"'"), [2]),
}


@pytest.mark.parametrize("table, condition, ids", KNOWN.values(), ids=KNOWN)
def test_known_type(session, table, condition, ids):
    check(session, table, condition, ids)


# Python's `a[1]` is '30' and `j[1]` is 'one' in row 1. If the two lookups swap their types, they are
# in row 2.
NESTED = """SELECT * FROM (VALUES
    (1, 0, ARRAY['10', '30'], '["-", "one", "two"]'::JSONB),
    (2, 0, ARRAY['30', '10'], '["-", "two", "one"]'::JSONB)
) AS v(id, x, a, j)"""
# (a lookup that contains another one, one of another type)
MIXED = {
    "concat": (
        lambda t: F.concat(F.array(t["a"][1]), F.array(F.lit("-")))[0] == "30",
        lambda t: F.upper(F.lower(t["j"][1].cast("string"))) == '"ONE"',
    ),
    "cast": (
        lambda t: F.expr("CAST(array(a[1]) AS ARRAY<STRING>)[0] = '30'"),
        lambda t: F.upper(F.lower(t["j"][1].cast("string"))) == '"ONE"',
    ),
    "case": (
        lambda t: F.expr("CASE WHEN id > 0 THEN array(a[1]) END[0] = '30'"),
        lambda t: F.trim(F.upper(F.lower(t["j"][1].cast("string")))) == '"ONE"',
    ),
    "json in concat": (
        lambda t: F.concat(F.array(t["j"][1].cast("string")), F.array(F.lit("-")))[0] == '"one"',
        lambda t: F.trim(F.trim(F.upper(F.lower(t["a"][1])))) == "30",
    ),
}


@pytest.mark.parametrize("is_swapped", [False, True], ids=["in order", "swapped"])
@pytest.mark.parametrize("kind", ["update", "delete"])
@pytest.mark.parametrize("first, second", MIXED.values(), ids=MIXED)
def test_lookups_of_several_types(session, first, second, kind, is_swapped):
    session._execute(f"CREATE TABLE nested AS {NESTED}")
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
    session._execute(f"CREATE TABLE nested AS {NESTED}")
    check(session, "nested", lambda t: first(t) & second(t), [1])


@pytest.mark.parametrize("j_type", ["jsonb", "int[]"])
@pytest.mark.parametrize("js_type", ["jsonb[]", "text[]"])
def test_lookup_in_cast_next_to_lookup_of_other_type(session, js_type, j_type):
    # In row 1, `js[1]` is '[5, 6]' and `j[1]` is 30. If the lookups swap their types, the condition
    # is only true for row 2.
    j = lambda numbers: f"'[{numbers}]'" if j_type == "jsonb" else f"ARRAY[{numbers}]"
    session._execute(
        f"CREATE TABLE pairs (id INT, x INT, js {js_type}, j {j_type}); INSERT INTO pairs VALUES "
        f"(1, 0, ARRAY['[1, 2]', '[5, 6]']::{js_type}, {j('0, 30, 10')}), "
        f"(2, 0, ARRAY['[5, 6]', '[1, 2]']::{js_type}, {j('0, 10, 30')}), "
        f"(9, 0, ARRAY['[7]', '[8]']::{js_type}, {j('700, 800')})"
    )
    in_cast = lambda t: F.element_at(t["js"][1].cast("jsonb"), F.lit(1)).cast("int")
    other = lambda t: t["j"][1].cast("int")

    pairs = session.table("pairs")
    pairs.update({"x": in_cast(pairs) + other(pairs)}, where=pairs["id"] < 9).execute()
    assert stored(session, "pairs") == [(1, 36), (2, 12), (9, 0)]
    check(session, "pairs", lambda t: (in_cast(t) == 6) & ~(other(t) != 30), [1])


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
    "array_position is 0 as text": (
        lambda t: F.array_position(t["a"], 5) == "0",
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
    "size of split": (
        lambda t: F.size(F.split(F.lit("a,b,c"), ",", 2)) == 3,
        "limit of `split`",
        [1, 4, 9],
    ),
    "element of split": (
        lambda t: F.array_contains(F.split(F.lit("a,b,c"), ",", 2), "b"),
        "limit of `split`",
        [1, 4, 9],
    ),
    "element_at from end": (lambda t: F.element_at(t["a"], -1) == 20, "position below 0", []),
    "less than": (lambda t: t["b"] < F.array(F.lit(701), F.lit(5)), "another order", [1, 4]),
    # SQLFrame writes array_min() as a subquery. `a` and `b` are still the statement's columns.
    "less than in subquery": (
        lambda t: F.array_min(F.expr("least(a, b)")) == 1,
        "another order",
        [1],
    ),
    "list as text": (lambda t: t["a"].cast("string") == "{30,10,20}", "as text", [1]),
    # Spark compares `[20, 5]` with the rows of the array, and Postgres 20 and 5 with all elements.
    "two dimensions": (
        lambda t: F.arrays_overlap(t["v"], F.array(F.array(F.lit(20), F.lit(5)))),
        "all elements",
        [1],
    ),
    # Spark returns another element after a comma at the end, so it doesn't select 4 in these two.
    "split after a comma": (
        lambda t: F.size(F.split(t["words"], "(?<=,)")) == 2,
        "an empty text",
        [1, 4],
    ),
    "split between words": (
        lambda t: F.size(F.split(t["words"], r"\B")) == 1,
        "an empty text",
        [1, 4, 9],
    ),
    # Spark selects 1 and 4.
    "split at a word": (
        lambda t: F.size(F.split(t["words"], r"\by")) == 2,
        "the edge of a word",
        [],
    ),
    # Spark selects none, because it splits by the first alternative, so that " b" is left.
    "split by the longest match": (
        lambda t: F.array_contains(F.split(F.lit("a, b"), ",|, "), "b"),
        "the longest match",
        [1, 4, 9],
    ),
    "split before a line break": (
        lambda t: F.array_contains(F.split(F.lit("a-b\nc"), "-.*"), ""),
        "treat line breaks in another way",
        [1, 4, 9],
    ),
    "split case-insensitively": (
        lambda t: F.size(F.split(F.lit("a,b"), "(?i),")) == 2,
        "uppercase and lowercase",
        [1, 4, 9],
    ),
    # Spark rounds halves away from zero and selects 4 and 9.
    "round of a double in SQL": (
        lambda t: F.expr("round(element_at(f, 1) - 1.0) = 2"),
        "to the even number",
        [1, 4, 9],
    ),
    "cast of round in SQL": (
        lambda t: F.expr("CAST(round(element_at(f, 1) - 1.0) AS INT) = 2"),
        "to the even number",
        [1, 4, 9],
    ),
    # The locale of the database says whether `a` comes before `B`.
    "array_max of texts": (lambda t: F.array_max(t["s"]) == "a", "the locale", [1]),
    # Spark cuts the fractions off and selects 1 and 9.
    "cast": (lambda t: F.element_at(t["f"], 1).cast("int") == 3, "rounds a fraction", [4, 9]),
    # Spark only selects 9.
    "weeks": (
        lambda t: (F.datediff(F.date_add(JANUARY_1, t["id"]), JANUARY_1) / 7).cast("int") == 1,
        "rounds a fraction",
        [4, 9],
    ),
    "cast to text": (
        lambda t: F.element_at(t["f"], 1).cast("string") != "3.0",
        "as text",
        [1, 4, 9],
    ),
    "substring": (
        lambda t: F.substring(F.element_at(t["s"], 1), 0, 2) == "a",
        "a start below 1",
        [1, 4],
    ),
    "substring from the end": (
        lambda t: F.substring(F.element_at(t["s"], 1), -1, 1) == "",
        "a start below 1",
        [1, 4, 9],
    ),
    # Spark selects none, because it cuts off the fraction.
    "unix_timestamp": (
        lambda t: (
            F.unix_timestamp(F.lit("2024-01-01 00:00:01.7").cast("timestamp"))
            == F.unix_timestamp(JANUARY_1) + 2
        ),
        "rounds a fraction",
        [1, 4, 9],
    ),
    "left": (
        lambda t: F.left(F.element_at(t["s"], 1), t["id"] - 5) == "a",
        "below 0",
        [4],
    ),
    "division of decimals": (
        lambda t: t["id"].cast("decimal(10,2)") / 3 == 3,
        "the last digits",
        [9],
    ),
    # `n` is NULL in 4 and 9, so Spark selects all three.
    "row": (lambda t: ~F.expr("(id > 0, n) = (true, 5)"), "is NULL", [1]),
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
    # Spark cuts the fractions off and selects 1 and 9.
    "cast": (
        lambda t: t["f"][0].cast("int") == 3,
        "AS INT)` can have another result on Postgres than in Spark: a cast to a whole number rounds",
        [4, 9],
    ),
    "cast, negated": (lambda t: ~(t["f"][0].cast("bigint") == 4), "rounds a fraction", [4, 9]),
    "cast in subquery": (
        lambda t: F.expr("id IN (SELECT id FROM lists WHERE int(f[0]) = 3)"),
        "rounds a fraction",
        [4, 9],
    ),
    # Spark only selects 1, because the first two characters of 'ab' are 'ab'.
    "substring": (
        lambda t: F.substring(t["s"][0], 0, 2) == "a",
        ", 0, 2)` can have another result on Postgres than in Spark: `substring` takes a start below",
        [1, 4],
    ),
    "substring in when": (
        lambda t: F.when(F.substring(t["s"][0], 0, 2) == "a", 1).otherwise(0) == 1,
        "a start below 1",
        [1, 4],
    ),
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
    "lookup in array_max": lambda t: F.array_max(F.expr("array(a[0], 1)")) == 30,
    "concat of text": lambda t: F.concat(t["a"][0].cast("string"), F.lit("!")) == "30!",
    "two dimensions": lambda t: t["v"][1][0] == 30,
    "two dimensions with cast": lambda t: t["v"].cast("array<array<int>>")[1][0] == 30,
    "not NULL": lambda t: t["v"].isNotNull() & t["a"][1].isNotNull(),
    "split": lambda t: F.size(F.split(F.lit("a,b,c"), ",")) == 3,
    "split by a pattern": lambda t: F.size(F.split(F.lit("a, b;c"), r"\s*,\s*|;")) == 3,
    "split by escaped backslash and b": lambda t: F.size(F.split(F.lit(r"a\bb"), r"\\b")) == 2,
    "split by escaped backslash and s": lambda t: F.size(F.split(F.lit(r"a\sb"), r"\\s")) == 2,
    "split by class with flag text": lambda t: F.size(F.split(F.lit("a?b"), "[(?i)]")) == 2,
    "limit of split below 0": lambda t: F.array_contains(F.split(F.lit("a,b,c"), ",", -1), "b"),
    "split before a comma": lambda t: F.size(F.split(t["words"], "(?=,)")) == 2,
    "cast of a whole number": lambda t: t["a"][0].cast("bigint").cast("string") == "30",
    "cast after floor": lambda t: F.floor(t["f"][0]).cast("int") == 3,
    "round": lambda t: F.round(t["f"][0] - 1.0) == 3,
    "round as int": lambda t: F.round(t["f"][0] - 1.0).cast("int") == 3,
    "cast of json": lambda t: F.length(t["j"][0].cast("string")).cast("int") == 5,
    "substring": lambda t: F.substring(t["s"][0], 1, 2) == "a",
    "division by a constant": lambda t: t["a"][0] / 2 == 15,
    # Postgres raises an error if `n` is 0.
    "division": lambda t: t["a"][0] / t["n"] == 30,
    "division by nullif": lambda t: t["a"][0] / F.nullif(t["n"], F.lit(0)) == 30,
    "row": lambda t: F.expr("(id, n) = (1, 1)"),
    "add_months": lambda t: F.add_months(JANUARY_1, 1) > JANUARY_1,
    "date_add of a column": lambda t: F.date_add(JANUARY_1, t["n"]) > JANUARY_1,
}


@pytest.mark.parametrize("condition", SAFE.values(), ids=SAFE)
def test_condition_that_selects_the_same_rows_as_spark(session, condition):
    check(session, "lists", lambda t: changed_lookups(t) & condition(t), [1])


def test_division_by_zero_still_raises_an_error(session):
    before = stored(session, "lists", "*")
    condition = lambda t: changed_lookups(t) & (t["a"][0] / t["x"] > 25)
    for statement in get_statements(session, "lists", condition):
        session._execute("SAVEPOINT before")
        with pytest.raises(psycopg2.errors.DivisionByZero):
            statement.execute()
        session._execute("ROLLBACK TO before")
        assert stored(session, "lists", "*") == before


def _create_scalar_values_tables(session: PostgresSession) -> None:
    session._execute(
        "DROP TABLE IF EXISTS sv, sv_src; "
        "CREATE TABLE sv ("
        "id INT, x INT, d FLOAT8[], a INT[], n INT, s TEXT[], num_ok TEXT[], "
        "dec DECIMAL(10, 2), v FLOAT8, txt TEXT, neg INT, pos INT, j JSONB, "
        "out_dbl FLOAT8, out_str TEXT, out_bool BOOLEAN); "
        "INSERT INTO sv VALUES "
        "(1, 0, ARRAY[2.7, 9.5], ARRAY[30, 10], 0, ARRAY['ab', 'c'], ARRAY['42'], "
        "2.70, 2.7, 'abc', -1, 2, '[\"one\"]'::JSONB, -1.0, 'init', FALSE), "
        "(2, 0, ARRAY[3.0, 2.0], ARRAY[30, 20], 2, ARRAY['cd', 'e'], ARRAY['42'], "
        "2.50, 3.0, 'def', 1, 2, '[\"one\"]'::JSONB, -1.0, 'init', FALSE), "
        "(9, 0, ARRAY[700.2, 1.0], ARRAY[7, 1], 1, ARRAY['zz', 'a'], ARRAY['7'], "
        "700.20, 700.2, 'zz', 1, 2, '[\"two\"]'::JSONB, -1.0, 'init', FALSE); "
        "CREATE TABLE sv_src AS SELECT * FROM sv"
    )


def _pg_changing(t):
    return (t["a"][0] == 30) & (t["j"][0] == '"one"')


# Risky scalar assignments in UPDATE and MERGE (both matched updates and inserts) must be refused
# before any DML is sent whenever a corrected lookup enables the write or feeds the value.
RISKY_SCALAR_VALUES = {
    "cast double in value": (
        lambda t: {"out_dbl": t["d"][0].cast("int") + F.length(t["j"][0].cast("string"))},
        lambda t: t["id"] == 1,
        "rounds a fraction",
    ),
    "cast double via predicate lookup": (
        lambda t: {"out_dbl": t["v"].cast("int") + 0},
        _pg_changing,
        "rounds a fraction",
    ),
    "cast decimal via predicate lookup": (
        lambda t: {"out_dbl": t["dec"].cast("int") + 0},
        _pg_changing,
        "rounds a fraction",
    ),
    "cast in when value": (
        lambda t: {
            "out_dbl": F.when(t["d"][0].cast("int") == 3, 1.0).otherwise(0.0)
            + F.length(t["j"][0].cast("string"))
        },
        lambda t: t["id"] == 1,
        "rounds a fraction",
    ),
    "cast in unchanged where next to changed value": (
        lambda t: {"x": t["a"][0] + F.length(t["j"][0].cast("string"))},
        lambda t: t["v"].cast("int") == 3,
        "rounds a fraction",
    ),
    "sql round double via predicate lookup": (
        lambda t: {"out_dbl": F.expr(f"round({t['v'].expression.sql()} - 0.2)") + 0},
        _pg_changing,
        "to the even number",
    ),
    "decimal division scale via predicate lookup": (
        lambda t: {"out_dbl": (t["dec"] / 3) + 0},
        _pg_changing,
        "the last digits",
    ),
    "decimal division scale in value": (
        lambda t: {"out_dbl": (t["dec"] / 3) + t["a"][0] + F.length(t["j"][0].cast("string"))},
        lambda t: t["id"] == 1,
        "the last digits",
    ),
    "substring from 0 in value": (
        lambda t: {
            "out_dbl": F.length(F.substring(t["s"][0], 0, 2)) + F.length(t["j"][0].cast("string"))
        },
        lambda t: t["id"] == 1,
        "a start below 1",
    ),
    "substring from 0 via predicate lookup": (
        lambda t: {"out_dbl": F.length(F.substring(t["txt"], 0, 2)) + 0},
        _pg_changing,
        "a start below 1",
    ),
    "left negative length in value": (
        lambda t: {
            "out_dbl": F.length(F.left(t["s"][0], t["neg"])) + F.length(t["j"][0].cast("string"))
        },
        lambda t: t["id"] == 1,
        "below 0",
    ),
    "struct equality with nullable field via predicate lookup": (
        lambda t: {
            "out_bool": F.expr(f"({t['n'].expression.sql()}, {t['id'].expression.sql()}) = (1, 1)")
        },
        _pg_changing,
        "is NULL",
    ),
    "struct ordering via predicate lookup": (
        lambda t: {
            "out_bool": F.expr(f"({t['n'].expression.sql()}, 1) < ({t['id'].expression.sql()}, 2)")
        },
        _pg_changing,
        "is NULL",
    ),
    "multiple assignments with one unsafe": (
        lambda t: {
            "x": t["a"][0] + F.length(t["j"][0].cast("string")),
            "out_dbl": t["d"][0].cast("int") + F.length(t["j"][0].cast("string")),
        },
        lambda t: t["id"] == 1,
        "rounds a fraction",
    ),
    "multiple assignments via predicate lookup": (
        lambda t: {"x": F.lit(5), "out_dbl": t["v"].cast("int") + 0},
        _pg_changing,
        "rounds a fraction",
    ),
}


@pytest.mark.parametrize(
    "values, condition, reason", RISKY_SCALAR_VALUES.values(), ids=RISKY_SCALAR_VALUES
)
def test_scalar_value_is_refused_in_update_and_merge(
    postgres_session, monkeypatch, values, condition, reason
):
    sent = record_sql(postgres_session, monkeypatch)
    _create_scalar_values_tables(postgres_session)
    target, source = postgres_session.table("sv"), postgres_session.table("sv_src")
    before = stored(postgres_session, "sv", "*")

    # 1. UPDATE
    sent.clear()
    with pytest.raises(ValueError, match="no rows were changed") as error:
        target.update(values(target), where=condition(target)).execute()
    assert reason in str(error.value)
    assert "F.element_at" in str(error.value)
    assert all(sql.startswith(READS_TYPES) for sql in sent)
    assert stored(postgres_session, "sv", "*") == before

    # 2. MERGE WhenMatched UPDATE (alongside a safe clause)
    sent.clear()
    clauses = [
        WhenMatched(target["id"] == 9).update({"x": F.lit(5)}),
        WhenMatched(condition(target)).update(values(source)),
    ]
    with pytest.raises(ValueError, match="no rows were changed") as error:
        target.merge(source, target["id"] == source["id"], clauses).execute()
    assert reason in str(error.value)
    assert all(sql.startswith(READS_TYPES) for sql in sent)
    assert stored(postgres_session, "sv", "*") == before

    # 3. MERGE WhenNotMatched INSERT (alongside a safe matched update clause)
    postgres_session._execute("DELETE FROM sv WHERE id = 2")
    before_insert = stored(postgres_session, "sv", "*")
    sent.clear()
    insert_vals = {"id": source["id"], **values(source)}
    clauses = [
        WhenMatched(target["id"] == 1).update({"x": F.lit(5)}),
        WhenNotMatched(condition(source)).insert(insert_vals),
    ]
    with pytest.raises(ValueError, match="no rows were changed") as error:
        target.merge(source, target["id"] == source["id"], clauses).execute()
    assert reason in str(error.value)
    assert all(sql.startswith(READS_TYPES) for sql in sent)
    assert stored(postgres_session, "sv", "*") == before_insert


@pytest.mark.parametrize(
    "values, col, expected_update, expected_insert",
    [
        (
            lambda t: {"out_dbl": F.floor(t["d"][0]).cast("int") + 0},
            "out_dbl",
            [(1, 2.0), (2, 3.0), (9, -1.0)],
            [(1, -1.0), (2, 3.0), (9, -1.0)],
        ),
        (
            lambda t: {"out_dbl": F.round(t["v"] - 0.2).cast("int") + 0},
            "out_dbl",
            [(1, 3.0), (2, 3.0), (9, -1.0)],
            [(1, -1.0), (2, 3.0), (9, -1.0)],
        ),
        (
            lambda t: {"out_dbl": t["a"][0].cast("bigint") + 0},
            "out_dbl",
            [(1, 30.0), (2, 30.0), (9, -1.0)],
            [(1, -1.0), (2, 30.0), (9, -1.0)],
        ),
        (
            lambda t: {"out_dbl": F.lit("42").cast("int") + 0},
            "out_dbl",
            [(1, 42.0), (2, 42.0), (9, -1.0)],
            [(1, -1.0), (2, 42.0), (9, -1.0)],
        ),
        (
            lambda t: {"out_dbl": F.ascii(t["s"][0]) + t["a"][0]},
            "out_dbl",
            [(1, ord("a") + 30.0), (2, ord("c") + 30.0), (9, -1.0)],
            [(1, -1.0), (2, ord("c") + 30.0), (9, -1.0)],
        ),
        (
            lambda t: {"out_dbl": F.length(F.substring(t["s"][0], 1, 2)) + 0},
            "out_dbl",
            [(1, 2.0), (2, 2.0), (9, -1.0)],
            [(1, -1.0), (2, 2.0), (9, -1.0)],
        ),
        (
            lambda t: {"out_dbl": t["a"][0] / t["pos"]},
            "out_dbl",
            [(1, 15.0), (2, 15.0), (9, -1.0)],
            [(1, -1.0), (2, 15.0), (9, -1.0)],
        ),
        (
            lambda t: {"out_dbl": t["a"][0] / F.nullif(t["n"], F.lit(0))},
            "out_dbl",
            [(1, None), (2, 15.0), (9, -1.0)],
            [(1, -1.0), (2, 15.0), (9, -1.0)],
        ),
    ],
    ids=[
        "floor cast",
        "F.round cast",
        "int to bigint",
        "plain literal text to int",
        "ascii plus int",
        "substring from 1",
        "div by col on PG",
        "div by nullif",
    ],
)
def test_safe_scalar_values_run_in_update_and_merge(
    postgres_session, values, col, expected_update, expected_insert
):
    # UPDATE
    _create_scalar_values_tables(postgres_session)
    target = postgres_session.table("sv")
    target.update(values(target), where=_pg_changing(target)).execute()
    assert stored(postgres_session, "sv", f"id, {col}") == expected_update

    # MERGE UPDATE
    _create_scalar_values_tables(postgres_session)
    target, source = postgres_session.table("sv"), postgres_session.table("sv_src")
    target.merge(
        source,
        target["id"] == source["id"],
        [WhenMatched(_pg_changing(target)).update(values(source))],
    ).execute()
    assert stored(postgres_session, "sv", f"id, {col}") == expected_update

    # MERGE INSERT
    _create_scalar_values_tables(postgres_session)
    postgres_session._execute("DELETE FROM sv WHERE id = 2")
    target, source = postgres_session.table("sv"), postgres_session.table("sv_src")
    target.merge(
        source,
        target["id"] == source["id"],
        [WhenNotMatched(_pg_changing(source)).insert({"id": source["id"], **values(source)})],
    ).execute()
    assert stored(postgres_session, "sv", f"id, {col}") == expected_insert


def test_unaffected_scalar_controls_still_run(postgres_session, monkeypatch):
    sent = record_sql(postgres_session, monkeypatch)

    # No lookup at all: unaffected.
    _create_scalar_values_tables(postgres_session)
    t = postgres_session.table("sv")
    t.update({"out_dbl": t["v"].cast("int") + 0}, where=t["id"] == 1).execute()
    assert stored(postgres_session, "sv", "id, out_dbl") == [(1, 3.0), (2, -1.0), (9, -1.0)]

    # Explicit element_at() way-out: untouched.
    _create_scalar_values_tables(postgres_session)
    t = postgres_session.table("sv")
    t.update({"out_dbl": F.element_at(t["d"], 1).cast("int") + 0}, where=t["id"] == 1).execute()
    assert stored(postgres_session, "sv", "id, out_dbl") == [(1, 3.0), (2, -1.0), (9, -1.0)]

    # The same cast in a sibling is unsafe once x needs a lookup correction.
    _create_scalar_values_tables(postgres_session)
    t = postgres_session.table("sv")
    check_stopped(
        postgres_session,
        sent,
        "sv",
        lambda: t.update(
            {
                "x": t["a"][0] + F.length(t["j"][0].cast("string")),
                "out_dbl": t["v"].cast("int") + 0,
            },
            where=t["id"] == 1,
        ),
        "rounds a fraction",
    )

    # Standalone array-only cast in value: refused on SQLGlot >= 30.41 (where d[0] changed),
    # unchanged on SQLGlot < 30.41 (where d[0] was already d[1]).
    _create_scalar_values_tables(postgres_session)
    t = postgres_session.table("sv")
    before = stored(postgres_session, "sv", "*")
    if UNKNOWN_IS_JSON:
        sent.clear()
        with pytest.raises(ValueError, match="no rows were changed.*rounds a fraction"):
            t.update({"out_dbl": t["d"][0].cast("int") + 0}, where=t["id"] == 1).execute()
        assert all(sql.startswith(READS_TYPES) for sql in sent)
        assert stored(postgres_session, "sv", "*") == before
    else:
        t.update({"out_dbl": t["d"][0].cast("int") + 0}, where=t["id"] == 1).execute()
        assert stored(postgres_session, "sv", "id, out_dbl") == [(1, 3.0), (2, -1.0), (9, -1.0)]


# In Spark, `js[1][0]` is NULL in row 1 and 5 in row 2. Row 9 is like row 1, but `a[0]` isn't 30.
ONE_DIMENSION = ("ARRAY['[1]', '[]']", "ARRAY['[1]', '[5]']")
TWO_DIMENSIONS = ("ARRAY[['1', '2'], [NULL, '3']]", "ARRAY[['1', '2'], ['5', '3']]")


@pytest.mark.parametrize(
    "condition, ids",
    [
        (lambda js: js[1][0].isNull(), [1]),
        (lambda js: F.coalesce(js[1][0].cast("int"), F.lit(0)) == 0, [1]),
        (lambda js: ~js[1][0].eqNullSafe("5"), [1]),
        (lambda js: js[1][0] == "5", [2]),
        (lambda js: F.element_at(js, 2)[0].isNull(), [1]),
    ],
    ids=["is null", "coalesce", "negated", "equal", "element_at"],
)
@pytest.mark.parametrize("values", [ONE_DIMENSION, TWO_DIMENSIONS], ids=["one", "two"])
# Postgres takes both of these for arrays with any number of dimensions.
@pytest.mark.parametrize("js_type", ["JSONB[]", "JSONB[][]"])
def test_json_in_array(session, js_type, values, condition, ids):
    null, five = values
    session._execute(
        f"CREATE TABLE jsons (id INT, x INT, a INT[], js {js_type}); INSERT INTO jsons VALUES "
        f"(1, 0, '{{30}}', {null}::JSONB[]), (2, 0, '{{30}}', {five}::JSONB[]), "
        f"(9, 0, '{{7}}', {null}::JSONB[])"
    )
    check(session, "jsons", lambda t: (t["a"][0] == 30) & condition(t["js"]), ids)


def test_key_of_json_in_array(session):
    session._execute(
        "CREATE TABLE jsons AS SELECT id, 0 AS x, a, ARRAY['{}', j]::JSONB[] AS js FROM (VALUES "
        "(1, '{30}'::INT[], '{\"k\": [5, 6]}'), (2, '{30}', '{\"k\": [6, 5]}'), (3, '{7}', '{}')"
        ") AS v(id, a, j)"
    )
    condition = lambda t: (t["a"][0] == 30) & (t["js"][1]["k"][1] == "6")
    check(session, "jsons", condition, [1])


def grouped(aggregate, size):
    """Get a source with the ids for which the array that an aggregate returns has this size."""

    def get_source(df):
        return df.groupBy("id").agg(aggregate(df["n"]).alias("ns")).where(F.size("ns") == size)

    return get_source


def merges(session, get_source, where):
    """Write 5 to the rows in `lists` that are in a source and, in ON or WHEN, meet a condition."""
    session._execute(
        "CREATE TABLE numbers (id INT, n INT); INSERT INTO numbers VALUES (1, 5), (1, NULL), (4, 5)"
    )
    target, source = session.table("lists"), get_source(session.table("numbers"))
    on, update = target["id"] == source["id"], {"x": F.lit(5)}
    yield target.merge(source, on & where(target), [WhenMatched().update(update)])
    yield target.merge(source, on, [WhenMatched(where(target)).update(update)])


# Row 1 is in these sources on Postgres, but not in Spark.
# (source, a part of the error)
DIFFERENT_SOURCES = {
    "collect_list": (grouped(F.collect_list, 2), "keep values that are NULL"),
    "collect_set": (grouped(F.collect_set, 2), "keep values that are NULL"),
    "split": (
        lambda df: df.where((df["n"] == 5) & (F.size(F.split(F.lit("a,b,c"), ",", 2)) == 3)),
        "limit of `split`",
    ),
    "split after a comma": (
        lambda df: df.where((df["n"] == 5) & (F.size(F.split(F.lit("a,"), "(?<=,)")) == 1)),
        "an empty text",
    ),
    "split by the longest match": (
        lambda df: df.where((df["n"] == 5) & F.array_contains(F.split(F.lit("a, b"), ",|, "), "b")),
        "the longest match",
    ),
    "cast": (lambda df: df.where((df["n"] * 0.7).cast("int") == 4), "rounds a fraction"),
    "substring": (
        lambda df: df.where((df["n"] == 5) & (F.substring(F.lit("ab"), 0, 2) == "a")),
        "a start below 1",
    ),
}


@pytest.mark.parametrize("get_source, reason", DIFFERENT_SOURCES.values(), ids=DIFFERENT_SOURCES)
def test_merge_with_source_that_could_have_other_rows(session, sent, get_source, reason):
    before = stored(session, "lists", "*")
    for merge in merges(session, get_source, changed_lookups):
        sent.clear()
        with pytest.raises(ValueError, match="no rows were changed") as error:
            merge.execute()
        assert reason in str(error.value)
        assert all(sql.startswith(READS_TYPES) for sql in sent)
        assert stored(session, "lists", "*") == before


@pytest.mark.parametrize(
    "get_source",
    [
        grouped(lambda n: F.collect_list(F.coalesce(n, F.lit(7))), 2),
        grouped(lambda n: F.collect_set(F.lit(7)), 1),
        lambda df: grouped(F.collect_list, 1)(df.where(df["n"].isNotNull())),
        lambda df: df.where((df["n"] == 5) & (F.size(F.split(F.lit("a,b,c"), ",")) == 3)),
        lambda df: df.where(F.floor(df["n"] * 0.7).cast("int") == 3),
        # The type of `n` is only known from its values.
        lambda df: df.session.createDataFrame([(4, None), (1, 5)], "id int, n int"),
    ],
    ids=["coalesce", "constant", "filter", "split", "floor", "createDataFrame"],
)
def test_merge_with_source_that_is_the_same_as_in_spark(session, get_source):
    for merge in merges(session, get_source, changed_lookups):
        merge.execute()
        assert stored(session, "lists") == [(1, 5), (4, 0), (9, 0)]
        session._execute("UPDATE lists SET x = 0")


@pytest.mark.parametrize("get_source, reason", DIFFERENT_SOURCES.values(), ids=DIFFERENT_SOURCES)
def test_merge_without_changed_lookups_still_runs(session, get_source, reason):
    # This writes the same rows as before, which aren't the ones that Spark writes.
    for merge in merges(session, get_source, lambda t: F.element_at(t["a"], 1) == 30):
        merge.execute()
        assert stored(session, "lists") == [(1, 5), (4, 0), (9, 0)]
        session._execute("UPDATE lists SET x = 0")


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
def test_condition_in_sql_of_postgres(session, monkeypatch, condition):
    sent = record_sql(session, monkeypatch)
    session.input_dialect = Dialect.get_or_raise("postgres")
    session._cur.execute(f"SELECT id FROM orders WHERE {condition}")
    assert session._cur.fetchall() == [(1,)]
    check(session, "orders", lambda t: F.expr(condition), [1])
    # Next to lookups in Python, which are the same as in Spark for every dialect
    lookups = lambda t: (t["a"][0] != "three") & (t["j"][0] != '"three"')
    if "same(" in condition:
        check_refused(session, sent, "unread", lambda t: lookups(t) & F.expr(condition), "same")
    else:
        check(session, "unread", lambda t: lookups(t) & F.expr(condition), [1])


def _create_unreliable_2d_table(session: PostgresSession, name: str, kind: str) -> None:
    rows_sql = (
        "SELECT 1 AS id, 0 AS x, ARRAY[30] AS a, '[\"one\"]'::JSONB AS j, "
        "ARRAY[ARRAY[1, 2], ARRAY[3, 4]] AS v "
        "UNION ALL SELECT 2, 0, ARRAY[7], '[\"two\"]'::JSONB, ARRAY[ARRAY[5, 6], ARRAY[7, 8]] "
        "UNION ALL SELECT 3, 0, ARRAY[30], '[\"one\"]'::JSONB, "
        "ARRAY[ARRAY[NULL::INT, NULL::INT], ARRAY[3, 4]] "
        "UNION ALL SELECT 4, 0, ARRAY[30], '[\"one\"]'::JSONB, '{}'::INT[] "
        "UNION ALL SELECT 5, 0, ARRAY[30], '[\"one\"]'::JSONB, NULL::INT[]"
    )
    if kind == "ctas":
        session._execute(f"CREATE TABLE {name} AS {rows_sql}")
    elif kind == "saveAsTable":
        session._execute(f"CREATE TABLE {name}_src AS {rows_sql}")
        session.table(f"{name}_src").write.mode("overwrite").saveAsTable(name)
    elif kind == "like_ctas":
        session._execute(f"CREATE TABLE {name}_src AS {rows_sql}")
        session._execute(
            f"CREATE TABLE {name} (LIKE {name}_src); INSERT INTO {name} SELECT * FROM {name}_src"
        )
    elif kind == "like_ddl2d":
        session._execute(f"CREATE TABLE {name}_ddl (id INT, x INT, a INT[], j JSONB, v INT[][])")
        session._execute(f"CREATE TABLE {name} (LIKE {name}_ddl); INSERT INTO {name} {rows_sql}")
    elif kind == "ddl_1d_with_2d":
        session._execute(f"CREATE TABLE {name} (id INT, x INT, a INT[], j JSONB, v INT[])")
        session._execute(f"INSERT INTO {name} {rows_sql}")
    else:
        raise ValueError(kind)


@pytest.mark.parametrize(
    "kind", ["ctas", "saveAsTable", "like_ctas", "like_ddl2d", "ddl_1d_with_2d"]
)
@pytest.mark.parametrize(
    "condition, ids",
    [
        (lambda t: t["v"][0].isNull(), [4, 5]),
        (lambda t: t["v"][0].isNotNull(), [1, 3]),
        (lambda t: t["v"][2].isNull(), [1, 3, 4, 5]),
        (lambda t: t["v"][0].eqNullSafe(F.lit(None)), [4, 5]),
        (lambda t: ~t["v"][0].eqNullSafe(F.lit(None)), [1, 3]),
        (lambda t: t["v"][0][1] == 2, [1]),
        (lambda t: F.size(t["v"]) == 2, [1, 3]),
        (lambda t: F.size(t["v"]) == 4, []),
    ],
    ids=[
        "v[0].isNull",
        "v[0].isNotNull",
        "v[2].isNull",
        "eqNullSafe None",
        "~eqNullSafe None",
        "v[0][1]==2",
        "size==2",
        "size==4",
    ],
)
def test_multidimensional_array_with_unreliable_attndims(postgres_session, kind, condition, ids):
    _create_unreliable_2d_table(postgres_session, "m2d", kind)
    check(postgres_session, "m2d", lambda t: changed_lookups(t) & condition(t), ids)


def test_multidimensional_array_in_merge_source_and_standalone(postgres_session):
    _create_unreliable_2d_table(postgres_session, "m2d", "ctas")
    _create_unreliable_2d_table(postgres_session, "m2d_src", "ctas")
    target, src = postgres_session.table("m2d"), postgres_session.table("m2d_src")
    source = src.where(changed_lookups(src) & src["v"][0].isNull())
    target.merge(
        source, target["id"] == source["id"], [WhenMatched().update({"x": F.lit(5)})]
    ).execute()
    assert stored(postgres_session, "m2d") == [(1, 0), (2, 0), (3, 0), (4, 5), (5, 5)]

    # Standalone v[0].isNull(): on SQLGlot >= 30.41 v[0] changes and gets exact Spark semantics;
    # before 30.41 v[0] was already v[1] (unchanged lookup), preserving legacy behavior.
    _create_unreliable_2d_table(postgres_session, "m2d_alone", "ctas")
    expected_standalone = [4, 5] if UNKNOWN_IS_JSON else [1, 2, 3, 4, 5]
    check(postgres_session, "m2d_alone", lambda t: t["v"][0].isNull(), expected_standalone)

    # Unchanged element_at() lookup is left untouched on all SQLGlot versions.
    _create_unreliable_2d_table(postgres_session, "m2d_unchanged", "ctas")
    check(
        postgres_session,
        "m2d_unchanged",
        lambda t: (F.element_at(t["a"], 1) == 30) & F.element_at(t["v"], 1).isNull(),
        [1, 3, 4, 5],
    )


@pytest.mark.parametrize("kind", ["ctas", "ddl_1d_with_2d"])
@pytest.mark.parametrize(
    "condition",
    [
        lambda t: ~t["v"][0].eqNullSafe(F.lit(1)),
        lambda t: F.coalesce(t["v"][0], F.lit(99)) == 99,
        lambda t: t["v"][0].cast("string").isNull(),
        lambda t: F.arrays_overlap(t["v"], t["v"]),
    ],
    ids=["~eqNullSafe", "coalesce", "cast_isNull", "arrays_overlap"],
)
def test_multidimensional_array_wrong_dimension_aborts_atomically(
    postgres_session, kind, condition
):
    _create_unreliable_2d_table(postgres_session, "m2d_err", kind)
    before = stored(postgres_session, "m2d_err", "*")
    for statement in get_statements(
        postgres_session, "m2d_err", lambda t: changed_lookups(t) & condition(t)
    ):
        postgres_session._execute("SAVEPOINT before")
        with pytest.raises(
            psycopg2.errors.InvalidTextRepresentation,
            match="SQLFrame Postgres runtime guard.*`.*v`.*roll back",
        ):
            statement.execute()
        postgres_session._execute("ROLLBACK TO before")
        assert stored(postgres_session, "m2d_err", "*") == before


@pytest.mark.parametrize("kind", ["ctas", "ddl"])
def test_one_dimensional_array_safe_controls(postgres_session, kind):
    rows_sql = (
        "SELECT 1 AS id, 0 AS x, ARRAY[30] AS a, '[\"one\"]'::JSONB AS j, ARRAY[1, 2] AS v "
        "UNION ALL SELECT 2, 0, ARRAY[7], '[\"two\"]'::JSONB, ARRAY[5, 6] "
        "UNION ALL SELECT 3, 0, ARRAY[30], '[\"one\"]'::JSONB, ARRAY[NULL::INT, 2] "
        "UNION ALL SELECT 4, 0, ARRAY[30], '[\"one\"]'::JSONB, '{}'::INT[] "
        "UNION ALL SELECT 5, 0, ARRAY[30], '[\"one\"]'::JSONB, NULL::INT[]"
    )
    for idx, (cond, ids) in enumerate(
        [
            (lambda t: t["v"][0].isNull(), [3, 4, 5]),
            (lambda t: t["v"][0].isNotNull(), [1]),
            (lambda t: t["v"][0] == 1, [1]),
            (lambda t: F.coalesce(t["v"][0], F.lit(99)) == 99, [3, 4, 5]),
            (lambda t: ~t["v"][0].eqNullSafe(F.lit(1)), [3, 4, 5]),
            (lambda t: F.size(t["v"]) == 2, [1, 3]),
            (lambda t: F.arrays_overlap(t["v"], F.array(F.lit(1))), [1]),
        ]
    ):
        tbl = f"one_d_{idx}"
        if kind == "ctas":
            postgres_session._execute(f"CREATE TABLE {tbl} AS {rows_sql}")
        else:
            postgres_session._execute(
                f"CREATE TABLE {tbl} (id INT, x INT, a INT[], j JSONB, v INT[]); "
                f"INSERT INTO {tbl} {rows_sql}"
            )
        check(postgres_session, tbl, lambda t, c=cond: changed_lookups(t) & c(t), ids)

    # Single-bracket isNull() on CTAS jsonb[] (1D) and jsonb[][] (2D)
    postgres_session._execute(
        "CREATE TABLE j1d AS "
        "SELECT 1 AS id, 0 AS x, ARRAY[30] AS a, '[\"one\"]'::JSONB AS j, "
        "ARRAY['[1]'::JSONB, NULL::JSONB] AS js "
        "UNION ALL SELECT 2, 0, ARRAY[30], '[\"one\"]'::JSONB, ARRAY[NULL::JSONB, '[2]'::JSONB] "
        "UNION ALL SELECT 3, 0, ARRAY[30], '[\"one\"]'::JSONB, '{}'::JSONB[] "
        "UNION ALL SELECT 4, 0, ARRAY[30], '[\"one\"]'::JSONB, NULL::JSONB[]"
    )
    check(postgres_session, "j1d", lambda t: changed_lookups(t) & t["js"][0].isNull(), [2, 3, 4])
    postgres_session._execute(
        "CREATE TABLE j2d AS "
        "SELECT 1 AS id, 0 AS x, ARRAY[30] AS a, '[\"one\"]'::JSONB AS j, "
        "ARRAY[ARRAY['1'::JSONB, '2'::JSONB]] AS js "
        "UNION ALL SELECT 2, 0, ARRAY[30], '[\"one\"]'::JSONB, '{}'::JSONB[] "
        "UNION ALL SELECT 3, 0, ARRAY[30], '[\"one\"]'::JSONB, NULL::JSONB[]"
    )
    check(postgres_session, "j2d", lambda t: changed_lookups(t) & t["js"][0].isNull(), [2, 3])


@pytest.mark.parametrize(
    "condition, ids",
    [
        (lambda t: F.size(F.split(t["txt"], r"\s+")) == 2, [1, 2]),
        (lambda t: F.size(F.split(t["txt"], r"\S+")) == 3, [1, 2]),
        (lambda t: F.size(F.split(t["txt"], r"[\s,]+")) == 2, [1, 2, 6]),
        (lambda t: F.size(F.split(t["txt"], r"[^\s]+")) == 3, [1, 2]),
        (lambda t: F.size(F.split(t["txt"], r"\s*,\s*")) == 2, [6]),
    ],
    ids=["split \\s+", "split \\S+", "split [\\s,]+", "split [^\\s]+", "split \\s*,\\s*"],
)
def test_whitespace_patterns_match_spark(postgres_session, condition, ids):
    postgres_session._execute("CREATE TABLE ws (id INT, x INT, a INT[], j JSONB, txt TEXT)")
    postgres_session._cur.executemany(
        "INSERT INTO ws VALUES (%s, %s, %s, %s, %s)",
        [
            (1, 0, [30], '["one"]', "a b"),
            (2, 0, [30], '["one"]', "a\x0bb"),
            (3, 0, [30], '["one"]', "a\u00a0b"),
            (4, 0, [30], '["one"]', "a\u3000b"),
            (5, 0, [30], '["one"]', "a\u2028b"),
            (6, 0, [30], '["one"]', "a,b"),
            (9, 0, [7], '["two"]', "a b"),
        ],
    )
    check(postgres_session, "ws", lambda t: changed_lookups(t) & condition(t), ids)


@pytest.mark.parametrize("pattern", [r"[\S,]+", r"[a\S]+"])
def test_unrewritable_whitespace_pattern_is_refused(postgres_session, monkeypatch, pattern):
    sent = record_sql(postgres_session, monkeypatch)
    postgres_session._execute("CREATE TABLE ws (id INT, x INT, a INT[], j JSONB, txt TEXT)")
    postgres_session._cur.execute(
        "INSERT INTO ws VALUES (%s, %s, %s, %s, %s)",
        (1, 0, [30], '["one"]', "a\u00a0b"),
    )
    check_refused(
        postgres_session,
        sent,
        "ws",
        lambda t: changed_lookups(t) & (F.size(F.split(t["txt"], pattern)) == 2),
        "whitespace characters",
    )


def test_lookup_text_array_into_text_column(postgres_session):
    postgres_session._execute(
        "CREATE TABLE txt_arr AS "
        "SELECT 1 AS id, '0' AS x, ARRAY['10', '11'] AS v1, "
        "ARRAY[['100', '101'], ['110', '111']] AS v2, "
        "'[\"one\"]'::JSONB AS j "
        "UNION ALL SELECT 2, '0', ARRAY['20', '21'], "
        "ARRAY[['200', '201'], ['210', '211']], '[\"two\"]'::JSONB"
    )
    t = postgres_session.table("txt_arr")
    t.update({"x": t["v2"][0][1]}, where=(t["v1"][1] == "11") & (t["j"][0] == '"one"')).execute()
    assert stored(postgres_session, "txt_arr", "id, x") == [(1, "101"), (2, "0")]


def _create_pg_dest_type_table(session):
    session._execute(
        "CREATE TABLE pg_dt ("
        "id INT, x INT, n INT, sm SMALLINT, bg BIGINT, out_dbl DOUBLE PRECISION, "
        "out_dec DECIMAL(10, 2), txt TEXT, a INT[], d DOUBLE PRECISION[], "
        "s_num TEXT[], dec_col DECIMAL(10, 2), v DOUBLE PRECISION, s TEXT[], j JSONB)"
    )
    session._cur.executemany(
        "INSERT INTO pg_dt VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        [
            (
                1,
                0,
                0,
                0,
                0,
                0.0,
                0.0,
                "",
                [30, 10],
                [2.7, -2.7],
                ["1_000", "0x10"],
                1.50,
                2.7,
                ["ab"],
                '["one"]',
            ),
            (
                2,
                0,
                0,
                0,
                0,
                0.0,
                0.0,
                "",
                [30, 20],
                [2.7, -2.7],
                ["0x10", "1_000"],
                2.50,
                2.7,
                ["cd"],
                '["one"]',
            ),
            (
                9,
                0,
                0,
                0,
                0,
                0.0,
                0.0,
                "",
                [7, 8],
                [1.0, -1.0],
                ["42", "7"],
                3.00,
                1.0,
                ["xy"],
                '["two"]',
            ),
        ],
    )


PG_RISKY_IMPLICIT_DESTINATIONS = {
    "div 30/4 into INT": (
        lambda t: {"n": t["a"][0] / 4},
        lambda t: changed_lookups(t),
        "rounds a fraction",
    ),
    "negative div -30/4 into INT": (
        lambda t: {"n": (-t["a"][0]) / 4},
        lambda t: changed_lookups(t),
        "rounds a fraction",
    ),
    "double lookup 2.7 into INT": (
        lambda t: {"n": t["d"][0]},
        lambda t: changed_lookups(t),
        "rounds a fraction",
    ),
    "negative double lookup -2.7 into INT": (
        lambda t: {"n": t["d"][1]},
        lambda t: changed_lookups(t),
        "rounds a fraction",
    ),
    "literal 2.7 into INT with changed predicate": (
        lambda t: {"n": F.lit(2.7)},
        lambda t: changed_lookups(t),
        "rounds a fraction",
    ),
    "div into SMALLINT": (
        lambda t: {"sm": t["a"][0] / 4},
        lambda t: changed_lookups(t),
        "rounds a fraction",
    ),
    "div into BIGINT": (
        lambda t: {"bg": t["a"][0] / 4},
        lambda t: changed_lookups(t),
        "rounds a fraction",
    ),
    "double into TEXT": (
        lambda t: {"txt": t["d"][0]},
        lambda t: changed_lookups(t),
        "look different as text",
    ),
    "literal 1e10 into TEXT with changed predicate": (
        lambda t: {"txt": F.lit(1e10)},
        lambda t: changed_lookups(t),
        "look different as text",
    ),
    "decimal scale into TEXT": (
        lambda t: {"txt": F.coalesce(t["dec_col"], t["a"][0]) + 0},
        lambda t: changed_lookups(t),
        "no digits after the point",
    ),
    "text 1_000/0x10 into INT": (
        lambda t: {"n": t["s_num"][0]},
        lambda t: changed_lookups(t),
        "1_000",
    ),
    "text 1_000/0x10 into DOUBLE": (
        lambda t: {"out_dbl": t["s_num"][0]},
        lambda t: changed_lookups(t),
        "1_000",
    ),
    "text 1_000/0x10 into DECIMAL": (
        lambda t: {"out_dec": t["s_num"][0]},
        lambda t: changed_lookups(t),
        "1_000",
    ),
    "explicit cast text to INT": (
        lambda t: {"n": t["s_num"][0].cast("int") + 0},
        lambda t: changed_lookups(t),
        "1_000",
    ),
    "explicit cast text to DOUBLE": (
        lambda t: {"out_dbl": t["s_num"][0].cast("double") + 0},
        lambda t: changed_lookups(t),
        "1_000",
    ),
    "explicit cast text to DECIMAL": (
        lambda t: {"out_dec": t["s_num"][0].cast("decimal(10, 2)")},
        lambda t: changed_lookups(t),
        "1_000",
    ),
    "multiple assignments with one risky destination": (
        lambda t: {"x": t["a"][0], "n": t["v"]},
        lambda t: changed_lookups(t),
        "rounds a fraction",
    ),
}


@pytest.mark.parametrize(
    "values, condition, reason",
    PG_RISKY_IMPLICIT_DESTINATIONS.values(),
    ids=PG_RISKY_IMPLICIT_DESTINATIONS,
)
def test_pg_update_implicit_destination_conversion_is_refused(
    postgres_session, monkeypatch, values, condition, reason
):
    sent = record_sql(postgres_session, monkeypatch)
    _create_pg_dest_type_table(postgres_session)
    df = postgres_session.table("pg_dt")
    before = stored(postgres_session, "pg_dt", "*")
    sent.clear()

    with pytest.raises(ValueError, match="no rows were changed") as error:
        df.update(values(df), where=condition(df)).execute()

    assert reason in str(error.value)
    assert "F.element_at" in str(error.value)
    assert all(sql.startswith(READS_TYPES) for sql in sent)
    assert stored(postgres_session, "pg_dt", "*") == before


def test_pg_update_implicit_destination_with_stale_table_type_is_refused(
    postgres_session, monkeypatch
):
    sent = record_sql(postgres_session, monkeypatch)
    postgres_session._execute(
        "CREATE TABLE pg_stale_dt (id INT, n DOUBLE PRECISION, a INT[], j JSONB)"
    )
    postgres_session._cur.execute(
        "INSERT INTO pg_stale_dt VALUES (%s, %s, %s, %s)", (1, 0.0, [30], '["one"]')
    )
    df = postgres_session.table("pg_stale_dt")  # sees n as DOUBLE PRECISION
    postgres_session._execute("DROP TABLE pg_stale_dt")
    postgres_session._execute("CREATE TABLE pg_stale_dt (id INT, n INT, a INT[], j JSONB)")
    postgres_session._cur.execute(
        "INSERT INTO pg_stale_dt VALUES (%s, %s, %s, %s)", (1, 0, [30], '["one"]')
    )
    before = stored(postgres_session, "pg_stale_dt", "*")
    sent.clear()

    with pytest.raises(ValueError, match="no rows were changed.*rounds a fraction"):
        df.update({"n": df["a"][0] / 4}, where=changed_lookups(df)).execute()

    assert all(sql.startswith(READS_TYPES) for sql in sent)
    assert stored(postgres_session, "pg_stale_dt", "*") == before


def test_pg_merge_implicit_destination_conversion_is_refused(postgres_session, monkeypatch):
    sent = record_sql(postgres_session, monkeypatch)
    _create_pg_dest_type_table(postgres_session)
    postgres_session._execute("CREATE TABLE pg_dt_src AS SELECT * FROM pg_dt")
    target, source = postgres_session.table("pg_dt"), postgres_session.table("pg_dt_src")
    before = stored(postgres_session, "pg_dt", "*")

    for clauses, src_df, reason in [
        (
            [
                WhenMatched(target["id"] == 2).update({"x": F.lit(5)}),
                WhenMatched(changed_lookups(target)).update({"n": source["a"][0] / 4}),
            ],
            source,
            "rounds a fraction",
        ),
        (
            [WhenMatched().update({"n": F.col("val")})],
            source.select(
                "id",
                (F.when(source["j"][0] == "one", source["a"][0] / 4).otherwise(F.lit(0.0))).alias(
                    "val"
                ),
            ),
            "rounds a fraction",
        ),
        (
            [
                WhenMatched(target["id"] == 1).update({"x": F.lit(5)}),
                WhenNotMatched(changed_lookups(source)).insert(
                    {"id": source["id"] + 100, "n": source["a"][0] / 4}
                ),
            ],
            source,
            "rounds a fraction",
        ),
        (
            [WhenMatched(changed_lookups(target)).update_all()],
            source.select(
                "id",
                "x",
                (source["a"][0] / 4).alias("n"),
                "sm",
                "bg",
                "out_dbl",
                "out_dec",
                "txt",
                "a",
                "d",
                "s_num",
                "dec_col",
                "v",
                "s",
                "j",
            ),
            "rounds a fraction",
        ),
        (
            [WhenNotMatched(changed_lookups(source)).insert_all()],
            source.select(
                (source["id"] + 100).alias("id"),
                "x",
                (source["a"][0] / 4).alias("n"),
                "sm",
                "bg",
                "out_dbl",
                "out_dec",
                "txt",
                "a",
                "d",
                "s_num",
                "dec_col",
                "v",
                "s",
                "j",
            ),
            "rounds a fraction",
        ),
    ]:
        sent.clear()
        with pytest.raises(ValueError, match="no rows were changed") as error:
            target.merge(src_df, target["id"] == src_df["id"], clauses).execute()
        assert reason in str(error.value)
        assert all(sql.startswith(READS_TYPES) for sql in sent)
        assert stored(postgres_session, "pg_dt", "*") == before


def test_pg_update_safe_destination_conversions_still_run(postgres_session, monkeypatch):
    sent = record_sql(postgres_session, monkeypatch)
    _create_pg_dest_type_table(postgres_session)
    df = postgres_session.table("pg_dt")

    df.update({"n": F.floor(df["a"][0] / 4) + 0}, where=changed_lookups(df)).execute()
    assert stored(postgres_session, "pg_dt", "id, n") == [(1, 7), (2, 7), (9, 0)]

    df.update(
        {"bg": df["a"][0], "n": F.ascii(df["s"][0]) + df["a"][0]}, where=changed_lookups(df)
    ).execute()
    assert stored(postgres_session, "pg_dt", "id, bg, n") == [
        (1, 30, ord("a") + 30),
        (2, 30, ord("c") + 30),
        (9, 0, 0),
    ]

    # The implicit cast previously rounded 2.7 to 3. Only check it when a lookup changes.
    def write():
        return df.update({"x": df["a"][0], "n": df["v"]}, where=df["id"] == 1)

    if UNKNOWN_IS_JSON:
        check_stopped(postgres_session, sent, "pg_dt", write, "rounds a fraction")
    else:
        write().execute()
        assert stored(postgres_session, "pg_dt", "id,x,n") == [
            (1, 30, 3),
            (2, 0, ord("c") + 30),
            (9, 0, 0),
        ]

    # Narrowing overflow raises a database error (0 rows changed), matching Spark INSERT.
    before = stored(postgres_session, "pg_dt", "*")
    postgres_session._execute("SAVEPOINT before_overflow")
    with pytest.raises(psycopg2.errors.NumericValueOutOfRange):
        df.update({"sm": F.lit(100000)}, where=changed_lookups(df)).execute()
    postgres_session._execute("ROLLBACK TO before_overflow")
    assert stored(postgres_session, "pg_dt", "*") == before


def test_pg_multidim_json_array_dimension_guard_aborts_atomically(postgres_session):
    # 2D jsonb[] with text key: j[0]["k"].isNull()
    postgres_session._execute(
        "CREATE TABLE j2d_key AS "
        "SELECT 1 AS id, 0 AS x, ARRAY[30] AS a, '[\"one\"]'::JSONB AS j, "
        "ARRAY[ARRAY['{\"k\":1}'::JSONB, '{\"k\":2}'::JSONB]] AS js "
        "UNION ALL SELECT 2, 0, ARRAY[7], '[\"two\"]'::JSONB, "
        "ARRAY[ARRAY['{\"k\":3}'::JSONB, '{\"k\":4}'::JSONB]]"
    )
    before_2d = stored(postgres_session, "j2d_key", "*")
    for statement in get_statements(
        postgres_session, "j2d_key", lambda t: changed_lookups(t) & t["js"][0]["k"].isNull()
    ):
        postgres_session._execute("SAVEPOINT before_j2d")
        with pytest.raises(
            psycopg2.errors.InvalidTextRepresentation,
            match="SQLFrame Postgres runtime guard.*js.*roll back",
        ):
            statement.execute()
        postgres_session._execute("ROLLBACK TO before_j2d")
        assert stored(postgres_session, "j2d_key", "*") == before_2d

    # 3D jsonb[] with two numeric indices inside coalesce: coalesce(js[0][1].cast("int"), 5) == 5
    postgres_session._execute(
        "CREATE TABLE j3d_num AS "
        "SELECT 1 AS id, 0 AS x, ARRAY[30] AS a, '[\"one\"]'::JSONB AS j, "
        "ARRAY[ARRAY[ARRAY['1'::JSONB, '2'::JSONB]]] AS js "
        "UNION ALL SELECT 2, 0, ARRAY[7], '[\"two\"]'::JSONB, "
        "ARRAY[ARRAY[ARRAY['3'::JSONB, '4'::JSONB]]]"
    )
    before_3d = stored(postgres_session, "j3d_num", "*")
    for statement in get_statements(
        postgres_session,
        "j3d_num",
        lambda t: changed_lookups(t) & (F.coalesce(t["js"][0][1].cast("int"), F.lit(5)) == 5),
    ):
        postgres_session._execute("SAVEPOINT before_j3d")
        with pytest.raises(
            psycopg2.errors.InvalidTextRepresentation,
            match="SQLFrame Postgres runtime guard.*js.*roll back",
        ):
            statement.execute()
        postgres_session._execute("ROLLBACK TO before_j3d")
        assert stored(postgres_session, "j3d_num", "*") == before_3d

    # 2D json[] (non-binary) with text key
    postgres_session._execute(
        "CREATE TABLE json2d_key AS "
        "SELECT 1 AS id, 0 AS x, ARRAY[30] AS a, '[\"one\"]'::JSONB AS j, "
        "ARRAY[ARRAY['{\"k\":1}'::JSON, '{\"k\":2}'::JSON]] AS js"
    )
    before_json = stored(postgres_session, "json2d_key", "*")
    for statement in get_statements(
        postgres_session, "json2d_key", lambda t: changed_lookups(t) & t["js"][0]["k"].isNull()
    ):
        postgres_session._execute("SAVEPOINT before_json2d")
        with pytest.raises(
            psycopg2.errors.InvalidTextRepresentation,
            match="SQLFrame Postgres runtime guard.*js.*roll back",
        ):
            statement.execute()
        postgres_session._execute("ROLLBACK TO before_json2d")
        assert stored(postgres_session, "json2d_key", "*") == before_json

    # 1D / NULL / empty jsonb[] controls stay green
    postgres_session._execute(
        "CREATE TABLE j1d_key AS "
        "SELECT 1 AS id, 0 AS x, ARRAY[30] AS a, '[\"one\"]'::JSONB AS j, "
        "ARRAY['{\"k\":1}'::JSONB, '{\"k\":2}'::JSONB] AS js "
        "UNION ALL SELECT 2, 0, ARRAY[30], '[\"one\"]'::JSONB, ARRAY['{\"m\":1}'::JSONB] "
        "UNION ALL SELECT 3, 0, ARRAY[30], '[\"one\"]'::JSONB, '{}'::JSONB[] "
        "UNION ALL SELECT 4, 0, ARRAY[30], '[\"one\"]'::JSONB, NULL::JSONB[]"
    )
    check(
        postgres_session,
        "j1d_key",
        lambda t: changed_lookups(t) & t["js"][0]["k"].isNull(),
        [2, 3, 4],
    )


def test_pg_non_default_lower_bound_arrays_match_spark(postgres_session):
    def make_lb(name):
        postgres_session._execute(
            f"CREATE TABLE {name} (id INT, x INT, a INT[], v INT[], j JSONB, js JSONB[])"
        )
        postgres_session._cur.executemany(
            f"INSERT INTO {name} VALUES (%s, %s, %s::INT[], %s::INT[], %s::JSONB, %s::JSONB[])",
            [
                (
                    1,
                    0,
                    "[0:1]={10,30}",
                    "[0:1][5:6]={{10,20},{30,40}}",
                    '["one"]',
                    '[0:1]={"{\\"k\\":1}","{\\"k\\":2}"}',
                ),
                (
                    2,
                    0,
                    "[5:6]={30,10}",
                    "[0:1][5:6]={{50,60},{70,80}}",
                    '["one"]',
                    '[5:6]={"{\\"k\\":9}","{\\"k\\":8}"}',
                ),
                (
                    3,
                    0,
                    "[0:1]={NULL,30}",
                    "{}",
                    '["one"]',
                    "{}",
                ),
                (
                    4,
                    0,
                    "{30,10}",
                    None,
                    '["one"]',
                    None,
                ),
            ],
        )

    for idx, (cond, ids) in enumerate(
        [
            # a[0] == 30 matches rows 2 ([5:6]={30,10}) and 4 ({30,10}), NOT row 1 or 3
            (lambda t: (t["j"][0] == '"one"') & (t["a"][0] == 30), [2, 4]),
            # a[1] == 30 matches rows 1 and 3
            (lambda t: (t["j"][0] == '"one"') & (t["a"][1] == 30), [1, 3]),
            # a[0].isNull() matches row 3
            (lambda t: (t["j"][0] == '"one"') & t["a"][0].isNull(), [3]),
            # 2D non-default lower bounds v[0][1] == 20 matches row 1
            (lambda t: (t["j"][0] == '"one"') & (t["v"][0][1] == 20), [1]),
            # 1D non-default lower bound jsonb[] js[0]["k"] == 9 matches row 2
            (lambda t: (t["j"][0] == '"one"') & (t["js"][0]["k"].cast("int") == 9), [2]),
        ]
    ):
        tbl = f"lb_{idx}"
        make_lb(tbl)
        check(postgres_session, tbl, cond, ids)


@pytest.mark.parametrize("kind", ["ctas", "saveAsTable", "like_ctas", "ddl_1d_with_2d"])
def test_pg_multidim_cardinality_and_array_max_min(postgres_session, kind):
    _create_unreliable_2d_table(postgres_session, "m2d_fn1", kind)
    # SQL cardinality(v) matches Spark F.size(v) (outer length 2, not total elements 4)
    check(
        postgres_session,
        "m2d_fn1",
        lambda t: changed_lookups(t) & F.expr("cardinality(v) = 2"),
        [1, 3],
    )
    _create_unreliable_2d_table(postgres_session, "m2d_fn2", kind)
    check(
        postgres_session,
        "m2d_fn2",
        lambda t: changed_lookups(t) & F.expr("cardinality(v) = 4"),
        [],
    )
    # Stored value: UPDATE sets x = F.size(v) + 0 -> stores 2 (not 4) on SQLGlot >= 30.33
    _create_unreliable_2d_table(postgres_session, "m2d_fn3", kind)
    t = postgres_session.table("m2d_fn3")
    if tuple(map(int, version("sqlglot").split(".")[:2])) >= (30, 33):
        t.update({"x": F.size(t["v"]) + 0}, where=changed_lookups(t)).execute()
        assert stored(postgres_session, "m2d_fn3") == [(1, 2), (2, 0), (3, 2), (4, 0), (5, None)]
    else:
        before = stored(postgres_session, "m2d_fn3", "*")
        with pytest.raises(ValueError, match="no rows were changed.*30.33"):
            t.update({"x": F.size(t["v"]) + 0}, where=changed_lookups(t)).execute()
        assert stored(postgres_session, "m2d_fn3", "*") == before
    # Stored value via MERGE: cardinality(v) -> stores 2 (not 4)
    _create_unreliable_2d_table(postgres_session, "m2d_fn4", kind)
    t4 = postgres_session.table("m2d_fn4")
    src = t4.select("id", F.expr("cardinality(v)").alias("c"), "a", "j")
    t4.merge(
        src,
        (t4["id"] == src["id"]) & changed_lookups(src),
        [WhenMatched().update({"x": src["c"]})],
    ).execute()
    assert stored(postgres_session, "m2d_fn4") == [(1, 2), (2, 0), (3, 2), (4, 0), (5, None)]


@pytest.mark.parametrize("kind", ["ctas", "ddl_1d_with_2d"])
@pytest.mark.parametrize(
    "condition",
    [
        lambda t: F.array_max(t["v"]).isNull(),
        lambda t: F.array_min(t["v"]).isNull(),
        lambda t: F.array_contains(t["v"], F.lit(1)),
        lambda t: F.expr("array_contains(v, 1)"),
        lambda t: F.array_join(t["v"], ",") == "1,2,3,4",
    ],
    ids=["array_max", "array_min", "array_contains", "expr_array_contains", "array_join"],
)
def test_pg_multidim_array_functions_abort_atomically(postgres_session, kind, condition):
    rows_sql = (
        "SELECT 1 AS id, 0 AS x, ARRAY[30] AS a, '[\"one\"]'::JSONB AS j, "
        "ARRAY[ARRAY[NULL::INT]] AS v "
        "UNION ALL SELECT 2, 0, ARRAY[30], '[\"one\"]'::JSONB, ARRAY[[1, 2], [3, 4]] "
        "UNION ALL SELECT 3, 0, ARRAY[7], '[\"two\"]'::JSONB, ARRAY[[5, 6], [7, 8]]"
    )
    if kind == "ctas":
        postgres_session._execute(f"CREATE TABLE m2d_agg AS {rows_sql}")
    else:
        postgres_session._execute(
            f"CREATE TABLE m2d_agg (id INT, x INT, a INT[], j JSONB, v INT[]); "
            f"INSERT INTO m2d_agg {rows_sql}"
        )
    before = stored(postgres_session, "m2d_agg", "*")
    for statement in get_statements(
        postgres_session, "m2d_agg", lambda t: changed_lookups(t) & condition(t)
    ):
        postgres_session._execute("SAVEPOINT before_agg")
        with pytest.raises(
            psycopg2.errors.InvalidTextRepresentation,
            match="SQLFrame Postgres runtime guard.*v.*roll back",
        ):
            statement.execute()
        postgres_session._execute("ROLLBACK TO before_agg")
        assert stored(postgres_session, "m2d_agg", "*") == before


def test_pg_multidim_array_max_in_merge_stored_value_aborts_atomically(postgres_session):
    postgres_session._execute(
        "CREATE TABLE m2d_mv AS "
        "SELECT 1 AS id, 0 AS x, ARRAY[30] AS a, '[\"one\"]'::JSONB AS j, "
        "ARRAY[[1, 2], [3, 4]] AS v"
    )
    before = stored(postgres_session, "m2d_mv", "*")
    target = postgres_session.table("m2d_mv")
    src = target.select("id", F.array_max(target["v"]).alias("mx"), "a", "j")
    postgres_session._execute("SAVEPOINT before_mv")
    with pytest.raises(
        psycopg2.errors.InvalidTextRepresentation,
        match="SQLFrame Postgres runtime guard.*v.*roll back",
    ):
        target.merge(
            src,
            (target["id"] == src["id"]) & changed_lookups(src),
            [WhenMatched().update({"x": src["mx"]})],
        ).execute()
    postgres_session._execute("ROLLBACK TO before_mv")
    assert stored(postgres_session, "m2d_mv", "*") == before


def test_pg_declared_2d_array_functions_refused_before_dml(postgres_session, monkeypatch):
    sent = record_sql(postgres_session, monkeypatch)
    postgres_session._execute(
        "CREATE TABLE d2d_fn (id INT, x INT, a INT[], j JSONB, v INT[][]); "
        "INSERT INTO d2d_fn VALUES (1, 0, ARRAY[30], '[\"one\"]'::JSONB, ARRAY[[1, 2], [3, 4]])"
    )
    for cond, reason in [
        (lambda t: F.array_max(t["v"]).isNull(), "arrays are in another order"),
        (lambda t: F.array_min(t["v"]).isNull(), "arrays are in another order"),
        (lambda t: F.expr("cardinality(v) = 2"), "two dimensions"),
        (lambda t: F.array_contains(t["v"], F.lit(1)), "two dimensions"),
    ]:
        check_refused(
            postgres_session,
            sent,
            "d2d_fn",
            lambda t, c=cond: changed_lookups(t) & c(t),
            reason,
        )


def test_pg_1d_cardinality_and_array_max_min_safe_controls(postgres_session):
    rows_sql = (
        "SELECT 1 AS id, 0 AS x, ARRAY[30] AS a, '[\"one\"]'::JSONB AS j, ARRAY[1, 2] AS v "
        "UNION ALL SELECT 2, 0, ARRAY[30], '[\"one\"]'::JSONB, ARRAY[NULL::INT, 2] "
        "UNION ALL SELECT 3, 0, ARRAY[30], '[\"one\"]'::JSONB, ARRAY[NULL::INT] "
        "UNION ALL SELECT 4, 0, ARRAY[30], '[\"one\"]'::JSONB, '{}'::INT[] "
        "UNION ALL SELECT 5, 0, ARRAY[30], '[\"one\"]'::JSONB, NULL::INT[]"
    )
    for idx, (cond, ids) in enumerate(
        [
            (lambda t: F.expr("cardinality(v) = 2"), [1, 2]),
            (lambda t: F.array_max(t["v"]).isNull(), [3, 4, 5]),
            (lambda t: F.array_min(t["v"]).isNull(), [3, 4, 5]),
            (lambda t: F.array_contains(t["v"], F.lit(2)), [1, 2]),
            (lambda t: F.array_join(t["v"], ",") == "1,2", [1]),
        ]
    ):
        tbl = f"one_d_fn_{idx}"
        postgres_session._execute(f"CREATE TABLE {tbl} AS {rows_sql}")
        check(postgres_session, tbl, lambda t, c=cond: changed_lookups(t) & c(t), ids)


def test_pg_runtime_guard_transaction_and_sequence_effects(postgres_session):
    _create_unreliable_2d_table(postgres_session, "m2d_tx", "ctas")
    postgres_session._execute("CREATE SEQUENCE m2d_seq START 1")
    postgres_session._execute("CREATE TABLE m2d_log (id INT)")
    postgres_session._conn.commit()
    before = stored(postgres_session, "m2d_tx", "*")

    # Start an open transaction with an uncommitted insert and sequence nextval.
    postgres_session._execute("INSERT INTO m2d_log VALUES (nextval('m2d_seq'))")
    t = postgres_session.table("m2d_tx")
    with pytest.raises(
        psycopg2.errors.InvalidTextRepresentation,
        match="SQLFrame Postgres runtime guard.*v.*roll back",
    ) as err:
        t.delete(changed_lookups(t) & (F.coalesce(t["v"][0], F.lit(99)) == 99)).execute()
    assert "F.element_at" not in str(err.value)

    # The open transaction is aborted until rolled back.
    with pytest.raises(psycopg2.errors.InFailedSqlTransaction):
        postgres_session._execute("SELECT 1")
    postgres_session._conn.rollback()

    # Rolling back discards the uncommitted insert and leaves m2d_tx untouched, while sequences stay advanced.
    assert stored(postgres_session, "m2d_tx", "*") == before
    assert stored(postgres_session, "m2d_log", "*") == []
    postgres_session._cur.execute("SELECT nextval('m2d_seq')")
    assert postgres_session._cur.fetchone()[0] == 2


@pytest.mark.parametrize(
    "pattern, reason",
    [
        (r"(?m)^b", "flags"),
        (r"(?m)[^a]", "flags"),
        (r"(?x)[ ,]", "flags"),
        (r"(?x)\s+", "flags"),
        (r"(?U)\w+", "flags"),
        (r"(?d)^b", "flags"),
        (r"\x41b", "two digits"),
        (r"\x2Cb", "two digits"),
        (r"[\x41b]", "two digits"),
        (r"[\D,]+", "digits"),
        (r"[a\D]+", "digits"),
    ],
)
def test_pg_expanded_regex_patterns_are_refused(postgres_session, monkeypatch, pattern, reason):
    sent = record_sql(postgres_session, monkeypatch)
    postgres_session._execute("CREATE TABLE rx (id INT, x INT, a INT[], j JSONB, txt TEXT)")
    postgres_session._cur.execute(
        "INSERT INTO rx VALUES (%s, %s, %s, %s, %s)",
        (1, 0, [30], '["one"]', "a\nb"),
    )
    check_refused(
        postgres_session,
        sent,
        "rx",
        lambda t: changed_lookups(t) & (F.size(F.split(t["txt"], pattern)) == 2),
        reason,
    )


@pytest.mark.parametrize(
    "pattern, expected_ids",
    [
        (r"\\x41b", [1]),
        (r"\x41", [2]),
        (r"\d+", [1, 3]),
        (r"\D+", [1, 3]),
        (r"[\d,]+", [1, 3, 4]),
    ],
    ids=["escaped \\\\x41b", "2-hex \\x41", "\\d+", "\\D+", "[\\d,]+"],
)
def test_pg_safe_and_normalized_regex_patterns_run(postgres_session, pattern, expected_ids):
    postgres_session._execute("CREATE TABLE rx_ok (id INT, x INT, a INT[], j JSONB, txt TEXT)")
    postgres_session._cur.executemany(
        "INSERT INTO rx_ok VALUES (%s, %s, %s, %s, %s)",
        [
            (1, 0, [30], '["one"]', "p\\x41bq"),
            (2, 0, [30], '["one"]', "pAq"),
            (3, 0, [30], '["one"]', "a1b"),
            (4, 0, [30], '["one"]', "a,b"),
            (5, 0, [30], '["one"]', "a\u0663b"),  # Arabic-Indic digit 3: NOT matched by ASCII [0-9]
            (9, 0, [7], '["two"]', "a1b"),
        ],
    )
    expected_size = 3 if pattern == r"\D+" else 2
    check(
        postgres_session,
        "rx_ok",
        lambda t: changed_lookups(t) & (F.size(F.split(t["txt"], pattern)) == expected_size),
        expected_ids,
    )


def _create_pg_fn_policy_table(session, name="pg_fn"):
    session._execute(
        "CREATE OR REPLACE FUNCTION my_pg_udf(v INT) RETURNS INT LANGUAGE SQL AS $$ SELECT v + 1 $$"
    )
    session._execute(
        f"DROP TABLE IF EXISTS {name}; CREATE TABLE {name} ("
        "id INT, x INT, a INT[], j JSONB, k DOUBLE PRECISION, v DOUBLE PRECISION, "
        "dec DECIMAL(10, 2), s TEXT, dt DATE, d1 DATE, d2 DATE)"
    )
    session._cur.executemany(
        f"INSERT INTO {name} VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        [
            (1, 0, [30], '["one"]', 2.0, 2.5, 5.75, "a", "2024-01-07", "2024-01-15", "2024-02-10"),
            (2, 0, [30], '["one"]', 3.0, 3.0, 6.25, "b", "2024-01-08", "2024-01-01", "2024-03-01"),
            (3, 0, [30], '["one"]', 4.0, 1.0, 2.00, "B", "2024-01-09", "2024-01-01", "2024-02-01"),
            (4, 0, [30], '["one"]', 5.0, 1.0, 2.00, "Z", "2024-01-10", "2024-01-01", "2024-02-01"),
            (9, 0, [7], '["two"]', 2.0, 2.5, 1.00, "z", "2024-01-07", "2024-01-15", "2024-02-10"),
        ],
    )


UNVERIFIED_PG_CONDITIONS = {
    "ln": (lambda t: F.ln(t["k"]) > 0, "ln"),
    "log": (lambda t: F.log(t["k"]) > 0, "ln"),
    "log(2, k)": (lambda t: F.log(2.0, t["k"]) > 0, "log"),
    "log2": (lambda t: F.log2(t["k"]) > 0, "log"),
    "log10": (lambda t: F.log10(t["k"]) > 0, "log"),
    "dayofweek Sunday": (lambda t: F.dayofweek(t["dt"]) > 1, "dayofweek"),
    "months_between": (lambda t: F.months_between(t["d2"], t["d1"]) < 1, "months_between"),
    "age SQL": (lambda t: F.expr("age(d2, d1) IS NOT NULL"), "age"),
    "rint(2.5)": (lambda t: F.rint(t["v"]) == 3, "`rint`"),
    "typeof": (lambda t: F.typeof(t["id"]) != "int", "typeof"),
    "hashtext": (lambda t: F.expr("hashtext(s) != 0"), "hashtext"),
    "md5": (lambda t: F.md5(t["s"]) != "", "md5"),
    "custom UDF": (lambda t: F.expr("my_pg_udf(id) > 0"), "my_pg_udf"),
    "nested unverified": (lambda t: F.abs(F.ln(t["k"])) > 0, "ln"),
    "SQL text ln": (lambda t: F.expr("ln(k) + 1 > 0"), "ln"),
    "signum(NaN)": (lambda t: F.signum(t["v"]) == 0, "sign"),
    "overlay": (lambda t: F.overlay(t["s"], F.lit("XY"), F.lit(2), F.lit(-1)) == "aXY", "overlay"),
    "endswith": (lambda t: F.endswith(t["s"], F.lit("%")), "endswith"),
    "locate(pos=0)": (lambda t: F.locate("a", t["s"], 0) == 1, "locate"),
    "date_format(SSS)": (lambda t: F.date_format(t["dt"], "SSS") == "000", "date_format"),
    "to_date(fmt)": (lambda t: F.to_date(t["s"], "dd-MM-yyyy").isNotNull(), "to_date"),
    "to_timestamp(fmt)": (
        lambda t: F.to_timestamp(t["s"], "yyyy-MM-dd").isNotNull(),
        "to_timestamp",
    ),
    "unix_timestamp": (
        lambda t: F.unix_timestamp(F.lit("5.1.2024"), "d.M.yyyy") > t["id"],
        "extract(epoch)",
    ),
    "date_trunc": (lambda t: F.date_trunc("week", t["dt"]) == t["dt"], "date_trunc"),
    "get_json_object": (lambda t: F.get_json_object(t["s"], "$.a").isNull(), "get_json_object"),
    "upper(eszett)": (lambda t: F.upper(t["s"]) == "SS", "upper"),
    "upper(non-ascii)": (lambda t: F.upper(t["s"]) == "É", "upper"),
    "lower(turkish-I)": (lambda t: F.lower(t["s"]) == "i", "lower"),
    "extract(epoch)": (
        lambda t: F.expr("EXTRACT(EPOCH FROM CAST('2024-01-05 14:05:09' AS TIMESTAMP)) > 0"),
        "extract(epoch)",
    ),
    "year(string)": (lambda t: F.expr("year(s) = 2024"), "is a date there"),
    "date_add(string)": (lambda t: F.expr("date_add(s, 1) > dt"), "date_add"),
}


@pytest.mark.parametrize(
    "condition, reason",
    UNVERIFIED_PG_CONDITIONS.values(),
    ids=UNVERIFIED_PG_CONDITIONS,
)
def test_pg_unverified_function_in_affected_write_condition_is_refused(
    postgres_session, monkeypatch, condition, reason
):
    sent = record_sql(postgres_session, monkeypatch)
    _create_pg_fn_policy_table(postgres_session)
    check_refused(
        postgres_session, sent, "pg_fn", lambda t: changed_lookups(t) & condition(t), reason
    )


def test_pg_unverified_function_in_merge_source_is_refused(postgres_session, monkeypatch):
    sent = record_sql(postgres_session, monkeypatch)
    _create_pg_fn_policy_table(postgres_session, "pg_fn_t")
    _create_pg_fn_policy_table(postgres_session, "pg_fn_s")
    target, src = postgres_session.table("pg_fn_t"), postgres_session.table("pg_fn_s")
    before = stored(postgres_session, "pg_fn_t", "*")
    filtered_src = src.where(changed_lookups(src) & (F.dayofweek(src["dt"]) > 1))
    sent.clear()
    with pytest.raises(ValueError, match="no rows were changed.*dayofweek"):
        target.merge(
            filtered_src,
            target["id"] == filtered_src["id"],
            [WhenMatched().update({"x": F.lit(5)})],
        ).execute()
    assert all(sql.startswith(READS_TYPES) for sql in sent)
    assert stored(postgres_session, "pg_fn_t", "*") == before


def test_pg_text_order_follows_database_locale_and_keeps_function_guards(
    postgres_session, monkeypatch
):
    sent = record_sql(postgres_session, monkeypatch)
    _create_pg_fn_policy_table(postgres_session, "pg_ord")
    # Native PostgreSQL defines the expected text order for the active database locale.
    postgres_session._cur.execute(
        "SELECT id FROM pg_ord WHERE a[1] = 30 AND j[0] = '\"one\"' AND s > 'a' ORDER BY id"
    )
    native_ids = [r[0] for r in postgres_session._cur.fetchall()]
    check(postgres_session, "pg_ord", lambda t: changed_lookups(t) & (t["s"] > "a"), native_ids)

    # Text ordering exception does NOT waive unverified-function safeguards in the same statement.
    _create_pg_fn_policy_table(postgres_session, "pg_ord_guard")
    for cond, reason in [
        (lambda t: (t["s"] > "a") & (F.dayofweek(t["dt"]) > 1), "dayofweek"),
        (lambda t: (t["s"] > "a") & F.expr("my_pg_udf(id) > 0"), "my_pg_udf"),
    ]:
        check_refused(
            postgres_session,
            sent,
            "pg_ord_guard",
            lambda t, c=cond: changed_lookups(t) & c(t),
            reason,
        )


def test_pg_verified_controls_and_unaffected_writes_still_run(postgres_session):
    for cond, expected in [
        (lambda t: F.abs(t["v"]) > 2.6, [2]),
        (lambda t: F.floor(t["v"]) == 2, [1]),
        (lambda t: F.round(t["v"]) == 3, [1, 2]),
        (lambda t: F.upper(F.trim(t["s"])) == "B", [2, 3]),
        (lambda t: F.ascii(t["s"]) == ord("a"), [1]),
        (lambda t: F.year(t["dt"]) == 2024, [1, 2, 3, 4]),
    ]:
        _create_pg_fn_policy_table(postgres_session, "pg_ok")
        check(postgres_session, "pg_ok", lambda t, c=cond: changed_lookups(t) & c(t), expected)

    # Reads and unaffected writes (no lookup / element_at) still run with unverified functions.
    _create_pg_fn_policy_table(postgres_session, "pg_unaff")
    t = postgres_session.table("pg_unaff")
    assert len(t.where(F.dayofweek(t["dt"]) > 1).select("id").collect()) >= 1
    t.update({"x": F.lit(5)}, where=(t["id"] == 1) & (F.dayofweek(t["dt"]) > 1)).execute()
    t.update(
        {"x": F.lit(7)},
        where=(F.element_at(t["a"], 1) == 30) & (F.rint(t["v"]) == 3) & (t["id"] == 1),
    ).execute()
    assert stored(postgres_session, "pg_unaff") == [(1, 7), (2, 0), (3, 0), (4, 0), (9, 0)]


def test_review_pg_round_double_and_floor_ceil_nan_match_spark(postgres_session, monkeypatch):
    sent = record_sql(postgres_session, monkeypatch)

    # round(double) near 2.5, 0.5, and at 16 digits must match Spark (not 15-digit NUMERIC cast).
    for tbl, col_vals, cond, expected_deleted in [
        ("pg_rn1", ("2.4999999999999996", "5.5"), lambda t: F.round(t["v"]) > 2, [2]),
        ("pg_rn2", ("0.49999999999999994", "5.5"), lambda t: F.round(t["v"]) == 0, [1]),
        (
            "pg_rn3",
            ("1234567890123456", "5.5"),
            lambda t: F.round(t["v"]) == 1234567890123456,
            [1],
        ),
        (
            "pg_rn4",
            ("1234567890123456", "5.5"),
            lambda t: F.round(t["v"], 0) == 1234567890123456,
            [1],
        ),
        ("pg_fn1", ("'NaN'", "5.5"), lambda t: F.floor(t["v"]) > 2, [2]),
        ("pg_fn2", ("'NaN'", "5.5"), lambda t: F.floor(t["v"]) == 0, [1]),
        ("pg_fn3", ("'NaN'", "5.5"), lambda t: F.ceil(t["v"]) >= 3, [2]),
    ]:
        postgres_session._execute(
            f"CREATE TABLE {tbl} (id INT, x INT, a INT[], j JSONB, v FLOAT8); "
            f"INSERT INTO {tbl} VALUES "
            f"(1, 0, ARRAY[30, 10], '[\"one\"]'::JSONB, {col_vals[0]}), "
            f"(2, 0, ARRAY[30, 10], '[\"one\"]'::JSONB, {col_vals[1]}), "
            f"(3, 0, ARRAY[7, 10], '[\"two\"]'::JSONB, {col_vals[0]})"
        )
        df = postgres_session.table(tbl)
        df.delete(changed_lookups(df) & cond(df)).execute()
        remaining = [r[0] for r in stored(postgres_session, tbl, "id")]
        assert remaining == [i for i in (1, 2, 3) if i not in expected_deleted], tbl

    # Stored floor(NaN) / round(2.4999999999999996) / round(1234567890123456) into DOUBLE & INT.
    postgres_session._execute(
        "CREATE TABLE pg_rn_val (id INT, out_n INT, out_d FLOAT8, a INT[], j JSONB, v FLOAT8); "
        "INSERT INTO pg_rn_val VALUES "
        "(1, 0, 0.0, ARRAY[30, 10], '[\"one\"]'::JSONB, 'NaN'), "
        "(2, 0, 0.0, ARRAY[30, 10], '[\"one\"]'::JSONB, 2.4999999999999996), "
        "(3, 0, 0.0, ARRAY[7, 10], '[\"two\"]'::JSONB, 'NaN')"
    )
    df = postgres_session.table("pg_rn_val")
    df.update(
        {"out_n": F.floor(df["v"]) + 0, "out_d": F.ceil(df["v"]) + 0},
        where=changed_lookups(df),
    ).execute()
    assert stored(postgres_session, "pg_rn_val", "id, out_n, out_d") == [
        (1, 0, 0.0),
        (2, 2, 3.0),
        (3, 0, 0.0),
    ]

    # Non-zero scale round(double, 1) and scaled floor/ceil must be refused before DML.
    postgres_session._execute(
        "CREATE TABLE pg_rn_ref (id INT, x INT, a INT[], j JSONB, v FLOAT8); "
        "INSERT INTO pg_rn_ref VALUES (1, 0, ARRAY[30], '[\"one\"]'::JSONB, 1234567890123456)"
    )
    for cond, reason in [
        (lambda t: F.round(t["v"], 1) == 1234567890123456, "`round`"),
        (lambda t: F.expr("floor(v, 1) > 0"), "scale"),
        (lambda t: F.expr("ceil(v, 1) > 0"), "scale"),
    ]:
        check_refused(
            postgres_session,
            sent,
            "pg_rn_ref",
            lambda t, c=cond: changed_lookups(t) & c(t),
            reason,
        )


def test_review_pg_stored_values_fractional_seconds_and_domains_refused(
    postgres_session, monkeypatch
):
    sent = record_sql(postgres_session, monkeypatch)
    postgres_session._execute("DROP DOMAIN IF EXISTS pg_pos_int2 CASCADE")
    postgres_session._execute("DROP DOMAIN IF EXISTS pg_pos_int CASCADE")
    postgres_session._execute("CREATE DOMAIN pg_pos_int AS INT CHECK (VALUE >= 0)")
    postgres_session._execute("CREATE DOMAIN pg_pos_int2 AS pg_pos_int")
    postgres_session._execute(
        "CREATE TABLE pg_sv ("
        "id INT, out_n INT, out_d FLOAT8, out_s TEXT, dom pg_pos_int, dom2 pg_pos_int2, "
        "a INT[], j JSONB, d DATE, e DATE, ts TIMESTAMP, s TEXT)"
    )
    postgres_session._cur.executemany(
        "INSERT INTO pg_sv VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        [
            (
                1,
                0,
                0.0,
                "",
                0,
                0,
                [30, 10],
                '["one"]',
                "2024-01-07",
                "2024-02-15",
                "2024-01-01 10:00:59.9",
                "a_b",
            ),
            (
                2,
                0,
                0.0,
                "",
                0,
                0,
                [30, 10],
                '["one"]',
                "2024-01-08",
                "2024-03-05",
                "2024-01-01 10:00:10.0",
                "c_d",
            ),
            (
                3,
                0,
                0.0,
                "",
                0,
                0,
                [7, 10],
                '["two"]',
                "2024-01-07",
                "2024-02-15",
                "2024-01-01 10:00:59.9",
                "a_b",
            ),
        ],
    )
    before = stored(postgres_session, "pg_sv", "*")
    # Hand-register the table containing custom Postgres DOMAIN columns (even with a stale/wrong
    # type for `dom` and `dom2`); prepare_statement must resolve live base types via pg_type.
    postgres_session.catalog.add_table(
        "pg_sv",
        {
            "id": "int",
            "out_n": "int",
            "out_d": "double",
            "out_s": "string",
            "dom": "double",
            "dom2": "double",
            "a": "array<int>",
            "j": "jsonb",
            "d": "date",
            "e": "date",
            "ts": "timestamp",
            "s": "string",
        },
    )
    df = postgres_session.table("pg_sv")

    # Confirmed Spark-differing stored values, fractional seconds in sums, and domain destinations.
    refused_updates = [
        ({"out_n": F.dayofweek(df["d"]) + 0}, "`dayofweek`"),
        ({"out_d": F.months_between(df["e"], df["d"]) + 0}, "`months_between`"),
        ({"out_n": F.second(df["ts"]) + 0}, "`second`"),
        ({"out_n": F.minute(df["ts"]) * 60 + F.second(df["ts"])}, "`second`"),
        ({"out_s": F.upper(df["s"])}, "`upper`"),
        ({"out_s": F.initcap(df["s"])}, "`initcap`"),
        ({"out_s": F.date_format(df["ts"], "SSS")}, "`date_format`"),
        ({"out_s": F.date_format(df["ts"], "h a")}, "`date_format`"),
        ({"out_s": F.typeof(df["id"])}, "`typeof`"),
        ({"out_s": F.base64(df["s"])}, "`base64`"),
        ({"out_s": F.format_number(df["out_d"], 0)}, "`format_number`"),
        ({"dom": df["a"][0] / 4}, "rounds a fraction"),
        ({"dom2": df["a"][0] / 4}, "rounds a fraction"),
    ]
    for assign, reason in refused_updates:
        sent.clear()
        with pytest.raises(ValueError, match="no rows were changed") as error:
            df.update(assign, where=changed_lookups(df)).execute()
        assert reason in str(error.value), (assign, str(error.value))
        assert all(sql.startswith(READS_TYPES) for sql in sent)
        assert stored(postgres_session, "pg_sv", "*") == before

    # MERGE matched updates and inserts must also refuse dayofweek, fractional seconds, and domains
    # without leaking internal `t<digits>.` source aliases.
    postgres_session._execute("CREATE TABLE pg_sv_tgt AS SELECT * FROM pg_sv")
    postgres_session.catalog.add_table(
        "pg_sv_tgt",
        {
            "id": "int",
            "out_n": "int",
            "out_d": "double",
            "out_s": "string",
            "dom": "double",
            "dom2": "double",
            "a": "array<int>",
            "j": "jsonb",
            "d": "date",
            "e": "date",
            "ts": "timestamp",
            "s": "string",
        },
    )
    target = postgres_session.table("pg_sv_tgt")
    before_tgt = stored(postgres_session, "pg_sv_tgt", "*")
    for clauses, reason in [
        ([WhenMatched(changed_lookups(df)).update({"out_n": F.dayofweek(df["d"])})], "`dayofweek`"),
        (
            [WhenMatched(changed_lookups(df)).update({"out_n": F.second(df["ts"]) + 0})],
            "`second`",
        ),
        ([WhenMatched(changed_lookups(df)).update({"dom": df["a"][0] / 4})], "rounds a fraction"),
        (
            [
                WhenNotMatched(changed_lookups(df)).insert(
                    {"id": df["id"] + 100, "out_n": F.dayofweek(df["d"])}
                )
            ],
            "`dayofweek`",
        ),
        (
            [
                WhenNotMatched(changed_lookups(df)).insert(
                    {"id": df["id"] + 100, "dom": df["a"][0] / 4}
                )
            ],
            "rounds a fraction",
        ),
    ]:
        sent.clear()
        with pytest.raises(ValueError, match="no rows were changed") as error:
            target.merge(df, target["id"] == df["id"], clauses).execute()
        assert reason in str(error.value)
        assert not re.search(r"\bt\d{6,}\.", str(error.value))
        assert all(sql.startswith(READS_TYPES) for sql in sent)
        assert stored(postgres_session, "pg_sv_tgt", "*") == before_tgt

    # Safe controls: floor(second(ts)) into INT and floor(a[0]/4) into DOMAIN both run and match Spark.
    df.update(
        {"out_n": F.floor(F.second(df["ts"])) + 0, "dom": F.floor(df["a"][0] / 4) + 0},
        where=changed_lookups(df),
    ).execute()
    assert stored(postgres_session, "pg_sv", "id, out_n, dom") == [
        (1, 59, 7),
        (2, 10, 7),
        (3, 0, 0),
    ]


def test_review_pg_multidim_select_explode_exists_filter_and_no_element_at_advice(
    postgres_session,
):
    # 1. MERGE with SELECT-list explode() on a CTAS 2D array must abort (0 rows inserted, not 4!).
    postgres_session._execute(
        "CREATE TABLE pg_ex_src AS "
        "SELECT 1 AS id, ARRAY[30, 10] AS a, '[\"one\"]'::JSONB AS j, "
        "ARRAY[[1, 2], [3, 4]] AS v "
        "UNION ALL SELECT 2, ARRAY[30, 10], '[\"one\"]'::JSONB, ARRAY[[5, 6], [7, 8]] "
        "UNION ALL SELECT 3, ARRAY[7, 10], '[\"two\"]'::JSONB, ARRAY[[1, 2], [3, 4]]"
    )
    postgres_session._execute("CREATE TABLE pg_ex_tgt (id INT)")
    src_df = postgres_session.table("pg_ex_src")
    tgt = postgres_session.table("pg_ex_tgt")
    exploded = (
        src_df.where(changed_lookups(src_df))
        .select(src_df["id"], F.explode(src_df["v"]).alias("e"))
        .select("id")
    )
    postgres_session._execute("SAVEPOINT before_explode")
    with pytest.raises(
        psycopg2.errors.InvalidTextRepresentation,
        match="SQLFrame Postgres runtime guard.*v.*roll back",
    ) as err:
        tgt.merge(
            exploded, tgt["id"] == exploded["id"], [WhenNotMatched().insert({"id": exploded["id"]})]
        ).execute()
    assert "F.element_at" not in str(err.value)
    postgres_session._execute("ROLLBACK TO before_explode")
    assert stored(postgres_session, "pg_ex_tgt", "id") == []

    # 1D safe control for SELECT-list explode() runs cleanly and matches Spark.
    postgres_session._execute(
        "CREATE TABLE pg_ex_1d AS "
        "SELECT 1 AS id, ARRAY[30, 10] AS a, '[\"one\"]'::JSONB AS j, ARRAY[1, 2] AS v "
        "UNION ALL SELECT 2, ARRAY[30, 10], '[\"one\"]'::JSONB, '{}'::INT[] "
        "UNION ALL SELECT 3, ARRAY[7, 10], '[\"two\"]'::JSONB, ARRAY[9]"
    )
    src1 = postgres_session.table("pg_ex_1d")
    exp1 = (
        src1.where(changed_lookups(src1))
        .select(src1["id"], F.explode(src1["v"]).alias("e"))
        .select("id")
    )
    tgt.merge(
        exp1, tgt["id"] == exp1["id"], [WhenNotMatched().insert({"id": exp1["id"]})]
    ).execute()
    assert stored(postgres_session, "pg_ex_tgt", "id") == [(1,), (1,)]

    # 2. SQL exists(v, x -> x IS NULL) and filter(v, x -> x IS NOT NULL) on CTAS 2D array must abort.
    if tuple(map(int, version("sqlglot").split(".")[:2])) >= (30, 32):
        postgres_session._execute(
            "CREATE TABLE pg_ef_2d AS "
            "SELECT 1 AS id, 0 AS x, ARRAY[30, 10] AS a, '[\"one\"]'::JSONB AS j, "
            "ARRAY[[NULL::INT, NULL::INT], [3, 4]] AS v "
            "UNION ALL SELECT 2, 0, ARRAY[30, 10], '[\"one\"]'::JSONB, ARRAY[[1, 2], [3, 4]] "
            "UNION ALL SELECT 3, 0, ARRAY[7, 10], '[\"two\"]'::JSONB, ARRAY[[NULL::INT, NULL::INT], [3, 4]]"
        )
        before_ef = stored(postgres_session, "pg_ef_2d", "*")
        for cond in [
            lambda t: F.expr("exists(v, x -> x IS NULL)"),
            lambda t: F.expr("size(filter(v, x -> x IS NOT NULL)) = 2"),
        ]:
            df_ef = postgres_session.table("pg_ef_2d")
            postgres_session._execute("SAVEPOINT before_ef")
            with pytest.raises(
                psycopg2.errors.InvalidTextRepresentation,
                match="SQLFrame Postgres runtime guard.*v.*roll back",
            ) as err:
                df_ef.delete(changed_lookups(df_ef) & cond(df_ef)).execute()
            assert "F.element_at" not in str(err.value)
            postgres_session._execute("ROLLBACK TO before_ef")
            assert stored(postgres_session, "pg_ef_2d", "*") == before_ef

        # 1D safe control for exists/filter runs and matches Spark.
        postgres_session._execute(
            "CREATE TABLE pg_ef_1d AS "
            "SELECT 1 AS id, 0 AS x, ARRAY[30, 10] AS a, '[\"one\"]'::JSONB AS j, ARRAY[NULL::INT, 2] AS v "
            "UNION ALL SELECT 2, 0, ARRAY[30, 10], '[\"one\"]'::JSONB, ARRAY[1, 2] "
            "UNION ALL SELECT 3, 0, ARRAY[7, 10], '[\"two\"]'::JSONB, ARRAY[NULL::INT, 2]"
        )
        check(
            postgres_session,
            "pg_ef_1d",
            lambda t: changed_lookups(t) & F.expr("size(filter(v, x -> x IS NOT NULL)) = 2"),
            [2],
        )


def test_review_pg_non_one_array_lower_bounds_in_cmp_pos_distinct_groupby(
    postgres_session, monkeypatch
):
    sent = record_sql(postgres_session, monkeypatch)

    def make_lb_ops(tbl):
        postgres_session._execute(
            f"CREATE TABLE {tbl} (id INT, x INT, a INT[], j JSONB, v INT[], v2 INT[])"
        )
        postgres_session._cur.executemany(
            f"INSERT INTO {tbl} VALUES (%s, %s, %s::INT[], %s::JSONB, %s::INT[], %s::INT[])",
            [
                (1, 0, "{30,10}", '["one"]', "[0:1]={30,10}", "{30,10}"),
                (2, 0, "{30,10}", '["one"]', "{30,10}", "{10,30}"),
                (3, 0, "{30,10}", '["one"]', "{}", "{}"),
                (4, 0, "{30,10}", '["one"]', None, None),
                (9, 0, "{7,10}", '["two"]', "[0:1]={30,10}", "{30,10}"),
            ],
        )

    for idx, (cond, ids) in enumerate(
        [
            # Equality & inequality rebase non-one lower bounds to match Spark
            (lambda t: t["v"] == F.array(F.lit(30), F.lit(10)), [1, 2]),
            (lambda t: t["v"] != F.array(F.lit(30), F.lit(10)), [3]),
            (lambda t: t["v"] == t["v2"], [1, 3]),
            (lambda t: t["v"].eqNullSafe(F.array(F.lit(30), F.lit(10))), [1, 2]),
            (lambda t: t["v"].isin(F.array(F.lit(30), F.lit(10))), [1, 2]),
            # array_position rebases [0:1]={30,10} so 30 is at position 1 (not 0)
            (lambda t: F.array_position(t["v"], F.lit(30)) == 1, [1, 2]),
        ]
    ):
        tbl = f"pg_lb_op_{idx}"
        make_lb_ops(tbl)
        check(postgres_session, tbl, lambda t, c=cond: changed_lookups(t) & c(t), ids)

    # DISTINCT and GROUP BY in MERGE source collapse [0:1]={30,10} and {30,10} into one group.
    make_lb_ops("pg_lb_dg")
    src_df = postgres_session.table("pg_lb_dg")
    postgres_session._execute("CREATE TABLE pg_lb_dist_tgt (v INT[])")
    dist_tgt = postgres_session.table("pg_lb_dist_tgt")
    dist_src = (
        src_df.where(changed_lookups(src_df) & src_df["v"].isNotNull()).select("v").distinct()
    )
    dist_tgt.merge(
        dist_src,
        dist_tgt["v"] == dist_src["v"],
        [WhenNotMatched().insert({"v": dist_src["v"]})],
    ).execute()
    postgres_session._cur.execute("SELECT v FROM pg_lb_dist_tgt ORDER BY cardinality(v)")
    assert [r[0] for r in postgres_session._cur.fetchall()] == [[], [30, 10]]

    postgres_session._execute("CREATE TABLE pg_lb_grp_tgt (v INT[], cnt BIGINT)")
    grp_tgt = postgres_session.table("pg_lb_grp_tgt")
    grp_src = (
        src_df.where(changed_lookups(src_df) & src_df["v"].isNotNull())
        .groupBy("v")
        .agg(F.count("*").alias("cnt"))
    )
    grp_tgt.merge(
        grp_src,
        grp_tgt["v"] == grp_src["v"],
        [WhenNotMatched().insert({"v": grp_src["v"], "cnt": grp_src["cnt"]})],
    ).execute()
    postgres_session._cur.execute("SELECT v, cnt FROM pg_lb_grp_tgt ORDER BY cardinality(v)")
    assert [(r[0], r[1]) for r in postgres_session._cur.fetchall()] == [([], 1), ([30, 10], 2)]

    # Fail-closed refusal on unexpanded SELECT DISTINCT * subquery over a table with array columns.
    check_refused(
        postgres_session,
        sent,
        "pg_lb_dg",
        lambda t: (
            changed_lookups(t)
            & F.expr("(SELECT COUNT(*) FROM (SELECT DISTINCT * FROM pg_lb_dg) AS _q) > 0")
        ),
        "lower bound",
    )


def test_review_pg_operators_dates_and_varchar_char_destinations(postgres_session, monkeypatch):
    sent = record_sql(postgres_session, monkeypatch)

    # Python float literals match Spark (DOUBLE), SQL decimal vs REAL refused, ILIKE & CHAR(n) refused.
    postgres_session._execute(
        "CREATE TABLE pg_ops ("
        "id INT, x INT, a INT[], j JSONB, n INT, f REAL, dec DECIMAL(10, 2), "
        "s TEXT, s2 TEXT, c5 CHAR(5), d DATE, e DATE)"
    )
    postgres_session._cur.executemany(
        "INSERT INTO pg_ops VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        [
            (1, 0, [30, 10], '["one"]', 3, 0.1, 0.1, "É", "ab", "new", "2024-01-03", "2024-01-09"),
            (2, 0, [30, 10], '["one"]', 4, 0.5, 0.5, "ab", "cd", "old", "2024-01-03", "2024-01-10"),
            (3, 0, [7, 10], '["two"]', 3, 0.1, 0.1, "É", "ab", "new", "2024-01-03", "2024-01-09"),
        ],
    )
    df = postgres_session.table("pg_ops")
    for cond in [
        lambda t: t["n"] * 0.1 == 0.3,
        lambda t: t["f"].isin(0.1, 0.2),
        lambda t: t["f"] == 0.1,
    ]:
        check(postgres_session, "pg_ops", lambda t, c=cond: changed_lookups(t) & c(t), [])

    for cond, reason in [
        (lambda t: F.expr("f IN (0.1, 0.2)"), "`real`"),
        (lambda t: t["f"] == t["dec"], "`real`"),
        (lambda t: t["s"].ilike("é"), "`ILIKE`"),
        (lambda t: t["s"].ilike("k"), "`ILIKE`"),
        (lambda t: t["s"].ilike(t["s2"]), "`ILIKE`"),
        (lambda t: F.length(t["c5"]) == 5, "`char(n)`"),
        (lambda t: F.concat(t["c5"], F.lit("!")) == "new  !", "`char(n)`"),
        (lambda t: F.expr("datediff(week, d, e) > 0"), "datediff"),
        (lambda t: F.expr("datediff(quarter, d, e) > 0"), "datediff"),
    ]:
        check_refused(
            postgres_session,
            sent,
            "pg_ops",
            lambda t, c=cond: changed_lookups(t) & c(t),
            reason,
        )

    # Verified-safe Python datetime.date literals, SQL date_add, safe ILIKE, and month/year datediff run.
    for tbl, cond, expected_deleted in [
        ("pg_ok_d1", lambda t: t["d"] == F.lit(datetime.date(2024, 1, 3)), [1, 2]),
        ("pg_ok_d2", lambda t: t["d"].isin(datetime.date(2024, 1, 3)), [1, 2]),
        ("pg_ok_d3", lambda t: F.expr("date_add(d, 7) <= e"), [2]),
        ("pg_ok_d4", lambda t: t["s"].ilike("ab"), [2]),
    ]:
        postgres_session._execute(f"CREATE TABLE {tbl} AS SELECT * FROM pg_ops")
        t = postgres_session.table(tbl)
        t.delete(changed_lookups(t) & cond(t)).execute()
        remaining = [r[0] for r in stored(postgres_session, tbl, "id")]
        assert remaining == [i for i in (1, 2, 3) if i not in expected_deleted], tbl

    # VARCHAR(5) and CHAR(3) destination assignments (fitting & self-assignment) stay allowed;
    # oversize raises StringDataRightTruncation (0 rows changed); explicit CAST(... AS VARCHAR(5)) refused.
    for idx, dtype in enumerate(["VARCHAR(5)", "CHAR(3)"]):
        tbl = f"pg_txt_lim_{idx}"
        postgres_session._execute(
            f"CREATE TABLE {tbl} (id INT, a INT[], j JSONB, s TEXT[], x {dtype}); "
            f"INSERT INTO {tbl} VALUES "
            "(1, ARRAY[30, 10], '[\"one\"]'::JSONB, ARRAY['abc'], NULL), "
            "(2, ARRAY[30, 10], '[\"one\"]'::JSONB, ARRAY['def'], NULL), "
            "(3, ARRAY[7, 10], '[\"two\"]'::JSONB, ARRAY['xyz'], NULL)"
        )
        t = postgres_session.table(tbl)
        t.update({"x": F.lit("new")}, where=changed_lookups(t)).execute()
        assert stored(postgres_session, tbl, "id, x") == [(1, "new"), (2, "new"), (3, None)]
        # Self-assignment and fitting lookup work cleanly
        t.update({"x": t["x"]}, where=changed_lookups(t)).execute()
        t.update({"x": t["s"][0]}, where=changed_lookups(t)).execute()
        assert stored(postgres_session, tbl, "id, x") == [(1, "abc"), (2, "def"), (3, None)]
        # Oversize raises Postgres truncation error (matching Spark INSERT), leaving rows unchanged
        before_lim = stored(postgres_session, tbl, "id, x")
        postgres_session._execute("SAVEPOINT before_over")
        with pytest.raises(psycopg2.errors.StringDataRightTruncation):
            t.update({"x": F.lit("abcdef")}, where=changed_lookups(t)).execute()
        postgres_session._execute("ROLLBACK TO before_over")
        assert stored(postgres_session, tbl, "id, x") == before_lim
        # Explicit CAST(... AS VARCHAR(2)) still silently truncates on Postgres and must be refused
        sent.clear()
        with pytest.raises(ValueError, match="no rows were changed.*cuts off"):
            t.update({"x": t["s"][0].cast("varchar(2)")}, where=changed_lookups(t)).execute()
        assert all(sql.startswith(READS_TYPES) for sql in sent)
        assert stored(postgres_session, tbl, "id, x") == before_lim


@pytest.fixture
def function_table(session):
    session._execute("""
        CREATE TABLE fn_values (
            id INT, x INT, txt TEXT, flag BOOLEAN, v FLOAT8, out_d FLOAT8,
            a INT[], j JSONB, ts TIMESTAMP, tz TIMESTAMPTZ
        );
        INSERT INTO fn_values VALUES
            (1, 0, 'ab', false, 2.7, 0, ARRAY[30], '["one"]', '2024-01-07 10:00:59.9', '2024-01-07 10:00:59.9+00'),
            (2, 0, 'cd', false, -2.7, 0, ARRAY[30], '["one"]', '1969-12-31 23:59:13.7', '1969-12-31 23:59:13.7+00'),
            (9, 0, 'xy', false, 2.7, 0, ARRAY[7], '["two"]', NULL, NULL)
    """)
    return session.table("fn_values")


def test_pg_unverified_stored_values(session, sent, function_table):
    t = function_table
    before = stored(session, "fn_values", "*")
    for name, column, value in [
        ("md5", "txt", F.md5(t.txt)),
        ("sin", "out_d", F.abs(F.sin(t.v))),
        ("exp", "out_d", F.exp(t.v)),
        ("reverse", "txt", F.reverse(t.txt)),
        ("starts_with", "flag", F.startswith(t.txt, F.lit("a"))),
        ("nvl2", "x", F.nvl2(t.v, F.lit(1), F.lit(2))),
        ("same", "x", F.call_function("same", t.id)),
        ("testing", "x", F.call_function("testing", t.id, F.lit(1))),
        ("unknown_fn", "x", F.expr("unknown_fn(id)")),
        ("unix_seconds", "x", F.unix_seconds(t.ts)),
        ("unix_seconds", "x", F.expr("unix_seconds(ts)")),
        ("md5", "txt", F.expr("concat('!', md5(txt))")),
        ("second", "x", F.floor(F.second(t.tz))),
    ]:
        sent.clear()
        with pytest.raises(ValueError, match="no rows were changed") as error:
            t.update(
                {
                    "flag" if column == "x" else "x": F.lit(True if column == "x" else 5),
                    column: value,
                },
                where=changed_lookups(t),
            ).execute()
        message = str(error.value)
        assert name in message and "for affected stored values" in message, message
        assert all(sql.startswith(READS_TYPES) for sql in sent)
        assert stored(session, "fn_values", "*") == before

    # The only corrected lookup is in a later assignment. No preceding value may be written.
    sent.clear()
    with pytest.raises(ValueError, match="no rows were changed.*`sin`.*for affected stored values"):
        t.update(
            {
                "x": F.lit(5),
                "out_d": F.expr("abs(sin(a[0] + length(cast(j[0] as string))))"),
            },
            where=t.id == 1,
        ).execute()
    assert all(sql.startswith(READS_TYPES) for sql in sent)
    assert stored(session, "fn_values", "*") == before


def test_pg_unverified_merge_values(session, sent, function_table):
    target = function_table
    session._execute("CREATE TABLE fn_source AS SELECT * FROM fn_values")
    session._execute("DELETE FROM fn_values WHERE id = 2")
    src = session.table("fn_source")
    before = stored(session, "fn_values", "*")
    projection = src.select(
        "id", "x", F.md5(src.txt).alias("txt"), "flag", "v", "out_d", "a", "j", "ts", "tz"
    )
    first = WhenMatched(target.id == 1).update({"x": F.lit(5)})
    matches = target.id == src.id
    unsafe = lambda: F.sin(src.a[0] + F.length(src.j[0].cast("string")))
    for name, source, on, clauses in [
        (
            "md5",
            src,
            matches & changed_lookups(src),
            [WhenMatched().update({"txt": F.md5(src.txt)})],
        ),
        (
            "md5",
            src,
            matches,
            [first, WhenMatched(changed_lookups(target)).update({"txt": F.md5(src.txt)})],
        ),
        (
            "md5",
            src,
            matches,
            [
                first,
                WhenNotMatched(changed_lookups(src)).insert({"id": src.id, "txt": F.md5(src.txt)}),
            ],
        ),
        ("sin", src, matches, [WhenMatched().update({"x": F.lit(7), "out_d": unsafe()})]),
        ("sin", src, matches, [first, WhenNotMatched().insert({"id": src.id, "out_d": unsafe()})]),
        (
            "same",
            src,
            matches,
            [
                first,
                WhenNotMatchedBySource(changed_lookups(target)).update(
                    {"x": F.call_function("same", target.id)}
                ),
            ],
        ),
        (
            "md5",
            projection,
            target.id == projection.id,
            [WhenMatched(changed_lookups(target)).update_all()],
        ),
        (
            "md5",
            projection,
            target.id == projection.id,
            [WhenNotMatched(changed_lookups(projection)).insert_all()],
        ),
    ]:
        sent.clear()
        with pytest.raises(ValueError, match="no rows were changed") as error:
            target.merge(source, on, clauses).execute()
        assert f"`{name}`" in str(error.value) and "has not verified" in str(error.value)
        assert all(sql.startswith(READS_TYPES) for sql in sent)
        assert stored(session, "fn_values", "*") == before


def test_pg_verified_and_independent_values(session, sent, function_table):
    t = function_table
    sent.clear()
    t.update(
        {"x": F.floor(F.second(t.ts)), "out_d": F.abs(t.v), "txt": F.concat(t.txt, F.lit("!"))},
        where=changed_lookups(t),
    ).execute()
    assert sum(sql.startswith("UPDATE") for sql in sent) == 1
    assert stored(session, "fn_values", "id, x, out_d, txt") == [
        (1, 59, 2.7, "ab!"),
        (2, 13, 2.7, "cd!"),
        (9, 0, 0.0, "xy"),
    ]
    # Only x needs a correction. An unverified sibling stops this whole UPDATE.
    assert len(t.select(F.md5(t.txt)).collect()) == 3
    check_stopped(
        session,
        sent,
        "fn_values",
        lambda: t.update(
            {"x": t.a[0] + F.length(t.j[0].cast("string")), "out_d": F.cos(t.v) + 0},
            where=t.id == 1,
        ),
        "`cos`",
    )
    sent.clear()
    t.update({"out_d": F.cos(t.v) + 0}, where=t.id == 2).execute()
    t.update({"out_d": F.cos(t.v) + 0}, where=F.element_at(t.a, 1) == 7).execute()
    assert sum(sql.startswith("UPDATE") for sql in sent) == 2
    out = pytest.approx(-0.9040721420170612)
    assert stored(session, "fn_values", "id, x, out_d, txt") == [
        (1, 59, 2.7, "ab!"),
        (2, 13, out, "cd!"),
        (9, 0, out, "xy"),
    ]


def test_pg_floor_ceil_extremes_and_bigint_overflow(session, sent):
    check_floor_ceil(session, sent, F, psycopg2.errors.NumericValueOutOfRange)


def test_sibling_functions(session, sent):
    check_sibling_functions(session, sent, F)


def test_unicode_like(session, sent):
    check_unicode_like(session, sent, F)


def _array_json_condition(t):
    return (t.a[0] == 30) & (t.j[0].cast("int") == 1)


def test_char_padding(session, sent):
    session._execute("""
        CREATE TABLE padded(id INT, a INT[], j JSONB, c CHAR(5), u TEXT, x VARCHAR(5));
        INSERT INTO padded VALUES (1,ARRAY[30],'[1]','ab','ab',NULL),(2,ARRAY[30],'[1]','','',NULL),
            (3,ARRAY[7],'[1]','ab','ab',NULL);
        CREATE TABLE copy_pad AS SELECT * FROM padded WHERE id <> 2
    """)
    t, dst = session.table("padded"), session.table("copy_pad")
    for value in (t.c, t.c.cast("string"), F.upper(t.c)):
        check_stopped(
            session,
            sent,
            "padded",
            lambda: t.update({"x": value}, where=_array_json_condition(t)),
            "char",
        )
    for cond in (
        t.c == t.u,
        F.array_contains(F.array(t.c), t.u),
        F.length(t.c) == 5,
        F.length(t.c.cast("string")) == 5,
        F.upper(t.c) == "AB",
    ):
        check_stopped(
            session, sent, "padded", lambda: t.delete(_array_json_condition(t) & cond), "char"
        )
    for clause in (
        WhenMatched(_array_json_condition(t)).update({"x": t.c}),
        WhenNotMatched(_array_json_condition(t)).insert({"id": t.id, "x": t.c}),
    ):
        check_stopped(
            session, sent, "copy_pad", lambda: dst.merge(t, t.id == dst.id, [clause]), "char"
        )
    t.update(
        {"x": t.u, "c": t.c}, where=_array_json_condition(t) & F.array_contains(F.array(t.u), t.u)
    ).execute()
    assert stored(session, "padded", "id,c,x") == [
        (1, "ab   ", "ab"),
        (2, "     ", ""),
        (3, "ab   ", None),
    ]


@pytest.mark.parametrize("fn", [F.floor, F.ceil])
def test_nested_round_nan(session, sent, fn):
    session._execute("""
        CREATE TABLE nested_round(id INT, a INT[], j JSONB, v DOUBLE PRECISION, x DOUBLE PRECISION, n NUMERIC(10,2));
        INSERT INTO nested_round VALUES (1,ARRAY[30],'[1]','NaN',-1,-1),(2,ARRAY[30],'[1]',2.5,-1,-1),
            (3,ARRAY[7],'[1]','NaN',-1,-1),(4,ARRAY[30],'[1]',NULL,-1,-1);
        CREATE TABLE dst_round AS SELECT id,x,n FROM nested_round WHERE id IN (2,3)
    """)
    t, dst = session.table("nested_round"), session.table("dst_round")
    want = 2 if fn is F.floor else 3
    sent.clear()
    t.update(
        {"x": F.round(fn(t.v)) + 0, "n": F.round(t.v) + 0}, where=_array_json_condition(t)
    ).execute()
    assert sum(q.startswith("UPDATE") for q in sent) == 1
    expected = [(1, 0, None), (2, want, 3), (3, -1, -1), (4, None, None)]
    assert stored(session, "nested_round", "id,x,n") == expected
    for preexisting in (1, 2):
        session._execute(
            f"TRUNCATE dst_round; INSERT INTO dst_round VALUES ({preexisting},-1,-1),(3,-1,-1)"
        )

        def values():
            return {"x": F.round(fn(t.v)) + 0, "n": F.round(t.v)}

        sent.clear()
        dst.merge(
            t,
            dst.id == t.id,
            [
                WhenMatched(_array_json_condition(t)).update(values()),
                WhenNotMatched(_array_json_condition(t)).insert({"id": t.id, **values()}),
            ],
        ).execute()
        assert sum(q.startswith("MERGE") for q in sent) == 1
        assert stored(session, "dst_round", "id,x,n") == expected
    t.update({"x": fn(F.round(t.v))}, where=_array_json_condition(t)).execute()
    assert stored(session, "nested_round") == [(1, 0), (2, 3), (3, -1), (4, None)]
    t.delete(_array_json_condition(t) & (F.round(fn(t.v)) > 0)).execute()
    assert stored(session, "nested_round", "id") == [(1,), (3,), (4,)]


def test_array_origins_in_expressions(session, sent):
    session._execute("""
        CREATE TABLE origins(id INT, a INT[], j JSONB, lb INT[], v INT[], x BOOLEAN);
        INSERT INTO origins VALUES (1,ARRAY[30],'[1]','[0:1]={30,10}',ARRAY[30,10],NULL),
            (2,ARRAY[30],'[1]','{30,10}',ARRAY[30,10],NULL),
            (3,ARRAY[30],'[1]','[5:6]={30,10}',ARRAY[30,10],NULL),
            (4,ARRAY[7],'[1]','{7,10}',ARRAY[30,10],NULL);
        CREATE TABLE selected_arrays AS SELECT * FROM origins WHERE id<4;
        CREATE TABLE first_array AS SELECT lb FROM origins WHERE id=1;
        CREATE TABLE outputs AS SELECT id,x FROM origins
    """)
    t, out = session.table("origins"), session.table("outputs")

    def position():
        return F.array_position(F.array_append(t.lb, 77), 77) == 3

    def equal():
        return F.array_remove(t.lb, 99) == t.v

    expected = [(1, True), (2, True), (3, True), (4, None)]
    for cond in [
        position(),
        equal(),
        F.expr("case lb when v then true else false end"),
        ~F.expr("v not in (select lb from first_array)"),
        F.expr("(select count(*) from (select lb from selected_arrays group by 1) r) = 1"),
        F.expr(
            "(select count(*) from (select distinct array_append(lb,77) from selected_arrays) r) = 1"
        ),
        F.expr(
            "(select count(*) from (select array_append(lb,77) from selected_arrays group by array_append(lb,77)) r) = 1"
        ),
    ]:
        session._execute("UPDATE origins SET x=NULL")
        sent.clear()
        t.update({"x": F.lit(True)}, where=_array_json_condition(t) & cond).execute()
        assert sum(q.startswith("UPDATE") for q in sent) == 1
        assert stored(session, "origins") == expected, sent
    for source, on, clause in [
        (
            t.where(_array_json_condition(t) & position()).select("id"),
            None,
            WhenMatched().update({"x": F.lit(True)}),
        ),
        (t, _array_json_condition(t) & position(), WhenMatched().update({"x": F.lit(True)})),
        (t, None, WhenMatched(_array_json_condition(t) & position()).update({"x": F.lit(True)})),
        (t, None, WhenMatched(_array_json_condition(t)).update({"x": equal()})),
    ]:
        session._execute("UPDATE outputs SET x=NULL")
        match = out.id == source.id
        sent.clear()
        out.merge(source, match if on is None else match & on, [clause]).execute()
        assert sum(q.startswith("MERGE") for q in sent) == 1
        assert stored(session, "outputs") == expected, sent


@pytest.mark.parametrize("fn", [F.floor, F.ceil, F.round])
def test_rounding_precision(session, sent, fn):
    check_rounding_precision(session, sent, F, fn)


def test_integer_intermediates(session, sent):
    check_integer_intermediates(session, sent, F)


def test_mixed_rounding(session, sent):
    check_mixed_rounding(session, F)


def test_try_cast_integer_precision(session, sent):
    session._execute("""
        CREATE TABLE whole(id INT,a INT[],j JSONB,b BIGINT,n NUMERIC(24,0));
        INSERT INTO whole VALUES (1,ARRAY[30],'[1]',9007199254740993,NULL),
            (2,ARRAY[30],'[1]',4,NULL),(3,ARRAY[7],'[1]',1,NULL)
    """)
    t = session.table("whole")
    for expr in ("b", "floor(b)", "round(b)"):
        sent.clear()
        t.update(
            {"n": F.expr(f"try_cast({expr} as decimal(3,1))")}, where=_array_json_condition(t)
        ).execute()
        assert sum(q.startswith("UPDATE") for q in sent) == 1
        assert stored(session, "whole", "id,n") == [(1, None), (2, 4), (3, None)]


def test_round_in_case_condition(session, sent):
    session._execute("""
        CREATE TABLE case_values(id INT, a INT[], j JSONB, b BIGINT, v DOUBLE PRECISION, n NUMERIC(22,0));
        INSERT INTO case_values VALUES
            (1,ARRAY[30],'[1]',9007199254740993,2.5,NULL),
            (2,ARRAY[30],'[1]',9007199254740991,'NaN',NULL),
            (3,ARRAY[30],'[1]',-9007199254740993,1.5,NULL),
            (4,ARRAY[7],'[1]',9007199254740993,2.5,NULL);
        CREATE TABLE case_dst AS SELECT id,n FROM case_values WHERE id IN (1,4)
    """)
    t, dst = session.table("case_values"), session.table("case_dst")

    def value():
        return F.when(F.round(t.v) == 3, t.b).otherwise(t.b - 1)

    expected = [(1, 2**53 + 1), (2, 2**53 - 2), (3, -(2**53 + 2)), (4, None)]
    for v in (value(), value() + 0, value().alias("amount")):
        t.update({"n": v}, where=_array_json_condition(t)).execute()
        assert stored(session, "case_values", "id,n") == expected
    t.update({"n": F.when(F.round(t.v).isNotNull(), t.b)}, where=_array_json_condition(t)).execute()
    assert stored(session, "case_values", "id,n") == [
        (1, 2**53 + 1),
        (2, 2**53 - 1),
        (3, -(2**53 + 1)),
        (4, None),
    ]
    t.update({"n": F.round(t.v)}, where=_array_json_condition(t)).execute()
    assert stored(session, "case_values", "id,n") == [(1, 3), (2, None), (3, 2), (4, None)]
    dst.merge(
        t,
        dst.id == t.id,
        [
            WhenMatched(_array_json_condition(t)).update({"n": value()}),
            WhenNotMatched(_array_json_condition(t)).insert({"id": t.id, "n": value()}),
        ],
    ).execute()
    assert stored(session, "case_dst", "id,n") == expected
    session._execute("DELETE FROM case_dst WHERE id IN (2,3); UPDATE case_dst SET n=NULL")
    source = t.where(_array_json_condition(t)).select(t.id, value().alias("amount"))
    dst.merge(
        source,
        dst.id == source.id,
        [
            WhenMatched().update({"n": source.amount}),
            WhenNotMatched().insert({"id": source.id, "n": source.amount}),
        ],
    ).execute()
    assert stored(session, "case_dst", "id,n") == expected


def test_subquery_array_origins(session, sent):
    session._execute("""
        CREATE TABLE array_keys(id INT, a INT[], j JSONB, lb INT[], x BOOLEAN);
        INSERT INTO array_keys VALUES
            (1,ARRAY[30,10],'[1]','[0:1]={30,10}',NULL),
            (2,ARRAY[30,10],'[1]','{30,10}',NULL),
            (3,ARRAY[30,10],'[1]','[5:6]={30,10}',NULL),
            (4,ARRAY[7,10],'[1]',NULL,NULL);
        CREATE TABLE one_key AS SELECT lb FROM array_keys WHERE id=1;
        CREATE TABLE keys_rhs AS SELECT lb FROM array_keys WHERE id<4;
        CREATE TABLE nullable_keys AS SELECT lb FROM array_keys WHERE id=4;
        CREATE TABLE key_dst AS SELECT id,x FROM array_keys
    """)
    t, dst = session.table("array_keys"), session.table("key_dst")
    unchanged = [(1, None), (2, None), (3, None), (4, None)]
    for sql in [
        "(SELECT COUNT(DISTINCT lb) FROM keys_rhs)>1",
        "(SELECT COUNT(DISTINCT k.lb) FROM keys_rhs k)>1",
        "(SELECT COUNT(DISTINCT v) FROM (SELECT lb AS v FROM keys_rhs) k)>1",
        "a NOT IN (SELECT lb FROM nullable_keys)",
        "a IN (SELECT lb FROM nullable_keys)",
        "(a NOT IN (SELECT lb FROM nullable_keys)) IS NULL",
        "a NOT IN (SELECT lb FROM one_key UNION ALL SELECT lb FROM nullable_keys)",
        "(a NOT IN (SELECT lb FROM nullable_keys)) = false",
        "a NOT IN (SELECT * FROM one_key)",
        "lb NOT IN (SELECT k.* FROM one_key k)",
        "a NOT IN (SELECT lb FROM one_key UNION ALL SELECT lb FROM one_key)",
        "(SELECT count(*) FROM (SELECT lb AS key FROM keys_rhs GROUP BY key) r)>1",
        "(SELECT count(*) FROM (SELECT lb FROM keys_rhs UNION SELECT lb FROM keys_rhs) r)>1",
        "a NOT IN (SELECT lb FROM one_key)",
        "(SELECT count(*) FROM (SELECT lb FROM keys_rhs GROUP BY 1) r)>1",
        "(SELECT count(*) FROM (SELECT DISTINCT lb FROM keys_rhs) r)>1",
    ]:
        session._execute("UPDATE array_keys SET x=NULL")

        def condition():
            return _array_json_condition(t) & F.expr(sql)

        sent.clear()
        t.delete(condition()).execute()
        assert sum(q.startswith("DELETE") for q in sent) == 1
        assert stored(session, "array_keys") == unchanged, sql
        dst.merge(
            t, dst.id == t.id, [WhenMatched(condition()).update({"x": F.lit(True)})]
        ).execute()
        assert stored(session, "key_dst") == unchanged, sql
        source = t.where(condition()).select("id")
        dst.merge(source, dst.id == source.id, [WhenMatched().update({"x": F.lit(True)})]).execute()
        assert stored(session, "key_dst") == unchanged, sql
        t.update({"x": F.expr(sql)}, where=_array_json_condition(t)).execute()
        assert stored(session, "array_keys") == [(1, False), (2, False), (3, False), (4, None)], sql
        session._execute("DELETE FROM key_dst WHERE id=2")
        dst.merge(
            t,
            dst.id == t.id,
            [
                WhenMatched(_array_json_condition(t)).update({"x": F.expr(sql)}),
                WhenNotMatched(_array_json_condition(t)).insert({"id": t.id, "x": F.expr(sql)}),
            ],
        ).execute()
        assert stored(session, "key_dst") == [(1, False), (2, False), (3, False), (4, None)], sql
        session._execute("UPDATE key_dst SET x=NULL")
    t.update(
        {"x": F.expr("a NOT IN (SELECT lb FROM nullable_keys WHERE false)")},
        where=_array_json_condition(t),
    ).execute()
    assert stored(session, "array_keys") == [(1, True), (2, True), (3, True), (4, None)]
    # Spark projects false for a NULL left operand and a nonempty subquery.
    t.update(
        {"x": F.expr("lb IN (SELECT * FROM one_key)")}, where=_array_json_condition(t) | (t.id == 4)
    ).execute()
    assert stored(session, "array_keys") == [(1, True), (2, True), (3, True), (4, False)]
    # The API rejected named inner columns when it couldn't bind them to the
    # target. A lookup that requires no correction must not enable a new write.
    unchanged_lookup = t.j[0].cast("int") == 1 if UNKNOWN_IS_JSON else t.a[0] == 30
    sent.clear()
    with pytest.raises(ValueError, match="Column .*lb.* does not exist"):
        t.update({"x": F.expr("a IN (SELECT lb FROM one_key)")}, where=unchanged_lookup).execute()
    assert all(q.startswith(READS_TYPES) for q in sent)
    assert stored(session, "array_keys") == [(1, True), (2, True), (3, True), (4, False)]
    check_stopped(
        session,
        sent,
        "array_keys",
        lambda: t.delete(
            _array_json_condition(t)
            & F.expr(
                "(SELECT count(*) FROM (SELECT * FROM array_keys UNION SELECT * FROM array_keys) r)>1"
            )
        ),
        "array lower bounds",
    )


def test_indexed_long(session, sent):
    check_indexed_long(session, sent, F)


def test_wide_double(session, sent):
    check_wide_double(session, sent, F)


def test_wide_double_reduced_display_precision(session, sent):
    session._cur.execute("SHOW extra_float_digits")
    original = int(session._cur.fetchone()[0])
    try:
        session._execute("SET extra_float_digits=0")
        check_wide_double(session, sent, F)
        session._cur.execute("SHOW extra_float_digits")
        assert int(session._cur.fetchone()[0]) == 0
    finally:
        session._execute(f"SET extra_float_digits={original}")


def test_compound_subquery(session, sent):
    session._execute("""
        CREATE TABLE members(id INT, a INT[], j JSONB, x BOOLEAN);
        INSERT INTO members VALUES
            (1,ARRAY[30],'[1]',NULL), (2,ARRAY[30],'[1]',NULL),
            (3,ARRAY[30],'[1]',NULL), (4,ARRAY[7],'[1]',NULL);
        CREATE TABLE possible(lb INT[]);
        INSERT INTO possible VALUES ('[0:0]={30}'), (NULL);
        CREATE TABLE member_dst AS SELECT id AS k,x FROM members WHERE id IN (1,4)
    """)
    t, dst = session.table("members"), session.table("member_dst")
    p = "(a IN (SELECT lb FROM possible WHERE lb IS NULL))"
    expected = [(1, False), (2, False), (3, False), (4, None)]
    for sql in (
        f"NOT (id=0 OR {p})",
        f"NOT (id>0 AND {p})",
        f"NOT (id=0 OR NOT {p})",
        f"NOT ({p}=TRUE)",
        f"CAST({p} AS BOOLEAN)=FALSE",
        "a NOT IN (SELECT x FROM (SELECT NULL AS x) k)",
        "a NOT IN (SELECT NULL UNION ALL SELECT NULL)",
    ):
        sent.clear()
        t.delete(_array_json_condition(t) & F.expr(sql)).execute()
        assert sum(q.startswith("DELETE") for q in sent) == 1
        assert stored(session, "members", "id") == [(1,), (2,), (3,), (4,)]
        t.update({"x": F.expr(sql)}, where=_array_json_condition(t)).execute()
        assert stored(session, "members") == expected, sql
        session._execute("UPDATE members SET x=NULL")
    value = f"NOT (id=0 OR {p})"
    dst.merge(
        t,
        dst.k == t.id,
        [
            WhenMatched(_array_json_condition(t)).update({"x": F.expr(value)}),
            WhenNotMatched(_array_json_condition(t)).insert({"k": t.id, "x": F.expr(value)}),
        ],
    ).execute()
    assert stored(session, "member_dst", "k AS id,x") == expected
    t.update({"x": F.expr(f"{p} IS FALSE")}, where=_array_json_condition(t)).execute()
    assert stored(session, "members") == [(1, True), (2, True), (3, True), (4, None)]


def test_array_branches(session, sent):
    check_array_branches(session, sent, F)


def test_complementary_membership(session, sent):
    session._execute("""
        CREATE TABLE candidates(id INT, a INT[], j JSONB, x BOOLEAN);
        INSERT INTO candidates VALUES
            (1,ARRAY[30],'[1]',NULL),(2,ARRAY[30],'[1]',NULL),(3,ARRAY[7],'[1]',NULL);
        CREATE TABLE lookup_keys(lb INT[]);
        INSERT INTO lookup_keys VALUES (NULL);
        CREATE TABLE selected_keys AS SELECT id AS k,x FROM candidates WHERE id<>2
    """)
    t, dst = session.table("candidates"), session.table("selected_keys")
    p = "(a IN (SELECT lb FROM lookup_keys))"
    either = f"({p} OR NOT CAST({p} AS BOOLEAN))"
    expr = f"NOT COALESCE({either}, FALSE)"
    expected = [(1, False), (2, False), (3, None)]
    sent.clear()
    for sql in (
        expr,
        f"({either}) IS FALSE",
        f"NOT (NOT {p} OR CAST({p} AS BOOLEAN))",
        f"NOT (CASE WHEN 1=1 THEN {p} ELSE FALSE END)",
        f"NOT (CASE WHEN 4 > 3 THEN {p} ELSE TRUE END)",
        f"NOT (CASE TRUE WHEN TRUE THEN {p} ELSE FALSE END)",
        f"NOT (id = 0 OR {p} = (1 + 1 = 2))",
        f"NOT ({p} OR NOT (CAST({p} AS BOOLEAN) AND TRUE))",
        f"NOT ({p} OR NOT (CAST({p} AS BOOLEAN) OR FALSE))",
        f"NOT ({p} OR CAST({p} AS BOOLEAN) = FALSE)",
        f"NOT (CASE WHEN id > 0 THEN {p} ELSE {p} END)",
        f"NOT COALESCE(NULL, {p})",
        f"NOT ({p} OR NOT CAST((a IN (SELECT k.lb FROM lookup_keys k)) AS BOOLEAN))",
    ):
        t.delete(_array_json_condition(t) & F.expr(sql)).execute()
        assert stored(session, "candidates", "id") == [(1,), (2,), (3,)]
        t.update({"x": F.expr(sql)}, where=_array_json_condition(t)).execute()
        assert stored(session, "candidates") == expected
        session._execute("UPDATE candidates SET x=NULL")
    # Here COALESCE observes the value, so its fallback changes the result.
    t.update({"x": F.expr(f"NOT COALESCE({p}, FALSE)")}, where=_array_json_condition(t)).execute()
    assert stored(session, "candidates") == [(1, True), (2, True), (3, None)]
    t.update({"x": F.expr(f"NOT (id<>2 AND {p}=(1=1))")}, where=_array_json_condition(t)).execute()
    assert stored(session, "candidates") == [(1, False), (2, True), (3, None)]
    # Spark factors the common id test before simplifying the two complements.
    mixed = f"NOT (({p} OR id = 1) AND (id = 1 OR NOT CAST({p} AS BOOLEAN)))"
    session._execute("UPDATE candidates SET x=NULL")
    t.update({"x": F.expr(mixed)}, where=_array_json_condition(t)).execute()
    assert stored(session, "candidates") == [(1, False), (2, True), (3, None)]
    dst.merge(
        t,
        dst.k == t.id,
        [
            WhenMatched(_array_json_condition(t)).update({"x": F.expr(expr)}),
            WhenNotMatched(_array_json_condition(t)).insert({"k": t.id, "x": F.expr(expr)}),
        ],
    ).execute()
    assert sum(s.startswith("MERGE") for s in sent) == 1
    assert stored(session, "selected_keys", "k AS id,x") == expected


def test_mixed_array_branches(session, sent):
    session._execute("""
        CREATE TABLE mixed_readings(id INT, a INT[], j JSONB, v DOUBLE PRECISION, ba BIGINT[],
            va DOUBLE PRECISION[], x BOOLEAN);
        INSERT INTO mixed_readings VALUES
            (1,ARRAY[30],'[1]',9007199254740992,'[0:0]={9007199254740993}', ARRAY[2.5], NULL),
            (2,ARRAY[30],'[1]',2.5,ARRAY[3],ARRAY[2.5],NULL),
            (3,ARRAY[7],'[1]',1,ARRAY[1],ARRAY[1.0],NULL)
    """)
    t = session.table("mixed_readings")
    array = F.when(t.id == 1, F.array(F.ceil(t.v))).otherwise(t.va)
    sent.clear()
    # With a DOUBLE array in a result arm, Spark widens both operands.
    t.update({"x": array.copy() == t.ba}, where=_array_json_condition(t)).execute()
    assert stored(session, "mixed_readings") == [(1, True), (2, False), (3, None)]
    t.delete(_array_json_condition(t) & (t.ba == array)).execute()
    assert stored(session, "mixed_readings", "id") == [(2,), (3,)]
    assert sum(s.startswith("DELETE") for s in sent) == 1


def test_repeated_assignment(session, sent):
    check_repeated_assignment(session, sent, F)


@pytest.mark.parametrize("operation", ["array_min", "array_max"])
def test_rounded_array_consumer(session, sent, operation):
    check_rounded_array_consumer(session, sent, F, operation)


@pytest.mark.parametrize(
    "predicate,first",
    [
        ("NOT ({p} = (CAST(1 AS INT) = 1))", False),
        ("NOT ({p} = (1 + CAST(0 AS INT) = 1))", False),
        ("NOT CASE WHEN CAST(1 AS INT) = 1 THEN {p} ELSE TRUE END", False),
        ("NOT ({p} = (4 / 2 = 2))", False),
        ("NOT ({p} = (1.5 = 1.5))", False),
        ("NOT ({p} = ('x' = 'x'))", False),
        ("NOT ({p} = CAST(1 AS BOOLEAN))", False),
        ("NOT ({p} <> CAST('false' AS BOOLEAN))", False),
        ("NOT ({p} = (NULL IS NULL))", False),
        ("NOT ({p} = COALESCE(NULL, TRUE))", False),
        ("NOT ({p} = COALESCE(TRUE, id > 0))", False),
        ("NOT ({p} = CASE WHEN id > 0 THEN TRUE ELSE TRUE END)", False),
        ("NOT (CASE WHEN id > 0 THEN TRUE ELSE TRUE END = {p})", False),
        ("NOT CASE WHEN COALESCE(TRUE, id > 0) THEN {p} ELSE TRUE END", False),
        ("NOT CASE WHEN CAST(1 AS SMALLINT) = 1 THEN {p} ELSE TRUE END", False),
        ("NOT ({p} = (4 / 3 > 1))", False),
        ("NOT ({p} = (ABS(-1) = 1))", False),
        ("NOT ({p} = COALESCE(CAST(NULL AS BOOLEAN), TRUE))", False),
        ("NOT ((id <> 1) OR {p} = (ABS(id) = 1))", True),
        ("NOT ((id + 0 <> 1) OR {p} = (id > 0))", True),
        ("NOT ((id * 1 <> 1) OR {p} = (id > 0))", True),
        ("NOT ((CAST(id AS BIGINT) <> 1) OR {p} = (id > 0))", True),
        ("NOT ((id NOT IN (1)) OR {p} = (id > 0))", True),
        ("NOT ((id <> CAST(1 AS INT)) OR {p} = (id > 0))", True),
        ("NOT COALESCE(CAST(NULL AS BOOLEAN), {p})", False),
        ("NOT IF(ABS(-1) = 1, {p}, FALSE)", False),
        ("NOT IF(CAST(NULL AS BOOLEAN), FALSE, {p})", False),
        ("NOT CASE WHEN ABS(-1) = 1 THEN {p} WHEN id = 2 THEN TRUE ELSE FALSE END", False),
        ("NOT ((id NOT IN (1, 1)) OR {p} = (id > 0))", True),
        ("NOT ((id <> 1) OR IF(id = 1, {p}, FALSE))", True),
        ("NOT ((id <> 1) OR {p} = (id > 0))", True),
        ("NOT ((id <> 1) OR (id > 0) = {p})", True),
    ],
)
def test_membership_filter_and_value(session, sent, predicate, first):
    session._execute("""
        CREATE TABLE candidates(id INT, a INT[], j JSONB, x BOOLEAN);
        INSERT INTO candidates VALUES
            (1,ARRAY[30],'[1]',NULL),(2,ARRAY[30],'[1]',NULL),(3,ARRAY[7],'[1]',NULL);
        CREATE TABLE possible(lb INT[]);
        INSERT INTO possible VALUES (NULL);
        CREATE TABLE selected_keys AS SELECT id AS k,x FROM candidates WHERE id<>2
    """)
    t, dst = session.table("candidates"), session.table("selected_keys")
    p = "(a IN (SELECT lb FROM possible))"
    sql = predicate.format(p=p)
    # Spark WHERE selects neither eligible row, even when the same expression
    # in the projection stores TRUE in the first row.
    sent.clear()
    t.delete(_array_json_condition(t) & F.expr(sql)).execute()
    assert stored(session, "candidates", "id") == [(1,), (2,), (3,)]
    t.update({"x": F.expr(sql)}, where=_array_json_condition(t)).execute()
    assert stored(session, "candidates") == [(1, first), (2, False), (3, None)]
    dst.merge(
        t,
        dst.k == t.id,
        [
            WhenMatched(_array_json_condition(t) & F.expr(sql)).update({"x": F.lit(True)}),
            WhenNotMatched(_array_json_condition(t) & F.expr(sql)).insert(
                {"k": t.id, "x": F.lit(True)}
            ),
        ],
    ).execute()
    assert stored(session, "selected_keys", "k AS id,x") == [(1, None), (3, None)]
    assert sum(s.startswith(("DELETE", "UPDATE", "MERGE")) for s in sent) == 3
    if first:
        # Without the required equality on id, the comparison stays row-dependent.
        t.delete(_array_json_condition(t) & F.expr(f"NOT ({p} = (id > 0))")).execute()
        assert stored(session, "candidates", "id") == [(3,)]


def test_rounded_array_consumer_untranslated_sql(session, sent):
    session._execute("""
        CREATE TABLE measures(id INT, a INT[], j JSONB, v DOUBLE PRECISION, n DECIMAL(24,2));
        INSERT INTO measures VALUES (1,ARRAY[30],'[1]',1.5,NULL),(2,ARRAY[7],'[1]',1.5,NULL)
    """)
    t = session.table("measures")
    for function in ("array_min", "array_max"):
        check_stopped(
            session,
            sent,
            "measures",
            lambda: t.update(
                {"n": F.expr(f"round({function}(array(floor(v))) * 1)")},
                where=_array_json_condition(t),
            ),
            function,
        )


def test_membership_scope(session, sent):
    session._execute("""
        CREATE TABLE candidates(id INT, a INT[], j JSONB, x BOOLEAN);
        INSERT INTO candidates VALUES
            (1,ARRAY[30],'[1]',NULL),(2,ARRAY[30],'[1]',NULL),(3,ARRAY[7],'[1]',NULL);
        CREATE TABLE possible(lb INT[]);
        INSERT INTO possible VALUES (NULL);
        CREATE TABLE selected_keys(id INT, k INT, x BOOLEAN);
        INSERT INTO selected_keys VALUES (10,1,NULL),(20,2,NULL)
    """)
    t, dst = session.table("candidates"), session.table("selected_keys")
    p = "(a IN (SELECT lb FROM possible))"
    sql = f"NOT (candidates.id <> 1 OR {p} = (id > 0))"
    sent.clear()
    t.delete(_array_json_condition(t) & F.expr(sql)).execute()
    assert stored(session, "candidates", "id") == [(1,), (2,), (3,)]
    assert sum(s.startswith("DELETE") for s in sent) == 1
    # An explicit name in a parsed predicate must be visible in the MERGE.
    check_stopped(
        session,
        sent,
        "selected_keys",
        lambda: dst.merge(
            t,
            dst.k == t.id,
            [
                WhenMatched(_array_json_condition(t) & F.expr(sql)).update({"x": F.lit(True)}),
            ],
        ),
        "binding",
    )
    assert stored(session, "candidates", "id") == [(1,), (2,), (3,)]


@pytest.mark.parametrize(
    "operation", ["positive", "negative", "minimum", "cast", "sql_floor", "sql_ceil"]
)
def test_rounded_arithmetic(session, sent, operation):
    check_rounded_arithmetic(session, sent, F, operation)


@pytest.mark.parametrize(
    "expression",
    [
        "array_compact(array(1, cast(null as int)))",
        "array_distinct(array(1, 1))",
        "sort_array(array(1))",
        "map_keys(map(1,1))",
        "array_union(array(1), array(1))",
    ],
)
def test_untranslated_array_assignment(session, sent, expression):
    session._execute("""
        CREATE TABLE choices(id INT, a INT[], j JSONB, ba BIGINT[]);
        INSERT INTO choices VALUES (1,ARRAY[30],'[1]',NULL),(2,ARRAY[7],'[1]',NULL)
    """)
    t = session.table("choices")
    check_stopped(
        session,
        sent,
        "choices",
        lambda: t.update(
            {"a": F.array(F.lit(2)), "ba": F.expr(expression)},
            where=_array_json_condition(t),
        ),
        "for affected stored values",
    )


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


@pytest.mark.parametrize(
    "item",
    [
        lambda t, a: F.array_remove(a, 0)[0],
        lambda t, a: F.expr("array_remove(array(floor(v)),0)[0]"),
    ],
    ids=["api", "sql"],
)
def test_removed_array_element(session, sent, item):
    check_rounded_array_consumer(session, sent, F, item)


@pytest.mark.parametrize(
    "predicate, matches, values",
    [
        ("(id = 1 AND NOT ({p} = (id > 0))) OR id = 2", [2], [True, True]),
        ("id = 2 OR (NOT ({p} = (id > 0)) AND 1 = id)", [2], [True, True]),
        ("NOT ({p} = (id >= id))", [], [True, True]),
        ("NOT ({p} = (id <= id))", [], [True, True]),
        ("NOT ({p} = (NOT (id < id)))", [], [True, True]),
        ("id = 1 OR NOT ({p} = (id > 0))", [1, 2], [True, True]),
        ("NOT ({p} = COALESCE(TRUE, id > 0))", [], [False, False]),
        ("NOT CASE WHEN COALESCE(TRUE, id > 0) THEN {p} ELSE TRUE END", [], [False, False]),
        ("NOT (CASE WHEN id > 0 THEN TRUE ELSE TRUE END = {p})", [], [False, False]),
        ("NOT ({p} = COALESCE(id > 0, TRUE))", [1, 2], [True, True]),
        ("NOT ({p} = CASE WHEN id > 0 THEN TRUE ELSE 1 = 1 END)", [], [False, False]),
        ("NOT ({p} = IF(id > 0, TRUE, NOT FALSE))", [], [False, False]),
        (
            "NOT ({p} = CASE WHEN CAST(NULL AS BOOLEAN) THEN id = 0 ELSE TRUE END)",
            [],
            [False, False],
        ),
        ("NOT ({p} = COALESCE(id > 0 OR TRUE, id > 0))", [], [False, False]),
        ("NOT (COALESCE(id > 0 OR TRUE, FALSE) = {p})", [], [False, False]),
        ("NOT ({p} <> COALESCE(FALSE AND id > 0, id > 0))", [], [False, False]),
        (
            "NOT ({p} = CASE WHEN id > 0 THEN 4 = 4 ELSE COALESCE(CAST(NULL AS BOOLEAN), TRUE) END)",
            [],
            [False, False],
        ),
        (
            "NOT ({p} = COALESCE(CASE WHEN id > 0 THEN CAST(NULL AS BOOLEAN) ELSE CAST(NULL AS BOOLEAN) END, TRUE))",
            [],
            [False, False],
        ),
        ("((id = 1 OR id = 1) AND NOT ({p} = (id > 0))) OR id = 2", [2], [True, True]),
        (
            "((id = 1 AND a[0] = 30) OR (1 = id AND id <> 4)) AND NOT ({p} = (id > 0))",
            [],
            [True, False],
        ),
        ("(id = 1 OR id = 1 + 0) AND NOT ({p} = (id > 0))", [], [True, False]),
        ("NOT (id <> 1 AND id <> 1) AND NOT ({p} = (id > 0))", [], [True, False]),
        ("(id = 1 OR id = 2) AND NOT ({p} = (id > 0))", [1, 2], [True, True]),
        (
            "(id = 1 AND NOT ({p} = (id > 0))) OR (id > 1 AND NOT ({p} = (id > 0)))",
            [2],
            [True, True],
        ),
        ("NOT ({p} = (CAST(id AS INT) >= id))", [], [True, True]),
        ("NOT ({p} = (id + 0 >= id))", [], [True, True]),
        ("NOT ({p} = (1 * id >= id))", [], [True, True]),
        ("NOT ({p} = ((id >= id) AND TRUE))", [], [True, True]),
        ("NOT ({p} = COALESCE(id >= id, FALSE))", ([1, 2], []), [True, True]),
        ("NOT ({p} = CASE WHEN id >= id THEN TRUE ELSE FALSE END)", ([1, 2], []), [True, True]),
        ("NOT ({p} = (CAST(id AS BIGINT) >= id))", [1, 2], [True, True]),
        ("NOT ({p} = (id + 0L >= id))", [1, 2], [True, True]),
        ("NOT ({p} = (id - 0 >= id))", [1, 2], [True, True]),
        ("NOT ({p} = (id + 1 >= id + 1))", [1, 2], [True, True]),
        ("NOT ({p} = (CASE WHEN id > 0 THEN TRUE ELSE 'a' = 'a' END))", [], [False, False]),
        ("NOT ({p} = (CASE WHEN id > 0 THEN TRUE ELSE 1.0 = 1.0 END))", [], [False, False]),
        (
            "NOT ({p} = (CASE WHEN id > 0 THEN TRUE ELSE CAST('true' AS BOOLEAN) END))",
            [],
            [False, False],
        ),
        (
            "NOT ({p} = (CASE WHEN id > 0 THEN TRUE WHEN FALSE THEN FALSE ELSE TRUE END))",
            [],
            [False, False],
        ),
        (
            "NOT ({p} = (CASE WHEN id > 0 THEN TRUE WHEN TRUE THEN TRUE ELSE FALSE END))",
            [1, 2],
            [True, True],
        ),
        ("NOT ({p} = (COALESCE(CAST('true' AS BOOLEAN), id > 0)))", [], [False, False]),
        ("NOT ({p} = (COALESCE(NULLIF(TRUE, FALSE), id > 0)))", [], [False, False]),
        ("NOT ({p} = (COALESCE(NULLIF(TRUE, TRUE), id > 0)))", [1, 2], [True, True]),
        ("((id = 1 OR FALSE) AND NOT ({p} = (id > 0))) OR id = 2", [2], [True, True]),
        ("((id = 1 OR NULL) AND NOT ({p} = (id > 0))) OR id = 2", [2], [True, True]),
        ("NOT ({p} = (id + CAST(0 AS INT) >= id))", [], [True, True]),
        ("NOT ({p} = (IF(id > 0, id, id) >= id))", [], [True, True]),
        ("id < 4 AND NOT ({p} = (id BETWEEN id AND id))", [], [True, True]),
        ("NOT ({p} = (id BETWEEN id AND id))", ([1, 2], []), [True, True]),
        ("NOT ({p} = (id <=> id))", [], [False, False]),
        ("NOT ({p} = (CAST(id AS BIGINT) >= CAST(id AS BIGINT)))", [1, 2], [True, True]),
        ("NOT ({p} = COALESCE(n >= n, TRUE))", [1, 2], [True, True]),
        ("NOT ({p} = (n BETWEEN n AND n))", [1], [True, None]),
        ("NOT ({p} = (n <=> n))", [], [False, False]),
        ("n IS NOT NULL AND NOT ({p} = (n BETWEEN n AND n))", [], [True, False]),
        ("((id = 1 OR 2 < 1) AND NOT ({p} = (id > 0))) OR id = 2", [2], [True, True]),
        ("NOT ({p} = (id + CAST(0 AS BIGINT) >= id))", [1, 2], [True, True]),
        ("NOT ({p} = (id + (1 - 1) >= id))", [], [True, True]),
        ("NOT ({p} = (CASE WHEN id > 0 THEN TRUE ELSE ABS(-1) = 1 END))", [], [False, False]),
        ("((id = 1 OR TRIM(' b ') = 'a') AND NOT ({p} = (id > 0))) OR id = 2", [2], [True, True]),
        (
            "((id = 1 OR TRIM(' a ') = 'a') AND NOT ({p} = (id > 0))) OR id = 2",
            [1, 2],
            [True, True],
        ),
        ("((id = 1 OR 2 BETWEEN 0 AND 1) AND NOT ({p} = (id > 0))) OR id = 2", [2], [True, True]),
        (
            "NOT ({p} = CASE WHEN id > 2 THEN TRUE WHEN ROUND(1.2) = 1 THEN TRUE ELSE TRUE END)",
            [1, 2],
            [True, True],
        ),
        (
            "NOT ({p} = CASE WHEN id > 2 THEN TRUE WHEN TRIM(' b ') = 'a' THEN TRUE ELSE TRUE END)",
            [],
            [False, False],
        ),
        ("NOT ({p} = CASE WHEN id > 1 THEN TRUE ELSE 2 BETWEEN 0 AND 3 END)", [], [False, False]),
        (
            "NOT ({p} = CASE WHEN id > 1 THEN TRUE ELSE SUBSTRING('abc', 1, 1) = 'a' END)",
            [],
            [False, False],
        ),
        ("NOT ({p} = CASE WHEN id > 1 THEN TRUE ELSE TRIM(' a ') = 'a' END)", [], [False, False]),
        (
            "NOT ({p} = CASE WHEN id > 1 THEN TRUE ELSE CAST(1 AS DECIMAL(6, 3)) = 1 END)",
            [],
            [False, False],
        ),
        ("NOT ({p} = CASE WHEN id > 1 THEN TRUE ELSE ROUND(1.2) = 1 END)", [], [False, False]),
        ("NOT ({p} = CASE WHEN id > 1 THEN TRUE ELSE TRIM(' b ') = 'a' END)", [2], [False, True]),
        ("CAST(CAST(n AS DECIMAL(10,2)) AS BOOLEAN)", [1], [True, None]),
        ("CAST(CAST(id - 1 AS DECIMAL(10,2)) AS BOOLEAN)", [2], [False, True]),
        ("NOT ({p} = (CASE WHEN id > 0 THEN TRUE ELSE LOWER('A') = 'a' END))", [], [False, False]),
        ("NOT ({p} = (CASE WHEN id > 0 THEN TRUE ELSE 0.5 + 0.5 = 1.0 END))", [], [False, False]),
        (
            "NOT ({p} = (CASE WHEN id > 0 THEN TRUE ELSE CAST('1' AS INT) = 1 END))",
            [],
            [False, False],
        ),
        (
            "NOT ({p} = (CASE WHEN id > 0 THEN TRUE ELSE CAST(1.0 AS BOOLEAN) END))",
            [],
            [False, False],
        ),
        ("NOT ({p} = (CASE WHEN id > 0 THEN TRUE ELSE 1 IN (1, 2) END))", [], [False, False]),
        (
            "NOT ({p} = (CASE WHEN id > 0 THEN TRUE WHEN NULL OR FALSE THEN FALSE ELSE TRUE END))",
            [],
            [False, False],
        ),
        ("NOT ({p} = (COALESCE(ABS(-1) = 1, id > 0)))", [], [False, False]),
        ("NOT ({p} = (COALESCE(NOT (NULL OR FALSE), TRUE, id > 0)))", [], [False, False]),
        (
            "not ({p} = (case when id>0 then true when null and id>2 then false else true end))",
            [1, 2],
            [False, False],
        ),
        (
            "not ({p} = case when id>0 then true when null or id=2 then false else true end)",
            [1, 2],
            [True, True],
        ),
        ("not ({p} = case when id>0 then true else floor(2.5)=2 end)", [], [False, False]),
        ("not ({p} = case when id>0 then true else length('abc')=3 end)", [], [False, False]),
        (
            "not ({p} = case when id>0 then true else cast(0.0 as boolean) end)",
            [1, 2],
            [True, True],
        ),
        ("not ({p} = case when id>0 then true else cast(-0.3 as boolean) end)", [], [False, False]),
        (
            "not(id between 6 and 7) and not ({p} = coalesce(id>=id,false))",
            ([1, 2], []),
            [True, True],
        ),
        ("coalesce(id, 0)<4 and not ({p} = coalesce(id>=id,false))", ([1, 2], []), [True, True]),
        (
            "(id > 0 or id + 1 < 6) and not ({p} = coalesce(id>=id,false))",
            ([1, 2], []),
            [True, True],
        ),
        ("n+1<4 and not ({p} = coalesce(n>=n,false))", [], [True, False]),
        ("(n between 1 and 2 or id=2) and not ({p} = coalesce(n>=n,false))", [1], [True, False]),
        ("-id < 6 and not ({p} = coalesce(id>=id,false))", [], [True, True]),
        ("abs(id) < 7 and not ({p} = coalesce(id>=id,false))", [], [True, True]),
        ("2 * id < 6 and not ({p} = coalesce(id>=id,false))", [], [True, True]),
        (
            "NOT ({p} = CASE WHEN id > 0 THEN TRUE ELSE COALESCE(CAST(NULL AS BOOLEAN), 2 IS NOT NULL) END)",
            [],
            [False, False],
        ),
        ("id BETWEEN 1 AND 2 AND NOT ({p} = COALESCE(id >= id, FALSE))", [], [True, True]),
        ("id + 1 < 6 AND NOT ({p} = COALESCE(id >= id, FALSE))", [], [True, True]),
        (
            "(id < 4 OR id IS NULL) AND NOT ({p} = COALESCE(id >= id, FALSE))",
            ([1, 2], []),
            [True, True],
        ),
        ("id IN (1, 2) AND NOT ({p} = COALESCE(id >= id, FALSE))", ([1, 2], []), [True, True]),
        ("((id = 1 OR ABS(-1) = 2) AND NOT ({p} = (id > 0))) OR id = 2", [2], [True, True]),
        ("((id = 1 OR 1 IS NULL) AND NOT ({p} = (id > 0))) OR id = 2", [2], [True, True]),
        ("((id = 1 OR 1 NOT IN (1, 2)) AND NOT ({p} = (id > 0))) OR id = 2", [2], [True, True]),
        # Fold impossible alternatives before intersecting the constraints.
        # A viable alternative can keep the comparison row-dependent.
        (
            "(id > 0 OR (id = 6 AND ABS(-1) = 2)) AND NOT ({p} = COALESCE(id >= id, FALSE))",
            [],
            [True, True],
        ),
        (
            "(id > 0 OR (id = -6 AND ABS(-1) = 1)) AND NOT ({p} = COALESCE(id >= id, FALSE))",
            ([1, 2], []),
            [True, True],
        ),
        (
            "(n > 0 OR (id = 2 AND ABS(-1) = 2)) AND NOT ({p} = COALESCE(n >= n, FALSE))",
            [],
            [True, False],
        ),
        (
            "(n > 0 OR (id = 2 AND ABS(-1) = 1)) AND NOT ({p} = COALESCE(n >= n, FALSE))",
            [1],
            [True, False],
        ),
        (
            "(id > 0 OR (id = 6 AND ABS(-1) = 2)) AND NOT ({p} = (id > 0))",
            [1, 2],
            [True, True],
        ),
        (
            "(id > 0 OR (id = -6 AND COALESCE(ABS(-1) = 2, n > 0))) AND NOT ({p} = COALESCE(id >= id, FALSE))",
            [],
            [True, True],
        ),
        (
            "(id > 0 OR (id = -6 AND IF(n = 1, FALSE, ABS(-1) = 2))) AND NOT ({p} = COALESCE(id >= id, FALSE))",
            [],
            [True, True],
        ),
        (
            "(id > 0 OR (id = -6 AND IF(n = 1, TRUE, ABS(-1) = 1))) AND NOT ({p} = COALESCE(id >= id, FALSE))",
            ([1, 2], []),
            [True, True],
        ),
        ("id / 2 < 3 AND NOT ({p} = COALESCE(id >= id, FALSE))", [], [True, True]),
        ("id % 3 > 0 AND NOT ({p} = COALESCE(id >= id, FALSE))", [], [True, True]),
        ("FLOOR(id) < 4 AND NOT ({p} = COALESCE(id >= id, FALSE))", [], [True, True]),
        ("ARRAY(id)[0] > 0 AND NOT ({p} = COALESCE(id >= id, FALSE))", [], [True, True]),
        (
            "ARRAY(2, id)[0] > 0 AND NOT ({p} = COALESCE(id >= id, FALSE))",
            ([1, 2], []),
            [True, True],
        ),
        ("ROUND(id) < 4 AND NOT ({p} = COALESCE(id >= id, FALSE))", ([1, 2], []), [True, True]),
        (
            "NOT ({p} = CASE WHEN ABS(-1) = 2 THEN FALSE WHEN id > 0 THEN TRUE ELSE TRUE END)",
            [],
            [False, False],
        ),
        (
            "NOT ({p} = CASE WHEN id > 0 THEN TRUE ELSE CASE WHEN n = 1 THEN TRUE ELSE ABS(-1) = 1 END END)",
            [],
            [False, False],
        ),
        (
            "NOT ({p} = COALESCE(CASE WHEN id > 0 THEN TRUE ELSE ABS(-1) = 1 END, FALSE))",
            [],
            [False, False],
        ),
        (
            "NOT ({p} = NOT (CASE WHEN id > 0 THEN FALSE ELSE ABS(-1) = 2 END))",
            [],
            [False, False],
        ),
        ("NOT ({p} = NOT COALESCE(ABS(-1) = 2, id > 0))", [], [False, False]),
        ("NOT ({p} = (id > 0 OR ABS(-1) = 1))", [], [False, False]),
        ("NOT ({p} = (id > 0 OR ABS(-1) = 2))", [1, 2], [True, True]),
        (
            "NOT ({p} = CASE WHEN id > 0 THEN TRUE WHEN NULL AND n > 0 THEN FALSE ELSE ABS(-1) = 1 END)",
            [1, 2],
            [False, False],
        ),
        (
            "{p} = CASE WHEN ABS(-1) = 2 THEN TRUE WHEN id > 0 THEN FALSE ELSE FALSE END",
            [],
            [False, False],
        ),
        (
            "{p} = COALESCE(CASE WHEN id > 0 THEN FALSE ELSE ABS(-1) = 2 END, TRUE)",
            [],
            [False, False],
        ),
        (
            "{p} = CASE WHEN id > 0 THEN FALSE WHEN ABS(-2) = 2 THEN FALSE ELSE FALSE END",
            [1, 2],
            [True, True],
        ),
        (
            "{p} = CASE WHEN COALESCE(ABS(-1) = 2, id > 0) THEN TRUE WHEN id > 0 THEN FALSE ELSE FALSE END",
            [],
            [False, False],
        ),
        (
            "{p} = CASE WHEN IF(id > 0, TRUE, ABS(-1) = 1) THEN FALSE ELSE TRUE END",
            [],
            [False, False],
        ),
    ],
)
def test_membership_local_constraints(session, sent, predicate, matches, values):
    session._execute("""
        CREATE TABLE alternatives(id INT, a INT[], j JSONB, x BOOLEAN, n BIGINT);
        INSERT INTO alternatives VALUES
            (1,ARRAY[30],'[1]',NULL,1),(2,ARRAY[30],'[1]',NULL,NULL),(3,ARRAY[7],'[1]',NULL,NULL);
        CREATE TABLE possible(lb INT[]);
        INSERT INTO possible VALUES (NULL);
        CREATE TABLE chosen AS SELECT id AS k, x FROM alternatives;
        CREATE TABLE actions AS SELECT * FROM chosen WHERE k <> 2;
        CREATE TABLE results AS SELECT * FROM chosen WHERE k <> 2
    """)
    t = session.table("alternatives")
    chosen = session.table("chosen")
    actions = session.table("actions")
    results = session.table("results")
    sql = predicate.format(p="(a IN (SELECT lb FROM possible WHERE lb IS NULL))")

    def selected():
        return _array_json_condition(t) & F.expr(sql)

    sent.clear()
    # A filter can propagate an equality to another term in the same AND.
    # A value in a projection or assignment is evaluated without that constraint.
    t.update({"x": F.expr(sql)}, where=_array_json_condition(t)).execute()
    expected = list(enumerate([*values, None], 1))
    assert stored(session, "alternatives") == expected
    results.merge(
        t,
        results.k == t.id,
        [
            WhenMatched(_array_json_condition(t)).update({"x": F.expr(sql)}),
            WhenNotMatched(_array_json_condition(t)).insert({"k": t.id, "x": F.expr(sql)}),
        ],
    ).execute()
    assert stored(session, "results", "k AS id,x") == expected
    chosen.merge(
        t,
        (chosen.k == t.id) & selected(),
        [WhenMatched().update({"x": F.lit(True)})],
    ).execute()
    # Spark rejects subqueries in MERGE. For this PostgreSQL extension,
    # compare ON with Spark JOIN, WHEN with WHERE, and values with typed INSERT.
    # In Spark the join equality proves id non-null in ON. That fact
    # does not belong to a separate WHEN condition or DELETE filter.
    matches, joined = matches if isinstance(matches, tuple) else (matches, matches)
    assert stored(session, "chosen", "k AS id,x") == [
        (i, True if i in joined else None) for i in (1, 2, 3)
    ]
    filtered = [(i, True if i in matches else None) for i in (1, 2, 3)]
    actions.merge(
        t,
        actions.k == t.id,
        [
            WhenMatched(selected()).update({"x": F.lit(True)}),
            WhenNotMatched(selected()).insert({"k": t.id, "x": F.lit(True)}),
        ],
    ).execute()
    assert stored(session, "actions", "k AS id,x") == [
        row for row in filtered if row[0] != 2 or 2 in matches
    ]
    t.delete(selected()).execute()
    assert stored(session, "alternatives", "id") == [(i,) for i in (1, 2, 3) if i not in matches]
    assert sum(s.startswith(("DELETE", "UPDATE", "MERGE")) for s in sent) == 5


PARSED_ARRAY_LAMBDAS = (
    "transform(a, z -> z + 1)",
    "transform(array(1), z -> z + 1)",
    "transform(array(1), z -> 7)",
    "array(aggregate(a, 0, (acc, z) -> acc + z))",
)


@pytest.mark.parametrize(
    "call",
    [
        "map_keys(map(1,1))",
        "arrays_zip(array(1),array(2))",
        "regexp_extract_all('abc','(a)',1)",
        "split('abc','x')",
        *PARSED_ARRAY_LAMBDAS,
    ],
)
def test_untranslated_predicate(session, sent, call):
    session._execute("""
        CREATE TABLE batches(id INT, a INT[], j JSONB, ba BIGINT[]);
        INSERT INTO batches VALUES (1, ARRAY[30], '[1]', NULL), (2, ARRAY[7], '[1]', NULL);
        CREATE TABLE placed AS SELECT id, ba FROM batches WHERE id=1
    """)
    t = session.table("batches")
    dst = session.table("placed")

    def condition():
        return _array_json_condition(t) & (F.size(F.expr(call)) == 1)

    reason = "for affected write conditions"
    check_stopped(session, sent, "batches", lambda: t.delete(condition()), reason)
    check_stopped(
        session, sent, "batches", lambda: t.update({"ba": t.ba}, where=condition()), reason
    )
    check_stopped(
        session,
        sent,
        "placed",
        lambda: dst.merge(t, (dst.id == t.id) & condition(), [WhenMatched().update({"ba": t.ba})]),
        reason,
    )
    check_stopped(
        session,
        sent,
        "placed",
        lambda: dst.merge(t, dst.id == t.id, [WhenMatched(condition()).update({"ba": t.ba})]),
        reason,
    )


@pytest.mark.parametrize(
    "call",
    [
        "map_keys(map(1,1))",
        *PARSED_ARRAY_LAMBDAS,
    ],
)
def test_untranslated_assignment(session, sent, call):
    session._execute("""
        CREATE TABLE batches(id INT, a INT[], j JSONB, s INT, ba INT[]);
        INSERT INTO batches(id, a, j) VALUES
            (1, ARRAY[30], '[1]'), (2, ARRAY[30], '[1]'), (3, ARRAY[7], '[1]');
        CREATE TABLE placed AS SELECT id, s, ba FROM batches WHERE id = 1
    """)
    t = session.table("batches")
    dst = session.table("placed")
    reason = "for affected stored values"
    for values in (
        {"ba": F.expr(call)},
        {"ba": F.expr(call), "s": F.lit(9)},
        {"s": F.lit(9), "ba": F.expr(call)},
    ):
        check_stopped(
            session,
            sent,
            "batches",
            lambda: t.update(values, where=_array_json_condition(t)),
            reason,
        )
    for first, last in ((call, "array(2)"), ("array(2)", call)):
        check_stopped(
            session,
            sent,
            "placed",
            lambda: dst.merge(
                t,
                dst.id == t.id,
                [
                    WhenMatched(_array_json_condition(t)).update({"ba": F.expr(first)}),
                    WhenNotMatched(_array_json_condition(t)).insert(
                        {"id": t.id, "ba": F.expr(last)}
                    ),
                ],
            ),
            reason,
        )
    t.update({"ba": F.expr("array(2)")}, where=_array_json_condition(t)).execute()
    assert stored(session, "batches", "id, ba") == [(1, [2]), (2, [2]), (3, None)]
