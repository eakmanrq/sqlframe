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
    # The way out if the type is unknown
    "cast to array": ("orders", lambda t: F.expr("CAST(same(a) AS TEXT[])[1] = 'one'"), [2]),
    "cast to json": ("orders", lambda t: F.expr("CAST(same(j) AS JSONB)[1] = '\"one\"'"), [2]),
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
    "date_trunc": lambda t: F.date_trunc("year", F.current_date()) < F.current_timestamp(),
    "add_months": lambda t: F.add_months(JANUARY_1, 1) > JANUARY_1,
    "date_add of a column": lambda t: F.date_add(JANUARY_1, t["n"]) > JANUARY_1,
    "unix_timestamp": lambda t: F.unix_timestamp(F.lit("5.1.2024"), "d.M.yyyy") > t["n"],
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
            lambda t: {"out_dbl": t["num_ok"][0].cast("int") + 0},
            "out_dbl",
            [(1, 42.0), (2, 42.0), (9, -1.0)],
            [(1, -1.0), (2, 42.0), (9, -1.0)],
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
        "text to int on PG",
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

    # Independent unchanged scalar assignment alongside a safe changed assignment: untouched.
    _create_scalar_values_tables(postgres_session)
    t = postgres_session.table("sv")
    t.update(
        {
            "x": t["a"][0] + F.length(t["j"][0].cast("string")),
            "out_dbl": t["v"].cast("int") + 0,
        },
        where=t["id"] == 1,
    ).execute()
    assert stored(postgres_session, "sv", "id, x, out_dbl") == [
        (1, 35, 3.0),
        (2, 0, -1.0),
        (9, 0, -1.0),
    ]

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
def test_condition_in_sql_of_postgres(session, condition):
    session.input_dialect = Dialect.get_or_raise("postgres")
    session._cur.execute(f"SELECT id FROM orders WHERE {condition}")
    assert session._cur.fetchall() == [(1,)]
    check(session, "orders", lambda t: F.expr(condition), [1])
    # Next to lookups in Python, which are the same as in Spark for every dialect
    lookups = lambda t: (t["a"][0] != "three") & (t["j"][0] != '"three"')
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
        with pytest.raises(psycopg2.errors.InvalidTextRepresentation, match="SQLFrame:"):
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


@pytest.mark.parametrize("pattern", [r"[\S,]+", r"(?x)\s+"])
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
