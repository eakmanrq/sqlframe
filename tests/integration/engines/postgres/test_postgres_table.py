"""
Which rows and values UPDATE, DELETE and MERGE write if they look something up in an array or JSON.
The expected rows are written by hand and the tests read them without SQLFrame, because a query with
the same mistake would agree with a wrong statement.
"""

from importlib.metadata import version

import pytest

from sqlframe.base.table import WhenMatched, WhenNotMatched
from sqlframe.postgres import PostgresSession
from sqlframe.postgres import functions as F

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


def read(session, columns="id, x"):
    return [tuple(row) for row in session._collect(f"SELECT {columns} FROM target ORDER BY id")]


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
    assert read(postgres_session, f"({native})::TEXT::INT") == [(one,), (two,)]

    target.update({"x": number(target)}, where=number(target) == one).execute()
    assert read(postgres_session) == [(1, one), (2, 0)]

    clauses = [
        WhenMatched(number(source) == two).update({"x": number(source)}),
        WhenNotMatched(number(source) == three).insert({"id": source["id"], "x": number(source)}),
    ]
    on = (target["id"] == source["id"]) & (number(target) == two)
    target.merge(source, on, clauses).execute()
    assert read(postgres_session) == [(1, one), (2, two), (3, three)]

    target.delete(number(target) == two).execute()
    assert read(postgres_session) == [(1, one), (3, three)]


@pytest.mark.parametrize("lookup, native, place", LOOKUPS.values(), ids=LOOKUPS)
def test_lookup_in_source_of_merge(postgres_session, tables, lookup, native, place):
    target, source = tables
    source = source.select("id", lookup(source).cast("int").alias("y"))

    clause = WhenMatched(source["id"] == 2).update({"x": source["y"]})
    target.merge(source, target["id"] == source["id"], [clause]).execute()

    assert read(postgres_session) == [(1, 0), (2, int(f"2{place}"))]


@pytest.mark.parametrize(
    "condition, id, id_before",
    [
        # `a` belongs to `unread`. The statement's own `a` is JSON, and its `j` is an array.
        ("target.id IN (SELECT id FROM unread WHERE a[1] = 'one')", 1, 2),
        ("target.id IN (SELECT id FROM unread WHERE j[1]::TEXT = '\"one\"')", 2, None),
        ("target.id = (SELECT MIN(id) FROM unread WHERE a[1] = 'one')", 1, 2),
        ("EXISTS(SELECT 1 FROM unread AS u WHERE u.id = target.id AND u.a[1] = 'one')", 1, 2),
        ("(SELECT a FROM unread AS u WHERE u.id = target.id)[1] = 'one'", 1, 2),
        ("(get_array(target.id))[1] = 'one'", 1, 2),
        ("(get_json(target.id))[1]::TEXT = '\"one\"'", 2, None),
        # The recommended way out if the type is unknown
        ("CAST(get_array(target.id) AS TEXT[])[1] = 'one'", 2, 2),
        ("CAST(get_json(target.id) AS JSONB)[1]::TEXT = '\"one\"'", 2, 2),
        # These are the statement's own.
        ("EXISTS(SELECT 1 FROM unread AS u WHERE u.id = target.id AND target.j[1] = 'one')", 2, 2),
        ("EXISTS(SELECT 1 FROM source AS s WHERE s.id = target.id AND j[1] = 'one')", 2, 2),
    ],
)
def test_unknown_type_stays_as_sqlglot_writes_it(postgres_session, condition, id, id_before):
    rows = "(1, 'one', 'two'), (2, 'two', 'one')) AS t(id, first, second)"
    for statement in (
        f"CREATE TABLE unread AS SELECT id, ARRAY[first, second] AS a, "
        f"JSONB_BUILD_ARRAY(first, second) AS j FROM (VALUES {rows}",
        "CREATE TABLE target AS SELECT id, 'old' AS x, j AS a, a AS j FROM unread",
        "CREATE TABLE source AS SELECT id FROM unread",
        "CREATE FUNCTION get_array(i INT) RETURNS TEXT[] LANGUAGE sql AS "
        "'SELECT a FROM unread WHERE id = i'",
        "CREATE FUNCTION get_json(i INT) RETURNS JSONB LANGUAGE sql AS "
        "'SELECT j FROM unread WHERE id = i'",
    ):
        postgres_session._execute(statement)
    target, source = postgres_session.table("target"), postgres_session.table("source")
    changed = id if UNKNOWN_IS_JSON else id_before

    target.update({"x": F.lit("updated")}, where=F.expr(condition)).execute()
    expected = [(id, "updated" if id == changed else "old") for id in (1, 2)]
    assert read(postgres_session) == expected

    on = (target["id"] == source["id"]) & F.expr(condition)
    target.merge(source, on, [WhenMatched().update({"x": F.lit("merged")})]).execute()
    expected = [(id, "merged" if id == changed else "old") for id in (1, 2)]
    assert read(postgres_session) == expected

    target.delete(F.expr(condition)).execute()
    assert read(postgres_session, "id") == [(id,) for id in (1, 2) if id != changed]
