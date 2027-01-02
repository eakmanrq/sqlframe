import duckdb
import pytest

from sqlframe.base.mixins.table_mixins import MergeSupportMixin
from sqlframe.base.table import WhenMatched, WhenNotMatched
from sqlframe.duckdb import DuckDBSession
from sqlframe.duckdb import functions as F
from sqlframe.duckdb.table import DuckDBTable
from tests.lambda_cases import CASES, Functions, assert_rows


@pytest.fixture
def session():
    return DuckDBSession()


@pytest.mark.parametrize("build, expected", CASES)
def test_lambda_parameter_names(request, session, build, expected):
    assert_rows(session, build(session, Functions(session, request)), expected)


def test_initcap_on_table_with_lambda_parameter_names(session):
    # DuckDB's initcap is written with lambdas
    df = session.createDataFrame([("ab cd", "w", "x", "y")], ["a", "w", "x", "y"])

    assert_rows(session, df.select(F.initcap("a").alias("r")), [("Ab Cd",)])


def test_aggregate_next_to_array_index(session):
    df = session.createDataFrame([(10, 20, [1, 2])], ["x", "y", "a"])

    result = df.select(F.aggregate("a", F.lit(0), lambda x, y: x + y).alias("r"), F.col("a")[0])

    assert_rows(session, result, [(3, 1)])


def test_index_of_text(session):
    # Spark can't look up a character, but DuckDB can.
    session._conn.execute("CREATE TABLE t AS SELECT 'abc' AS s, ['abc'] AS texts")
    df = session.table("t")

    result = df.select(
        F.col("s")[1],
        F.transform("texts", lambda v: v[0]),
        F.transform("texts", lambda v: F.coalesce(v, F.lit("x"))[0]),
        F.filter("texts", lambda v: v.isNotNull())[0][0],
        F.coalesce("texts", F.filter("texts", lambda v: v.isNotNull()))[0][0],
    )

    assert_rows(session, result, [("a", ["a"], ["a"], "a", "a")])
    # SQLGlot uses the same object again for the type of the column.
    assert_rows(session, df.select(F.col("texts")[0][1]), [("a",)])


def test_index_of_json(session):
    # DuckDB counts from 1 in a list, but from 0 in a JSON array.
    session._conn.execute(
        "CREATE TABLE t AS SELECT ['[7, 8]'::JSON] AS jsons, '[[5, 6]]'::JSON AS j"
    )

    result = session.table("t").select(
        F.col("jsons")[0][1],
        F.transform("jsons", lambda v: v[1]),
        F.transform("jsons", lambda j: j[1]),
        F.filter("jsons", lambda v: v.isNotNull())[0][1],
        F.col("j")[0][1],
        # DuckDB returns a list for several paths.
        F.col("j")[F.array(F.lit("$[0][0]"), F.lit("$[0][1]"))][1],
    )

    assert_rows(session, result, [("8", ["8"], ["8"], "8", "6", "6")])


def test_index_of_variant(session):
    if duckdb.__version__ < "1.5":
        pytest.skip("Tables with VARIANT need DuckDB 1.5")
    session._conn.execute(
        "CREATE TABLE t AS SELECT 10 AS x, [3, 4]::VARIANT AS v, {'f': [5, 6]}::VARIANT AS s"
    )
    df = session.table("t")

    assert_rows(session, df.select(F.col("v")[1].cast("int")), [(4,)])
    condition = (df.v[1].cast("int") == 4) & (df.s["f"][1].cast("string") == "6")
    df.update({"x": df.v[1].cast("int") + 0}, where=condition).execute()

    assert session._conn.execute("SELECT x FROM t").fetchall() == [(4,)]


def test_struct_of_parameter_named_like_table(session):
    # The exported SQL reads the table itself, with the column that the query doesn't select.
    session._conn.execute("CREATE TABLE item AS SELECT [1, 2] AS a, 10 AS x")
    session.catalog.add_table("item")

    result = session.sql("SELECT a FROM item").select(
        F.transform("a", lambda x: F.struct(x.alias("f"))).alias("r"),
        F.transform("a", lambda item: F.struct(item.alias("f"))).alias("s"),
    )

    assert_rows(session, result, [([(1,), (2,)], [(1,), (2,)])])


def test_update_with_lambda(session):
    session._conn.execute("CREATE TABLE t AS SELECT 1 AS id, 10 AS x, [1, 2] AS a")
    df = session.table("t")

    df.update({"x": df.x + F.size(F.filter(df.a, lambda x: x < df.x))}).execute()

    assert session._conn.execute("SELECT * FROM t").fetchall() == [(1, 12, [1, 2])]


def test_delete_with_lambda_parameter_named_like_table(session):
    session._conn.execute("CREATE TABLE item AS SELECT 5 AS price, [{'price': 1}] AS items")
    df = session.table("item")

    delete = df.delete(F.size(F.filter(df.items, lambda item: item["price"] < df.price)) == 1)

    # Spark would read `item.price` as the field of a parameter called `item`.
    assert "item_1 -> item_1['price'] < item.price" in delete.expression.sql(dialect="spark")


@pytest.fixture
def lookup_table(session):
    session._conn.execute(
        "CREATE TABLE t AS "
        "SELECT 1 AS id, 10 AS x, [3, 4] AS a, [[1, 2], [5, 0]] AS lists, "
        "[MAP {1: 'uno', 2: 'dos'}] AS maps, '[[5, 6]]'::JSON AS j "
        "UNION ALL SELECT 2, 20, [1, 4], [[7, 8]], [MAP {2: 'zwei'}], '[]'"
    )
    session._conn.execute("CREATE TABLE unread AS SELECT unnest([0, 1]) AS n")
    return session.table("t")


@pytest.mark.parametrize(
    "value, expected",
    [
        (lambda df: F.filter(df.a, lambda v: v > 3)[0], 4),
        (lambda df: F.transform(df.a, lambda v: v * 2)[0], 6),
        (lambda df: F.filter(df.lists, lambda v: v[0] > 1)[0][0], 5),
        (lambda df: F.size(F.filter(df.lists, lambda v: v[0] > 1)) + 0, 1),
        (lambda df: F.size(F.filter(df.maps, lambda v: v[1] == "uno")) + 0, 1),
        # The parameter is also a column.
        (lambda df: F.size(F.filter(df.lists, lambda x: x[0] < df.x)) + 0, 2),
        # Without a lambda
        (lambda df: df.a[0], 3),
        (lambda df: F.concat(df.a, F.array(F.lit(5), F.lit(6)))[2], 5),
        (lambda df: F.length(df.maps[0][2]) + 0, 3),
        (lambda df: F.when(df.x > 0, df.a)[1], 4),
        (lambda df: df.j[0][1].cast("int") + 0, 6),
    ],
)
def test_update_with_lookup(session, lookup_table, value, expected):
    lookup_table.update({"x": value(lookup_table)}, where=lookup_table.id == 1).execute()

    rows = session._conn.execute("SELECT id, x FROM t ORDER BY id").fetchall()
    assert rows == [(1, expected), (2, 20)]


@pytest.mark.parametrize(
    "where",
    [
        lambda df: F.filter(df.a, lambda v: v > 2)[0] == 3,
        lambda df: F.size(F.filter(df.lists, lambda v: v[0] == 5)) == 1,
        lambda df: F.size(F.filter(df.maps, lambda v: v[1] == "uno")) == 1,
        lambda df: F.size(F.filter(df.lists, lambda x: x[0] < df.x)) == 2,
        lambda df: df.a[0] == 3,
        lambda df: df.maps[0][1] == "uno",
        # SQLFrame doesn't know these columns.
        lambda df: F.expr("t.rowid = 0 AND maps[0][1] = 'uno'"),
        lambda df: F.expr("maps[0][1] = 'uno' AND id IN (SELECT n FROM unread)"),
    ],
)
def test_lookup_in_condition_of_update_and_delete(session, lookup_table, where):
    lookup_table.update({"id": F.lit(0)}, where=where(lookup_table)).execute()
    rows = session._conn.execute("SELECT id FROM t ORDER BY id").fetchall()
    assert rows == [(0,), (2,)]

    lookup_table.delete(where(lookup_table)).execute()
    assert session._conn.execute("SELECT id FROM t").fetchall() == [(2,)]


@pytest.fixture
def merge_session(session, monkeypatch):
    if duckdb.__version__ < "1.4":
        pytest.skip("MERGE needs DuckDB 1.4")

    class MergeTable(MergeSupportMixin, DuckDBTable):
        _merge_supported_clauses = [WhenMatched, WhenNotMatched]
        _merge_support_star = True

    monkeypatch.setattr(DuckDBSession, "_table", MergeTable)
    return session


@pytest.mark.parametrize(
    "column, value, expected",
    [
        ("a", lambda df, a: F.transform(a, lambda x: x + df.x), (1, 10, [17, 18])),
        # The parameters are also the aliases of the joined DataFrames.
        (
            "x",
            lambda df, a: F.filter(F.transform(a, lambda p: p * 2), lambda q: q > 14)[0] + 0,
            (1, 16, [1, 2]),
        ),
    ],
)
def test_merge_with_lambda(merge_session, column, value, expected):
    session = merge_session
    session._conn.execute("CREATE TABLE t AS SELECT 1 AS id, 10 AS x, [1, 2] AS a")
    p = session.createDataFrame([(1, 100, [7, 8])], ["id", "x", "a"]).alias("p")
    q = session.createDataFrame([(1,)], ["id"]).alias("q")
    df, source = session.table("t"), p.join(q, "id")

    clause = WhenMatched().update({column: value(df, source.a)})
    df.merge(source, df.id == source.id, [clause]).execute()

    assert session._conn.execute("SELECT * FROM t").fetchall() == [expected]


def test_merge_with_lookup(merge_session):
    session = merge_session
    session._conn.execute(
        "CREATE TABLE t AS SELECT 1 AS id, 10 AS x, [3, 4] AS a, MAP {1: 'uno'} AS m "
        "UNION ALL SELECT 2, 20, [5, 6], MAP {1: 'dos'}"
    )
    df = session.table("t")
    source = session.createDataFrame([([3, 7], {1: "uno"}), ([8, 9], {1: "tres"})], ["a", "names"])
    source = source.select("a", "names", F.col("a")[1].alias("last"))

    # SQLFrame doesn't know `rowid`.
    condition = (source.a[1] == 7) & F.expr("t.rowid = 0 AND names[1] = 'uno'")
    clauses = [
        WhenMatched(condition).update({"x": F.filter(source.a, lambda v: v > df.a[1])[0]}),
        WhenNotMatched(condition=source.names[1] == "tres").insert(
            {"id": source.a[0], "x": source.last}
        ),
    ]
    on = (df.m[1] == source.names[1]) & (df.a[0] == source.a[0])
    df.merge(source, on, clauses).execute()

    rows = session._conn.execute("SELECT id, x FROM t ORDER BY id").fetchall()
    assert rows == [(1, 7), (2, 20), (8, 9)]
