"""Spark 4.3 ANSI pivot coercions and names, with Java 21 as the reference."""

import decimal

import duckdb
import pytest

from sqlframe.duckdb import DuckDBSession


@pytest.fixture
def session():
    session = DuckDBSession.builder.config("sqlframe.output.dialect", "duckdb").getOrCreate()
    yield session
    session.stop()


def _query(session, query, data, *, late=False):
    create = f"CREATE TABLE t AS {data}"
    conn = session._conn
    if not late:
        conn.execute(create)
        session.catalog.add_table("t", session.catalog.get_columns("t"))
    df = session.sql(query, dialect="spark", qualify=False)
    queries = [df.sql(optimize=False), df.sql(), df.sql(optimize=True)]
    if late:
        conn.execute(create)
    return [df.collect] + [lambda sql=sql: conn.execute(sql).fetchall() for sql in queries]


@pytest.mark.parametrize("late", [False, True])
@pytest.mark.parametrize(
    "values, labels, result",
    [
        (
            "(3,TRUE),(7,FALSE),(8,NULL)",
            "CAST(0.0001 AS FLOAT) AS a, FALSE AS b, NULL AS n",
            (3, 7, 8),
        ),
        ("(3,TRUE)", "TRY_CAST(0.0001 AS FLOAT) AS a", (3,)),
        ("(3,TRUE)", "1.0E-4F AS a", (3,)),
        (
            "(3,TIMESTAMP '1970-01-01 00:00:00.000100'),(7,TIMESTAMP '1970-01-01 00:00:00.000099')",
            "CAST(0.0001 AS FLOAT) AS a, CAST(0.0001 AS DOUBLE) AS b",
            (7, 3),
        ),
        (
            "(3,TIMESTAMP '1969-12-31 23:59:59.999900'),(7,TIMESTAMP '1969-12-31 23:59:59.999901')",
            "CAST(-0.0001 AS FLOAT) AS a",
            (7,),
        ),
        ("(3,'1.23456792E8'),(7,'1.2345679E8')", "CAST(123456789 AS FLOAT) AS a", (7,)),
        (
            "(3,CAST('99999999999999990000000' AS DECIMAL(38,0))),(7,CAST('100000000000000000000000' AS DECIMAL(38,0)))",
            "CAST(1e23 AS DOUBLE) AS a",
            (7,),
        ),
        (
            "(3,'1.0000001'),(7,'1.0')",
            "CAST('1.0000000596046448' AS FLOAT) AS a, CAST(1.0000000596046448D AS FLOAT) AS b, 1.0000000596046448e0F AS c",
            (3, 7, 3),
        ),
        ("(3,'-0.0'),(7,'0.0')", "CAST('-0.0' AS FLOAT) AS a, CAST('0.0' AS DOUBLE) AS b", (3, 7)),
    ],
)
def test_pivot_key_type(session, late, values, labels, result):
    q = f"SELECT * FROM t PIVOT(MAX(x) FOR y IN ({labels}))"
    for run in _query(session, q, f"SELECT * FROM (VALUES {values}) v(x,y)", late=late):
        assert run() == [result]


@pytest.mark.parametrize("late", [False, True])
@pytest.mark.parametrize(
    "key,label,condition",
    [
        ("DECIMAL(8,2)", "CAST(123456789 AS FLOAT)", "NUMERIC_VALUE_OUT_OF_RANGE"),
        ("DECIMAL(23,0)", "CAST(1e23 AS DOUBLE)", "NUMERIC_VALUE_OUT_OF_RANGE"),
        ("DATE", "CAST(0.0001 AS FLOAT)", "PIVOT_VALUE_DATA_TYPE_MISMATCH"),
        ("BLOB", "CAST(0.0001 AS FLOAT)", "PIVOT_VALUE_DATA_TYPE_MISMATCH"),
        ("TIME", "CAST(0.0001 AS FLOAT)", "PIVOT_VALUE_DATA_TYPE_MISMATCH"),
        ("INT", "CAST(3.4028235e38 AS FLOAT)", "CAST_OVERFLOW"),
        ("INT", "'1.0E-4'", "CAST_INVALID_INPUT"),
    ],
)
@pytest.mark.parametrize(
    "tail,source", [("", ""), ("", "WHERE FALSE"), (" LIMIT 0", ""), (" WHERE FALSE", "")]
)
def test_invalid_label_even_when_unread(session, late, key, label, condition, tail, source):
    q = f"SELECT COUNT(*) AS n FROM t PIVOT(MAX(x) FOR y IN ({label})) {tail}"
    data = f"SELECT 1 AS g,3 AS x,CAST(NULL AS {key}) AS y {source}"
    for run in _query(session, q, data, late=late):
        with pytest.raises(duckdb.Error, match="(?i)" + condition):
            run()


@pytest.mark.parametrize("projection", ["*", "b"])
@pytest.mark.parametrize(
    "data,label,result",
    [
        ("(3,1,1)", "1", 3),
        ("(3,CAST(1 AS DECIMAL(4,2)),1)", "1", 3),
        ("(3,'1.23456792E8',1),(7,'1.2345679E8',1)", "123456789", 7),
    ],
)
def test_adjacent_pivots(session, projection, data, label, result):
    q = f"SELECT {projection} FROM t PIVOT(MAX(x) FOR y IN (CAST({label} AS FLOAT) AS a)) PIVOT(MAX(a) FOR z IN (CAST(1 AS FLOAT) AS b))"
    for run in _query(session, q, f"SELECT * FROM (VALUES {data}) v(x,y,z)"):
        assert run() == [(result,)]


@pytest.mark.parametrize("alias", ["", " AS bad"])
@pytest.mark.parametrize(
    "data,label,typ",
    [
        ("(128,0),(4,1)", "0.0001", "TINYINT"),
        ("(CAST(2147483648 AS BIGINT),123456792),(4,1)", "123456789", "INT"),
        ("(CAST(2147483648 AS BIGINT),'1.23456792E8'),(4,'1')", "123456789", "INT"),
    ],
)
@pytest.mark.parametrize("projection", ["good", "COUNT(*) AS n"])
def test_hidden_ansi_cast(session, alias, data, label, typ, projection):
    q = f"SELECT {projection} FROM t PIVOT(CAST(MAX(x) AS {typ}) FOR y IN (CAST({label} AS FLOAT){alias},1 AS good))"
    for run in _query(session, q, f"SELECT * FROM (VALUES {data}) v(x,y)"):
        if projection == "good":
            with pytest.raises(
                duckdb.Error,
                match=r"(?i)overflow|out of range|outside|could not convert|can't be cast",
            ):
                run()
        else:
            assert run() == [(1,)]


@pytest.mark.parametrize("source", ["direct", "cte"])
def test_table_function_bound_once(session, source):
    body = "SELECT CAST(1 AS FLOAT) AS y FROM range(nextval('sq'))"
    prefix = (
        f"WITH t AS ({body}) SELECT * FROM t" if source == "cte" else f"SELECT * FROM ({body}) t"
    )
    q = prefix + " PIVOT(MAX(nextval('sq')) FOR y IN (CAST(1 AS FLOAT) AS a))"
    conn = session._conn

    def reset():
        conn.execute("CREATE OR REPLACE SEQUENCE sq START 1")

    def calls():
        return conn.execute(
            "SELECT last_value FROM duckdb_sequences() WHERE sequence_name='sq'"
        ).fetchone()[0]

    reset()
    expected = conn.execute(q).fetchall(), calls()
    reset()
    df = session.sql(q, dialect="spark", qualify=False)
    statements = [df.sql(optimize=False), df.sql(), df.sql(optimize=True)]
    assert calls() is None
    for sql in statements:
        assert sql.lower().count("nextval(") == 2
        reset()
        assert (conn.execute(sql).fetchall(), calls()) == expected
    reset()
    assert (df.collect(), calls()) == expected


def test_nested_size(session):
    session._conn.execute("CREATE TABLE u AS SELECT 3 AS x, 1 AS y, 1 AS z, 1 AS w")
    q = "SELECT * FROM u PIVOT(MAX(x) FOR y IN (CAST(1 AS FLOAT) AS a))"
    for agg, key, label in [("a", "z", "b"), ("b", "w", "c")]:
        q = f"SELECT * FROM ({q}) p PIVOT(MAX({agg}) FOR {key} IN (CAST(1 AS FLOAT) AS {label}))"
    df = session.sql(q, dialect="spark", qualify=False)
    sql = df.sql(optimize=False)
    assert sql.lower().count('from "u"') == 1
    assert len(sql) < 50000
    assert session._conn.execute(sql).fetchall() == [(3,)]


def test_decimal_template(session, monkeypatch):
    q = "SELECT * FROM t PIVOT(MAX(x) FOR y IN (CAST('-0.000123456789123' AS DOUBLE) AS a))"
    data = "SELECT * FROM (VALUES (3, CAST('-0.000123456789123' AS DECIMAL(18,15))), (7, CAST('-0.00012345679' AS DECIMAL(18,15)))) v(x,y)"
    with decimal.localcontext() as ctx:
        ctx.prec = 4
        ctx.clear_flags()
        before = repr(ctx)
        monkeypatch.setitem(decimal.DefaultContext.traps, decimal.Inexact, True)
        monkeypatch.setattr(decimal.DefaultContext, "Emax", 10)
        monkeypatch.setattr(decimal.DefaultContext, "Emin", -10)
        for run in _query(session, q, data):
            assert run() == [(3,)]
        assert repr(ctx) == before


@pytest.mark.parametrize("qualify", [False, True])
def test_spark_scientific_names(session, qualify):
    session._conn.execute(
        "CREATE TABLE t AS SELECT * FROM (VALUES (4,'1.0E-4'),(5,'1.0E-5'),(6,'1.4E-45'),(8,'3.4028235E38'),(9,'1.2345679E8'),(10,'1.0E23')) v(x,y)"
    )
    session.catalog.add_table("t", session.catalog.get_columns("t"))
    q = "SELECT * FROM t PIVOT(MAX(x) FOR y IN (CAST(0.0001 AS FLOAT),CAST(1e-5 AS FLOAT),CAST(1.4e-45 AS FLOAT),CAST(3.4028235e38 AS FLOAT),CAST(123456789 AS FLOAT),CAST(1e23 AS DOUBLE)))"
    df = session.sql(q, dialect="spark", qualify=qualify)
    names = ["1.0E-4", "1.0E-5", "1.4E-45", "3.4028235E38", "1.2345679E8", "1.0E23"]
    assert df.collect()[0].__fields__ == names
    if qualify:
        for optimize in (False, True):
            sql = df.sql(dialect="spark", optimize=optimize)
            for name in names:
                assert f"`{name}`" in sql
                assert f"`{name.lower()}`" not in sql
    for sql in (df.sql(optimize=False), df.sql(), df.sql(optimize=True)):
        cur = session._conn.execute(sql)
        assert cur.fetchall() == [(4, 5, 6, 8, 9, 10)]
        assert [c[0] for c in cur.description] == names


@pytest.mark.parametrize(
    "label,expected",
    [
        ("COALESCE(CAST('-0.0' AS FLOAT), CAST('0.0' AS FLOAT))", 3),
        ("COALESCE(CAST('-0.0' AS DOUBLE), CAST('0.0' AS DOUBLE))", 3),
        ("CAST('-0.0' AS FLOAT) * -1", 7),
        ("CAST(0.0 AS FLOAT) * -1", 3),
    ],
)
def test_signed_zero_expressions(session, label, expected):
    q = f"SELECT * FROM t PIVOT(MAX(x) FOR y IN ({label} AS a))"
    for run in _query(session, q, "SELECT * FROM (VALUES (3,'-0.0'),(7,'0.0')) v(x,y)"):
        assert run() == [(expected,)]


@pytest.mark.parametrize("cast", ["CAST", "TRY_CAST"])
@pytest.mark.parametrize("extra", ["", ", COUNT(x) AS c"])
@pytest.mark.parametrize(
    "key,label",
    [
        ("TRUE", "CAST(0.0001 AS FLOAT)"),
        ("'1.2345679E8'", "CAST(123456789 AS FLOAT)"),
        ("'1.0E23'", "CAST(1e23 AS DOUBLE)"),
    ],
)
def test_pivot_cast_truncates_after_matching(session, cast, extra, key, label):
    session._conn.execute(
        f"CREATE TABLE t AS SELECT * FROM (VALUES (1,3.9,{key}),(2,-7.9,{key})) v(g,x,y)"
    )
    session.catalog.add_table("t", session.catalog.get_columns("t"))
    df = session.sql(
        f"SELECT * FROM t PIVOT ({cast}(MAX(x) AS INT) AS m{extra} FOR y IN ({label} AS a)) ORDER BY g",
        dialect="spark",
        qualify=False,
    )
    expected = [(1, 3, 1), (2, -7, 1)] if extra else [(1, 3), (2, -7)]
    names = ["g", "a_m", "a_c"] if extra else ["g", "a"]
    rows = df.collect()
    assert rows == expected
    assert rows[0].__fields__ == names
    for sql in [df.sql(optimize=False), df.sql(), df.sql(optimize=True)]:
        cur = session._conn.execute(sql)
        assert cur.fetchall() == expected
        assert [col[0] for col in cur.description] == names


@pytest.mark.parametrize("typed", ["", "TIMESTAMP "])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("seconds", ["1", "1.0"])
def test_mixed_timestamp_labels(session, typed, reverse, seconds):
    data = """SELECT * FROM (VALUES
        (9,TIMESTAMP '2001-01-01 00:00:00'), (19,TIMESTAMP '1970-01-01 00:00:01'),
        (3,TIMESTAMP '1970-01-01 00:00:00.000099'), (7,TIMESTAMP '1970-01-01 00:00:00.000100'),
        (13,TIMESTAMP '1969-12-31 23:59:59.999901'), (17,TIMESTAMP '1969-12-31 23:59:59.999900'),
        (11,NULL)) v(x,y)"""
    labels = [
        (f"{typed}'2001-01-01 00:00:00' AS a", 9),
        (f"{seconds} AS b", 19),
        ("CAST(0.0001 AS FLOAT) AS f", 3),
        ("CAST(0.0001 AS DOUBLE) AS d", 7),
        ("CAST(-0.0001 AS FLOAT) AS nf", 13),
        ("CAST(-0.0001 AS DOUBLE) AS nd", 17),
        ("NULL AS n", 11),
    ]
    if reverse:
        labels.reverse()
    query = f"SELECT * FROM t PIVOT(MAX(x) FOR y IN ({','.join(label for label, _ in labels)}))"
    for run in _query(session, query, data):
        assert run() == [tuple(value for _, value in labels)]


@pytest.mark.parametrize("label", ["'oops' AS a,1.0 AS b", "1 AS b,'2001-02-29' AS a"])
def test_invalid_timestamp_label(session, label):
    query = f"SELECT * FROM t PIVOT(MAX(x) FOR y IN ({label})) LIMIT 0"
    for run in _query(session, query, "SELECT 1 x, TIMESTAMP '2000-01-01 00:00:00' y"):
        with pytest.raises(duckdb.BinderException, match="(?i)cast_invalid_input"):
            run()


@pytest.mark.parametrize("expr", ["MAX(x)", "MAX(x)+0"])
@pytest.mark.parametrize(
    "tail,expected",
    [
        ("WHERE g=2", [(2, 7)]),
        ("WHERE g IN (2,3)", [(2, 7)]),
        ("WHERE 2=g", [(2, 7)]),
        ("WHERE (g=2 OR g=3) AND a>0", [(2, 7)]),
        ("WHERE g BETWEEN 2 AND 3", [(2, 7)]),
        ("WHERE NOT (g=1)", [(2, 7)]),
        ("WHERE a>0 AND (g=2)", [(2, 7)]),
        ("WHERE g=1", None),
        ("WHERE a=7", None),
        ("WHERE a=7 OR g=2", None),
        ("WHERE FALSE", []),
        ("LIMIT 0", []),
    ],
)
def test_pivot_group_predicates(session, expr, tail, expected):
    query = (
        f"SELECT g,a FROM t PIVOT(CAST({expr} AS TINYINT) AS n FOR y IN (0.0 AS b, 1 AS a)) {tail}"
    )
    data = "SELECT * FROM (VALUES (128,0,1),(4,1,1),(1,0,2),(7,1,2)) v(x,y,g)"
    for run in _query(session, query, data):
        if expected is None:
            with pytest.raises(duckdb.ConversionException, match="(?i)range|cast"):
                run()
        else:
            assert run() == expected


@pytest.mark.parametrize(
    "agg,key,projection,expected",
    [
        ("CAST(MAX(x)+0 AS TINYINT) AS n", "y", "a", None),
        ("CAST(MAX(x)+0 AS TINYINT)", "y", "a", None),
        ("CAST(MAX(x) AS TINYINT)", "(y)", "a", None),
        ("CAST(MAX(x+0) AS TINYINT)", "y", "a", None),
        ("CAST(MAX(x) FILTER(WHERE x>0) AS TINYINT)", "y", "a", None),
        ("CAST(MAX(x) FILTER(WHERE x<100) AS TINYINT)", "y", "a", [(4,)]),
        ("CAST(MAX(x)+0 AS TINYINT) AS n,COUNT(x) AS c", "y", "a_n", None),
        ("CAST(MAX(x) AS TINYINT) AS n,COUNT(*) AS c", "y", "a_c", [(1,)]),
        ("CAST(MAX(x)+0 AS TINYINT) AS n,MAX(CAST(x AS STRING)) AS v", "y", "a_n", [(4,)]),
        ("TRY_CAST(MAX(x)+0 AS TINYINT)", "y", "a", [(4,)]),
        ("CAST(MAX(x)+0 AS TINYINT)", "y", "COUNT(*)", [(1,)]),
    ],
)
def test_composed_pivot_overflow(session, agg, key, projection, expected):
    query = f"SELECT {projection} FROM t PIVOT({agg} FOR {key} IN (1.0 AS a))"
    for run in _query(session, query, "SELECT * FROM (VALUES (128,0),(4,1)) v(x,y)"):
        if expected is None:
            with pytest.raises(duckdb.ConversionException, match="(?i)range|cast"):
                run()
        else:
            assert run() == expected


@pytest.mark.parametrize(
    "value,typ,expected",
    [
        (2**63, "DOUBLE", 3),
        (2**63, "FLOAT", 3),
        (-(2**63), "DOUBLE", 4),
        (2**63 - 1024, "DOUBLE", 7),
        (2**63 + 2048, "DOUBLE", None),
        (-(2**63) - 2048, "DOUBLE", None),
        (2**63, "DECIMAL(20,0)", None),
        (2**63 - 1, "DECIMAL(20,0)", 3),
    ],
)
def test_pivot_bigint_conversion(session, value, typ, expected):
    data = """SELECT * FROM (VALUES (3, CAST(9223372036854775807 AS BIGINT)),
        (4, CAST(-9223372036854775808 AS BIGINT)), (7, CAST(9223372036854774784 AS BIGINT)),
        (9,1)) v(x,y)"""
    query = f"SELECT * FROM t PIVOT(MAX(x) FOR y IN (CAST({value} AS {typ}) AS a))"
    for run in _query(session, query, data):
        if expected is None:
            with pytest.raises(duckdb.BinderException, match="(?i)cast_overflow"):
                run()
        else:
            assert run() == [(expected,)]


@pytest.mark.parametrize("runtime", [True, False])
def test_pivot_error_phase_and_transaction(session, runtime):
    # Invalid labels fail in the binder. A cast of a grouped value fails only
    # during execution. The floor engine lets a binder error commit prior writes.
    agg, label = "MAX(x)", "CAST(123456789 AS FLOAT)"
    data = "SELECT 3 x,1::DECIMAL(8,2) y"
    if runtime:
        agg, label = "CAST(MAX(x)+0 AS TINYINT)", "1.0"
        data = "SELECT * FROM (VALUES (128,0),(4,1)) v(x,y)"
    conn = session._conn
    conn.execute("CREATE TABLE t AS " + data)
    session.catalog.add_table("t", session.catalog.get_columns("t"))
    sql = session.sql(
        f"SELECT a FROM t PIVOT({agg} FOR y IN ({label} AS a))", dialect="spark", qualify=False
    ).sql(optimize=False)
    error = duckdb.ConversionException if runtime else duckdb.BinderException
    for prefix in ("PREPARE probe AS ", "DESCRIBE "):
        if runtime:
            conn.execute(prefix + sql)
        else:
            with pytest.raises(error, match="(?i)numeric_value_out_of_range"):
                conn.execute(prefix + sql)
    conn.execute("CREATE TABLE marker(i INTEGER)")
    conn.execute("BEGIN")
    conn.execute("INSERT INTO marker VALUES (1)")
    with pytest.raises(error):
        conn.execute(sql)
    if duckdb.__version__ in ("1.2.0", "2.0.1"):
        survives = not runtime and duckdb.__version__ == "1.2.0"
        if survives:
            assert conn.execute("SELECT * FROM marker").fetchall() == [(1,)]
        else:
            with pytest.raises(duckdb.TransactionException):
                conn.execute("SELECT * FROM marker")
        conn.execute("COMMIT")
        assert conn.execute("SELECT * FROM marker").fetchall() == ([(1,)] if survives else [])
    else:
        conn.execute("ROLLBACK")


@pytest.mark.parametrize("key", ["DECIMAL(4,1)", "FLOAT", "DOUBLE", "INT", "BOOLEAN"])
def test_invalid_mixed_text_label(session, key):
    query = "SELECT * FROM t PIVOT(MAX(x) FOR y IN ('oops' AS a, 1.0 AS b))"
    for run in _query(session, query, f"SELECT 3 x,CAST(1 AS {key}) y"):
        with pytest.raises(duckdb.BinderException, match="(?i)cast_invalid_input"):
            run()


@pytest.mark.parametrize("projection,calls", [("a,b", 3), ("COUNT(*)", None)])
def test_composed_aggregate_evaluated_once(session, projection, calls):
    conn = session._conn

    def reset():
        conn.execute("CREATE OR REPLACE SEQUENCE sq START 1")

    def count():
        return conn.execute(
            "SELECT last_value FROM duckdb_sequences() WHERE sequence_name='sq'"
        ).fetchone()[0]

    reset()
    query = f"""SELECT {projection} FROM
        (SELECT 1 AS y,1 AS __sqlframe_value FROM range(3)) t
        PIVOT(CAST(MAX(nextval('sq'))+0 AS TINYINT) FOR y IN (1.0 AS a,2 AS b))"""
    df = session.sql(query, dialect="spark", qualify=False)
    statements = [df.sql(optimize=False), df.sql(), df.sql(optimize=True)]
    assert count() is None
    for sql in [*statements, None]:
        reset()
        result = conn.execute(sql).fetchall() if sql is not None else df.collect()
        assert result == ([(3, None)] if calls else [(1,)])
        assert count() == calls


def _pivot_paths(session, data, query, qualify, columns="x,y"):
    conn = session._conn
    conn.execute(f"CREATE TABLE t AS SELECT * FROM (VALUES {data}) v({columns})")
    session.catalog.add_table("t", session.catalog.get_columns("t"))
    df = session.sql(query, dialect="spark", qualify=qualify)
    rows = df.collect()
    yield list(rows[0].__fields__) if rows else [], list(map(tuple, rows))
    for sql in (df.sql(optimize=False), df.sql(), df.sql(optimize=True)):
        cursor = conn.execute(sql)
        yield [x[0] for x in cursor.description], cursor.fetchall()


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("bad", [128, -129])
@pytest.mark.parametrize(
    "outer",
    [
        "{q} WHERE ABS(g)=2",
        "{q} WHERE g+0=2",
        "SELECT g AS h,a FROM (SELECT * FROM ({q}) p WHERE g IS NOT NULL) v WHERE ABS(g)=2",
        "{q} WHERE (g=2 AND a>0) OR (g=2 AND a=0)",
        "{q} WHERE g IN (SELECT 2)",
        "SELECT * FROM ({q}) p WHERE ABS(p.g)=2",
        "WITH p AS ({q}) SELECT * FROM p WHERE g=2",
        "SELECT * FROM (SELECT g AS h,a FROM ({q}) p) r WHERE ABS(h)=2",
        "SELECT p.g,p.a FROM ({q}) p JOIN (SELECT 2 AS g) d ON p.g=d.g",
        "{q} WHERE g=1 AND a=999",
    ],
)
def test_grouped_cast_filter(session, bad, outer, qualify):
    q = "SELECT g,a FROM t PIVOT(CAST(MAX(x)+0 AS TINYINT) FOR y IN (0.0 AS b,1 AS a))"
    query = outer.format(q=q)
    data = f"({bad},0,1),(4,1,1),(1,0,2),(7,1,2)"
    for _, rows in _pivot_paths(session, data, query, qualify, "x,y,g"):
        assert rows == ([] if "999" in outer else [(2, 7)])


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize(
    "outer,labels,names,expected",
    [
        (
            "SELECT * FROM {p}",
            "{t},{f},{d}",
            ["2001-01-01 00:00:00", "1.0E-4", "1.0E-4"],
            (9, 3, 7),
        ),
        ("SELECT * FROM (SELECT * FROM {p}) s", "{d},{f}", ["1.0E-4", "1.0E-4"], (7, 3)),
        (
            "WITH r AS (SELECT * FROM {p}) SELECT * FROM r",
            "{t},{f},{d}",
            ["2001-01-01 00:00:00", "1.0E-4", "1.0E-4"],
            (9, 3, 7),
        ),
        ("SELECT `1.0E-4_1` FROM {p}", "{f},{d},{t} AS `1.0E-4_1`", ["1.0E-4_1"], (9,)),
        ("SELECT `1.0E-4_1` FROM {p}", "{t} AS `1.0E-4_1`,{d},{f}", ["1.0E-4_1"], (9,)),
        (
            "SELECT * FROM {p}",
            "{f} AS Foo,{d} AS FOO,{t} AS foo_1",
            ["Foo", "FOO", "foo_1"],
            (3, 7, 9),
        ),
        ("SELECT d,f FROM {p}", "{f} AS f,{d} AS d", ["d", "f"], (7, 3)),
    ],
)
def test_positional_pivot_outputs(session, outer, labels, names, expected, qualify):
    labels = labels.format(
        f="CAST(0.0001 AS FLOAT)", d="CAST(0.0001 AS DOUBLE)", t="TIMESTAMP '2001-01-01 00:00:00'"
    )
    query = outer.format(p=f"t PIVOT(MAX(x) FOR y IN ({labels}))")
    data = "(3,TIMESTAMP '1970-01-01 00:00:00.000099'),(7,TIMESTAMP '1970-01-01 00:00:00.000100'),(9,TIMESTAMP '2001-01-01 00:00:00')"
    for cols, rows in _pivot_paths(session, data, query, qualify):
        assert rows == [expected]
        assert cols == names


@pytest.mark.parametrize("qualify", [False, True])
def test_ambiguous_pivot_reference(session, qualify):
    query = "SELECT `1.0E-4` FROM t PIVOT(MAX(x) FOR y IN (CAST(0.0001 AS FLOAT),CAST(0.0001 AS DOUBLE)))"
    with pytest.raises(duckdb.BinderException, match="(?i)ambiguous"):
        list(_pivot_paths(session, "(3,TIMESTAMP '1970-01-01 00:00:00.000099')", query, qualify))


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("key", ["TIMESTAMP", "VARCHAR"])
@pytest.mark.parametrize(
    "timestamp,expected",
    [
        ("2001-01-01 01:00:00+01", 3),
        ("2001-01-01 00:00:00 GMT", 3),
        ("2001-01-01 01:30:00+01:30", 3),
        ("2001-01-01 00", 3),
        ("2000-12-31 19:00:00 America/New_York", 3),
        ("2001-02-29 00:00:00", 7),
        ("2001-01-01 00:00:00 NoSuch/Zone", 7),
    ],
)
def test_pivot_timestamp_zone(session, qualify, key, timestamp, expected):
    query = f"SELECT * FROM t PIVOT(MAX(x) FOR y IN (TRY_CAST('{timestamp}' AS TIMESTAMP) AS a))"
    data = f"(3,CAST('2001-01-01 00:00:00' AS {key})), (7,NULL)"
    for cols, rows in _pivot_paths(session, data, query, qualify):
        assert rows == [(expected,)]
        assert cols == ["a"]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize(
    "select,expected",
    [
        ("*", (55, 3, 7)),
        ("`1.0E-4_1`", (55,)),
    ],
)
def test_pivot_duplicate_group_name(session, qualify, select, expected):
    data = "(3,TIMESTAMP '1970-01-01 00:00:00.000099'),(7,TIMESTAMP '1970-01-01 00:00:00.000100')"
    query = f"SELECT {select} FROM (SELECT x,y,55 AS `1.0E-4_1` FROM t) z PIVOT(MAX(x) FOR y IN (CAST(0.0001 AS FLOAT),CAST(0.0001 AS DOUBLE)))"
    for cols, rows in _pivot_paths(session, data, query, qualify):
        assert rows == [expected]
        assert cols == ["1.0E-4_1", "1.0E-4", "1.0E-4"][: len(expected)]


@pytest.mark.parametrize(
    "label,expected",
    [
        ("TRY_CAST('2001-01-01 00:00:00.000099999Z' AS TIMESTAMP)", 3),
        ("'2001-01-01 01:00:00.000099+01'", 3),
        ("'2001-01-01 00:00:00.000099 GMT'", 3),
        ("TRY_CAST('2001-01-01 01:00:00.000099+01:00' AS TIMESTAMP)", 3),
        ("TRY_CAST('0000-01-01' AS TIMESTAMP)", None),
        ("TRY_CAST('not a timestamp' AS TIMESTAMP)", 7),
        ("TRY_CAST(NULL AS TIMESTAMP)", 7),
    ],
)
def test_mixed_utc_and_null_buckets(session, label, expected):
    data = "(3,TIMESTAMP '2001-01-01 00:00:00.000099'),(7,NULL),(9,TIMESTAMP '1970-01-01 00:00:01')"
    query = f"SELECT * FROM t PIVOT(MAX(x) FOR y IN ({label} AS a,1.0 AS b))"
    for _, rows in _pivot_paths(session, data, query, False):
        assert rows == [(expected, 9)]


@pytest.mark.parametrize("tail", ["", " LIMIT 0"])
@pytest.mark.parametrize("qualify", [False, True])
def test_invalid_typed_pivot_timestamp(session, tail, qualify):
    conn = session._conn
    conn.execute("CREATE TABLE t AS SELECT 1 x, TIMESTAMP '2001-01-01 00:00:00' y")
    session.catalog.add_table("t", session.catalog.get_columns("t"))
    query = f"SELECT * FROM t PIVOT(MAX(x) FOR y IN (CAST('2001-02-29' AS TIMESTAMP) AS a)){tail}"
    df = session.sql(query, dialect="spark", qualify=qualify)
    for sql in (df.sql(optimize=False), df.sql(), df.sql(optimize=True)):
        for command in ["PREPARE p AS ", "DESCRIBE ", ""]:
            with pytest.raises(duckdb.BinderException, match="(?i)cast_invalid_input"):
                conn.execute(command + sql)


def test_group_filter_volatile_once(session):
    conn = session._conn
    conn.execute("CREATE SEQUENCE sq")
    conn.execute(
        "CREATE TABLE t AS SELECT * FROM (VALUES (1,0,1),(4,1,1),(2,0,2),(7,1,2)) v(x,y,g)"
    )
    session.catalog.add_table("t", session.catalog.get_columns("t"))
    query = "SELECT g,a FROM t PIVOT(CAST(MAX(x)+0 AS TINYINT) FOR y IN (0.0 AS b,1 AS a)) WHERE ABS(g)>0 AND nextval('sq')>0"
    df = session.sql(query, dialect="spark", qualify=False)
    for sql in (df.sql(optimize=False), df.sql(), df.sql(optimize=True)):
        assert conn.execute(
            "SELECT last_value FROM duckdb_sequences() WHERE sequence_name='sq'"
        ).fetchone() == (None,)
        assert sorted(conn.execute(sql).fetchall()) == [(1, 4), (2, 7)]
        assert conn.execute("SELECT currval('sq')").fetchone() == (2,)
        conn.execute("CREATE OR REPLACE SEQUENCE sq")


@pytest.mark.parametrize("bad", [128, -129])
@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize(
    "predicate",
    [
        "(ABS(g)=2 AND a=7) OR (g=2 AND a IS NULL)",
        "ABS(g)=2 OR a<0",
        "g=1 AND a=7",
    ],
)
def test_pivot_result_filter_consumes_strict_cast(session, bad, qualify, predicate):
    conn = session._conn
    conn.execute(
        f"CREATE TABLE t AS SELECT * FROM (VALUES ({bad},0,1),(4,1,1),(1,0,2),(7,1,2)) v(x,y,g)"
    )
    session.catalog.add_table("t", session.catalog.get_columns("t"))
    query = f"SELECT g,a FROM t PIVOT(CAST(MAX(x)+0 AS TINYINT) FOR y IN (0.0 AS b,1 AS a)) WHERE {predicate}"
    df = session.sql(query, dialect="spark", qualify=qualify)
    with pytest.raises(duckdb.ConversionException, match="(?i)(out of range|overflow)"):
        df.collect()
    for sql in (df.sql(optimize=False), df.sql(), df.sql(optimize=True)):
        with pytest.raises(duckdb.ConversionException, match="(?i)(out of range|overflow)"):
            conn.execute(sql).fetchall()


def test_pivot_missing_zone_database_does_not_guess_null(session, monkeypatch):
    from zoneinfo import ZoneInfoNotFoundError

    from sqlframe.base import transforms
    from sqlframe.base.exceptions import UnsupportedOperationError

    def unavailable(name):
        raise ZoneInfoNotFoundError(name)

    monkeypatch.setattr(transforms, "ZoneInfo", unavailable)
    monkeypatch.setattr(transforms, "_zone_regions", lambda: frozenset())
    query = "SELECT * FROM t PIVOT(MAX(x) FOR y IN (TRY_CAST('2001-01-01 00:00:00 Europe/London' AS TIMESTAMP) AS a))"
    with pytest.raises(UnsupportedOperationError, match="timestamp label"):
        list(_pivot_paths(session, "(3,TIMESTAMP '2001-01-01 00:00:00'),(7,NULL)", query, False))


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize(
    "agg,label,names,expected",
    [
        ("MAX(x)", "UPPER", ["1.0E-4", "UPPER"], (3, 7)),
        ("MAX(x) AS M,COUNT(x) AS N", "u", ["1.0E-4_M", "1.0E-4_N", "u_M", "u_N"], (3, 1, 7, 1)),
    ],
)
def test_pivot_alias_spelling(session, qualify, agg, label, names, expected):
    data = "(3,'1.0E-4'),(7,'keep')"
    query = f"SELECT * FROM t PIVOT({agg} FOR y IN (CAST(0.0001 AS FLOAT), 'keep' AS {label}))"
    for cols, rows in _pivot_paths(session, data, query, qualify):
        assert rows == [expected]
        assert cols == names


@pytest.mark.parametrize("qualify", [False, True])
def test_integer_label_group_filter(session, qualify):
    query = "SELECT g,a FROM t PIVOT(CAST(MAX(x)+0 AS TINYINT) FOR y IN (1 AS a)) WHERE ABS(g)=2"
    for _, rows in _pivot_paths(session, "(128,0,1),(7,1,2)", query, qualify, "x,y,g"):
        assert rows == [(2, 7)]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize(
    "offset,expected",
    [
        (" utc", 7),
        ("+019", 7),
        ("-019", 7),
        ("+130", 7),
        ("+0100:00", 7),
        ("+01:0000", 7),
        ("+", 7),
        ("-01:00:0", 7),
        ("+00:19", 3),
        ("+01:0", 11),
        ("+0:0", 13),
        ("+010000", 11),
        ("-01:00:01", 17),
        (" GMT+1:00", 11),
    ],
)
def test_pivot_offset_token(session, qualify, offset, expected):
    data = (
        "(3,TIMESTAMP '2000-12-31 23:41:00'),(7,NULL),"
        "(11,TIMESTAMP '2000-12-31 23:00:00'),(13,TIMESTAMP '2001-01-01 00:00:00'),"
        "(17,TIMESTAMP '2001-01-01 01:00:01')"
    )
    query = f"SELECT * FROM t PIVOT(MAX(x) FOR y IN (TRY_CAST('2001-01-01 00:00:00{offset}' AS TIMESTAMP) AS a))"
    for names, rows in _pivot_paths(session, data, query, qualify):
        assert (names, rows) == (["a"], [(expected,)])


@pytest.mark.parametrize("offset", ["+019", "-130", "+0100:00", "-01:0000", "+"])
@pytest.mark.parametrize("empty,tail", [(False, ""), (True, ""), (False, " LIMIT 0")])
def test_pivot_strict_offsets_bind_before_scan(session, offset, empty, tail):
    conn = session._conn
    conn.execute(
        "CREATE TABLE t AS SELECT 3 x, TIMESTAMP '2000-12-31 23:41:00' y"
        + (" WHERE FALSE" if empty else "")
    )
    session.catalog.add_table("t", session.catalog.get_columns("t"))
    query = f"SELECT * FROM t PIVOT(MAX(x) FOR y IN (CAST('2001-01-01 00:00:00{offset}' AS TIMESTAMP) AS a)){tail}"
    frame = session.sql(query, dialect="spark", qualify=True)
    for sql in (frame.sql(optimize=False), frame.sql(), frame.sql(optimize=True)):
        for command in ("PREPARE p AS ", "DESCRIBE ", ""):
            with pytest.raises(duckdb.BinderException, match="(?i)cast_invalid_input"):
                conn.execute(command + sql)


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("reversed_join", [False, True])
@pytest.mark.parametrize("field", ["a", "p.a", "s.a"])
def test_pivot_join_binding(session, qualify, reversed_join, field):
    left = "(SELECT 42 AS a) s"
    right = "(SELECT * FROM t PIVOT(MAX(x) FOR y IN (1.0 AS a,2.0 AS a))) p"
    if reversed_join:
        left, right = right, left
    query = f"SELECT {field} FROM {left} CROSS JOIN {right}"
    conn = session._conn
    conn.execute("CREATE TABLE t AS SELECT * FROM (VALUES (3,1),(7,2)) v(x,y)")
    session.catalog.add_table("t", session.catalog.get_columns("t"))
    frame = session.sql(query, dialect="spark", qualify=qualify)
    for sql in (frame.sql(optimize=False), frame.sql(), frame.sql(optimize=True)):
        if field == "s.a":
            assert conn.execute(sql).fetchall() == [(42,)]
        else:
            with pytest.raises(duckdb.BinderException, match="(?i)ambiguous"):
                conn.execute(sql)


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("x", [3, 128, -129])
@pytest.mark.parametrize(
    "wrapper,safe",
    [
        ("{p} ORDER BY g LIMIT 1", []),
        ("{p} ORDER BY g OFFSET 1", [(2, 7)]),
        ("SELECT j.*,ROW_NUMBER() OVER(ORDER BY g) AS rn FROM ({p}) j", [(2, 7, 2)]),
    ],
)
def test_pivot_scope_barrier(session, qualify, x, wrapper, safe):
    p = "SELECT g,a FROM t PIVOT(CAST(MAX(x)+0 AS TINYINT) FOR y IN (0.0 AS b,1 AS a))"
    query = f"SELECT * FROM ({wrapper.format(p=p)}) q WHERE ABS(g)=2"
    conn = session._conn
    conn.execute(
        f"CREATE TABLE t AS SELECT * FROM (VALUES ({x},0,1),(4,1,1),(1,0,2),(7,1,2)) v(x,y,g)"
    )
    session.catalog.add_table("t", session.catalog.get_columns("t"))
    frame = session.sql(query, dialect="spark", qualify=qualify)
    for sql in (frame.sql(optimize=False), frame.sql(), frame.sql(optimize=True)):
        if x == 3:
            cursor = conn.execute(sql)
            assert cursor.fetchall() == safe
            if "ROW_NUMBER" in wrapper:
                assert conn.execute("DESCRIBE " + sql).fetchall()[-1][1] == "INTEGER"
        else:
            with pytest.raises(duckdb.ConversionException, match="(?i)(out of range|overflow)"):
                conn.execute(sql).fetchall()


@pytest.mark.parametrize(
    "field",
    [
        "__sqlframe_bucket_0_a",
        "__sqlframe_bucket_0_user",
        "__sqlframe_bucket_23_g",
        "__sqlframe_Bucket_0_a",
    ],
)
@pytest.mark.parametrize("late", [False, True])
def test_pivot_public_group_name(session, field, late):
    conn = session._conn
    create = f"CREATE TABLE t AS SELECT * FROM (VALUES (3,1,42),(7,2,42)) v(x,y,{field})"
    if not late:
        conn.execute(create)
        session.catalog.add_table("t", session.catalog.get_columns("t"))
    query = "SELECT p.* FROM (SELECT * FROM t PIVOT(MAX(x) FOR y IN (1.0 AS a,2.0 AS a))) p"
    frame = session.sql(query, dialect="spark", qualify=False)
    queries = (frame.sql(optimize=False), frame.sql(), frame.sql(optimize=True))
    if late:
        conn.execute(create)
    for sql in queries:
        cursor = conn.execute(sql)
        assert cursor.fetchall() == [(42, 3, 7)]
        assert [col[0] for col in cursor.description] == [field, "a", "a"]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("x", [128, -129])
@pytest.mark.parametrize(
    "where,expected",
    [
        ("(g=2 AND a=7) OR (g=2 AND a IS NULL) OR FALSE", [(2, 7)]),
        ("FALSE OR ((g=2 AND a=7) OR (g=2 AND a IS NULL))", [(2, 7)]),
        ("(g=2 AND a=7) OR (g=2 AND a IS NULL) OR 1=0", [(2, 7)]),
        ("g%2=0", [(2, 7)]),
        ("g%(-2)=0", [(2, 7)]),
        ("NULL OR ((g=2 AND a=7) OR (g=2 AND a IS NULL))", [(2, 7)]),
        ("g=1 AND a=127.99999999999999999", []),
        ("g=1 AND a=CAST(128 AS DOUBLE)", []),
        ("g=1 AND a=128.0", []),
        ("g=1 AND -129.0=a", []),
    ],
)
def test_pivot_group_guards(session, qualify, x, where, expected):
    data = f"({x},0,1),(4,1,1),(1,0,2),(7,1,2)"
    query = f"SELECT g,a FROM t PIVOT(CAST(MAX(x)+0 AS TINYINT) FOR y IN (0.0 AS b,1 AS a)) WHERE {where}"
    for _, rows in _pivot_paths(session, data, query, qualify, "x,y,g"):
        assert rows == expected


@pytest.mark.parametrize("denominator", ["0", "(g-1)"])
def test_pivot_remainder_error_before_strict_bucket(session, denominator):
    data = "(128,0,1),(4,1,1),(1,0,2),(7,1,2)"
    query = f"SELECT g,a FROM t PIVOT(CAST(MAX(x)+0 AS TINYINT) FOR y IN (0.0 AS b,1 AS a)) WHERE g%{denominator}=0"
    for action in _query(session, query, f"SELECT * FROM (VALUES {data}) v(x,y,g)"):
        with pytest.raises(duckdb.InvalidInputException, match="(?i)remainder_by_zero"):
            action()


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("literal", ["127.0", "-128.0"])
def test_pivot_possible_bucket_comparison(session, qualify, literal):
    data = "(128,0,1),(4,1,1),(1,0,2),(7,1,2)"
    query = f"SELECT g,a FROM t PIVOT(CAST(MAX(x)+0 AS TINYINT) FOR y IN (0.0 AS b,1 AS a)) WHERE g=1 AND a={literal}"
    conn = session._conn
    conn.execute(f"CREATE TABLE t AS SELECT * FROM (VALUES {data}) v(x,y,g)")
    session.catalog.add_table("t", session.catalog.get_columns("t"))
    frame = session.sql(query, dialect="spark", qualify=qualify)
    for sql in (frame.sql(optimize=False), frame.sql(), frame.sql(optimize=True)):
        with pytest.raises(duckdb.ConversionException, match="(?i)(out of range|overflow)"):
            conn.execute(sql)


@pytest.mark.parametrize("qualify", [False, True])
def test_pivot_duplicate_cte_readers(session, qualify):
    query = (
        "WITH p AS (SELECT * FROM t PIVOT(MAX(x) FOR y IN (1.0 AS a,2.0 AS a))) "
        "SELECT l.*,r.* FROM p l CROSS JOIN p r"
    )
    for names, rows in _pivot_paths(session, "(3,1),(7,2)", query, qualify):
        assert names == ["a"] * 4
        assert rows == [(3, 7, 3, 7)]


def test_pivot_volatile_group_term_not_copied(session):
    conn = session._conn
    conn.execute("CREATE SEQUENCE sq")
    conn.execute(
        "CREATE TABLE t AS SELECT * FROM (VALUES (1,0,1),(4,1,1),(1,0,2),(7,1,2)) v(x,y,g)"
    )
    session.catalog.add_table("t", session.catalog.get_columns("t"))
    query = (
        "SELECT g,a FROM t PIVOT(CAST(MAX(x)+0 AS TINYINT) FOR y IN (0.0 AS b,1 AS a)) "
        "WHERE g%2=0 AND NEXTVAL('sq')>0"
    )
    frame = session.sql(query, dialect="spark", qualify=False)
    for sql in (frame.sql(optimize=False), frame.sql(), frame.sql(optimize=True)):
        assert conn.execute(
            "SELECT last_value FROM duckdb_sequences() WHERE sequence_name='sq'"
        ).fetchone() == (None,)
        assert conn.execute(sql).fetchall() == [(2, 7)]
        assert conn.execute("SELECT currval('sq')").fetchone() == (1,)
        conn.execute("CREATE OR REPLACE SEQUENCE sq")


@pytest.mark.parametrize(
    "query",
    [
        "SELECT * FROM ({q} ORDER BY g LIMIT 1) p WHERE ABS(g)=3",
        "{q} WHERE (g=2 AND a=7) OR (g=2 AND a IS NULL) OR (g=3 AND a=4)",
    ],
)
def test_pivot_strict_projection_precedes_pruning(session, query):
    q = "SELECT g,a FROM t PIVOT(CAST(MAX(x)+0 AS TINYINT) FOR y IN (0.0 AS b,1 AS a))"
    data = "SELECT * FROM (VALUES (128,0,1),(4,1,1),(1,0,2),(7,1,2)) v(x,y,g)"
    for action in _query(session, query.format(q=q), data):
        with pytest.raises(duckdb.ConversionException, match="(?i)(out of range|overflow)"):
            action()


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize(
    "zone,value",
    [
        ("Factory", 7),
        ("ROC", 7),
        ("factory", 7),
        ("US/Pacific-New", 7),
        ("Europe/Faketown", 7),
        ("Etc/Unknown", 7),
        ("SystemV/EST5", 43),
        ("UTC", 3),
        ("Asia/Taipei", 9),
        ("US/Eastern", 43),
        ("EST", 43),
    ],
)
def test_pivot_zone_catalog(session, qualify, zone, value):
    data = "(3,TIMESTAMP '2001-01-01 00:00:00'),(7,NULL),(9,TIMESTAMP '2000-12-31 16:00:00'),(43,TIMESTAMP '2001-01-01 05:00:00')"
    q = f"SELECT * FROM t PIVOT(MAX(x) FOR y IN (TRY_CAST('2001-01-01 00:00:00 {zone}' AS TIMESTAMP) AS a))"
    for names, rows in _pivot_paths(session, data, q, qualify):
        assert (names, rows) == (["a"], [(value,)])


@pytest.mark.parametrize("zone", ["Factory", "ROC", "Europe/Invalid"])
@pytest.mark.parametrize("empty,tail", [(True, ""), (False, ""), (False, " LIMIT 0")])
def test_pivot_static_invalid_zone(session, zone, empty, tail):
    q = f"SELECT * FROM t PIVOT(MAX(x) FOR y IN (CAST('2001-01-01 00:00:00 {zone}' AS TIMESTAMP) AS a)){tail}"
    data = "SELECT 3 x, TIMESTAMP '2001-01-01 00:00:00' y" + (" WHERE FALSE" if empty else "")
    for action in _query(session, q, data):
        with pytest.raises(duckdb.BinderException, match="(?i)cast_invalid_input"):
            action()


_GROUPS_SQL = "SELECT g,a FROM t PIVOT(CAST(MAX(x)+0 AS TINYINT) FOR y IN (0.0 AS b,1 AS a))"


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("bad", [128, -129])
@pytest.mark.parametrize(
    "predicate",
    [
        "(g=2 AND a=7) OR (g=3 AND a=7)",
        "(a=7 AND g=2) OR (a=7 AND g=3)",
        "(g=2 OR g=3) AND a=7",
        "(g=2 AND a=7) OR (g=2 AND a IS NULL) OR 2<1",
        "CAST(NULL AS BOOLEAN) OR ((g=2 AND a=7) OR (g=2 AND a IS NULL))",
        "(g=2 AND a=7) OR (1<>1)",
        "CAST(g AS BIGINT)=2",
    ],
)
def test_pivot_group_restriction(session, bad, qualify, predicate):
    for names, rows in _pivot_paths(
        session, f"({bad},0,1),(7,1,2)", _GROUPS_SQL + " WHERE " + predicate, qualify, "x,y,g"
    ):
        assert (names, rows) == (["g", "a"], [(2, 7)])


@pytest.mark.parametrize(
    "predicate",
    ["a=999", "a=128", "-129=a", "128.0=a", "a>127", "a=1.5", "a=999 AND g=2", "a=128 OR FALSE"],
)
@pytest.mark.parametrize("qualify", [False, True])
def test_pivot_limit_impossible(session, predicate, qualify):
    conn = session._conn
    conn.execute(
        "CREATE TABLE t AS SELECT * FROM (VALUES (128,0,1),(4,1,1),(1,0,2),(7,1,2)) v(x,y,g)"
    )
    session.catalog.add_table("t", session.catalog.get_columns("t"))
    query = f"SELECT * FROM ({_GROUPS_SQL} ORDER BY g LIMIT 1) p WHERE {predicate}"
    frame = session.sql(query, dialect="spark", qualify=qualify)
    assert frame.collect() == []
    for sql in (frame.sql(optimize=False), frame.sql(), frame.sql(optimize=True)):
        assert conn.execute(sql).fetchall() == []
        assert [i[:2] for i in conn.execute("DESCRIBE " + sql).fetchall()] == [
            ("g", "INTEGER"),
            ("a", "TINYINT"),
        ]


@pytest.mark.parametrize("predicate", ["a=127", "a IS NULL", "g=2", "ABS(g)=2", "a=999 OR g=2"])
def test_pivot_limit_consumed(session, predicate):
    q = f"SELECT * FROM ({_GROUPS_SQL} ORDER BY g LIMIT 1) p WHERE {predicate}"
    for action in _query(
        session, q, "SELECT * FROM (VALUES (128,0,1),(4,1,1),(1,0,2),(7,1,2)) v(x,y,g)"
    ):
        with pytest.raises(duckdb.ConversionException, match="(?i)(out of range|overflow)"):
            action()


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize(
    "query,names",
    [
        ("WITH p(k,n) AS ({q}) SELECT * FROM p WHERE ABS(k)=2", ["k", "n"]),
        (
            "WITH p AS ({q}) SELECT l.g,l.a FROM p l JOIN p r ON l.g=r.g WHERE ABS(l.g)=2",
            ["g", "a"],
        ),
    ],
)
def test_pivot_group_cte(session, query, names, qualify):
    for cols, rows in _pivot_paths(
        session, "(128,0,1),(4,1,1),(1,0,2),(7,1,2)", query.format(q=_GROUPS_SQL), qualify, "x,y,g"
    ):
        assert (cols, rows) == (names, [(2, 7)])


_DUPLICATE_SQL = "SELECT * FROM t PIVOT(MAX(x) FOR y IN (1.0 AS a,2.0 AS a))"


@pytest.mark.parametrize(
    "field",
    [
        "__sqlframe_bucket___sqlframe_bucket_user",
        "__sqlframe_bucket_0_a__sqlframe_bucket_",
        "__sqlframe_bucket_23_g",
    ],
)
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("late", [False, True])
def test_pivot_star_sibling(session, field, reverse, late):
    conn = session._conn
    create = f"CREATE TABLE t AS SELECT * FROM (VALUES (3,1,42),(7,2,99)) v(x,y,{field})"
    if not late:
        conn.execute(create)
        session.catalog.add_table("t", session.catalog.get_columns("t"))
    source = _DUPLICATE_SQL.replace("FROM t", "FROM (SELECT x,y FROM t) src")
    query = f"SELECT {'u.*,p.*' if reverse else 'p.*,u.*'} FROM ({source}) p CROSS JOIN (SELECT * FROM t) u"
    frame = session.sql(query, dialect="spark", qualify=False)
    plans = frame.sql(optimize=False), frame.sql(), frame.sql(optimize=True)
    if late:
        conn.execute(create)
    for sql in plans:
        result = conn.execute(sql)
        names = ["x", "y", field]
        assert [c[0] for c in result.description] == (
            names + ["a", "a"] if reverse else ["a", "a"] + names
        )
        assert sorted(result.fetchall()) == (
            [(3, 1, 42, 3, 7), (7, 2, 99, 3, 7)]
            if reverse
            else [(3, 7, 3, 1, 42), (3, 7, 7, 2, 99)]
        )


@pytest.mark.parametrize("qualify", [False, True])
def test_pivot_correlated_missing(session, qualify):
    conn = session._conn
    conn.execute("CREATE TABLE t AS SELECT * FROM (VALUES (3,1),(7,2)) v(x,y)")
    session.catalog.add_table("t", session.catalog.get_columns("t"))
    q = f"SELECT (SELECT a FROM (SELECT 42 AS b) z) AS c FROM ({_DUPLICATE_SQL}) p CROSS JOIN (SELECT 42 AS a) s"
    frame = session.sql(q, dialect="spark", qualify=qualify)
    for sql in (frame.sql(optimize=False), frame.sql(), frame.sql(optimize=True)):
        with pytest.raises(duckdb.BinderException, match="(?i)unresolved_column"):
            conn.execute(sql)


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize(
    "query,names,data",
    [
        (
            "SELECT 42 AS a FROM t PIVOT(MAX(x) FOR y IN (1.0 AS a,2.0 AS a)) ORDER BY a",
            ["a"],
            (42,),
        ),
        (
            "WITH p(a,b) AS ({q}) SELECT p.a AS l,s.a AS r FROM p CROSS JOIN (SELECT 42 AS a) s",
            ["l", "r"],
            (3, 42),
        ),
        ("WITH p(a,b) AS ({q}) SELECT p.a,p.b FROM p", ["a", "b"], (3, 7)),
        (
            "SELECT (SELECT a FROM (SELECT 12 AS a) z) AS c FROM ({q}) p CROSS JOIN (SELECT 42 AS a) s",
            ["c"],
            (12,),
        ),
        (
            "SELECT (SELECT s.a FROM (SELECT 12 AS b) z) AS c FROM ({q}) p CROSS JOIN (SELECT 42 AS a) s",
            ["c"],
            (42,),
        ),
    ],
)
def test_pivot_scope_precedence(session, query, names, data, qualify):
    for cols, rows in _pivot_paths(session, "(3,1),(7,2)", query.format(q=_DUPLICATE_SQL), qualify):
        assert (cols, rows) == (names, [data])


@pytest.mark.parametrize("bad", [128, -129])
@pytest.mark.parametrize(
    "query",
    [
        "{q} WHERE (g=2 AND a=7) OR (g=3 AND a=4)",
        "WITH p AS ({q}) SELECT l.g,l.a,r.a FROM p l CROSS JOIN p r WHERE ABS(l.g)=2 AND r.g=1",
        "WITH p(k,n) AS ({q}) SELECT l.k,l.n,r.n FROM p l CROSS JOIN p r WHERE l.k=2 AND r.k=1",
        "WITH p AS ({q}) SELECT l.g,l.a FROM p l JOIN p r ON l.g=r.g WHERE ABS(l.g)=1",
    ],
)
def test_pivot_consumed_group(session, bad, query):
    data = f"SELECT * FROM (VALUES ({bad},0,1),(4,1,1),(1,0,2),(7,1,2)) v(x,y,g)"
    for action in _query(session, query.format(q=_GROUPS_SQL), data):
        with pytest.raises(duckdb.ConversionException, match="(?i)(out of range|overflow)"):
            action()


@pytest.mark.parametrize(
    "predicate",
    [
        "CAST(a AS INT)=128",
        "-129=CAST(a AS BIGINT)",
        "CAST(a AS DOUBLE)=1.5",
        "CAST(a AS DECIMAL(5,1))=128.0",
    ],
)
@pytest.mark.parametrize(
    "boundary",
    ["{q} ORDER BY g OFFSET 1", "SELECT p.*,ROW_NUMBER() OVER (ORDER BY g) AS rn FROM ({q}) p"],
)
def test_pivot_widened_bounds(session, boundary, predicate):
    query = f"SELECT * FROM ({boundary.format(q=_GROUPS_SQL)}) r WHERE {predicate}"
    conn = session._conn
    conn.execute(
        "CREATE TABLE t AS SELECT * FROM (VALUES (128,0,1),(4,1,1),(1,0,2),(7,1,2)) v(x,y,g)"
    )
    session.catalog.add_table("t", session.catalog.get_columns("t"))
    df = session.sql(query, dialect="spark", qualify=False)
    assert df.collect() == []
    for sql in (df.sql(optimize=False), df.sql(), df.sql(optimize=True)):
        cursor = conn.execute(sql)
        assert [col[0] for col in cursor.description] == (
            ["g", "a", "rn"] if "ROW_NUMBER" in query else ["g", "a"]
        )
        assert cursor.fetchall() == []


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize(
    "query,names,data",
    [
        (
            "WITH p(a,b) AS ({q}) SELECT p.a,s.a FROM p CROSS JOIN (SELECT 42 AS a) s",
            ["a", "a"],
            (3, 42),
        ),
        (
            "SELECT p.*,s.a AS z FROM ({q}) p CROSS JOIN (SELECT 42 AS a) s ORDER BY z",
            ["a", "a", "z"],
            (3, 7, 42),
        ),
        (
            "SELECT (SELECT s.a FROM (SELECT 12 AS a) s) AS c FROM ({q}) p CROSS JOIN (SELECT 42 AS a) s",
            ["c"],
            (12,),
        ),
    ],
)
def test_pivot_preserve_output_slots(session, query, names, data, qualify):
    for cols, rows in _pivot_paths(session, "(3,1),(7,2)", query.format(q=_DUPLICATE_SQL), qualify):
        assert (cols, rows) == (names, [data])


def test_pivot_unresolved_transition_data(session):
    from sqlframe.base.exceptions import UnsupportedOperationError

    query = "SELECT * FROM t PIVOT(MAX(x) FOR y IN (TRY_CAST('2001-07-01 00:00:00 SystemV/PST8PDT' AS TIMESTAMP) AS a))"
    with pytest.raises(UnsupportedOperationError, match="timestamp label"):
        list(_pivot_paths(session, "(3,TIMESTAMP '2001-07-01 00:00:00'),(7,NULL)", query, False))


@pytest.mark.parametrize("qualify", [False, True])
def test_pivot_shared_right_key(session, qualify):
    q = f"WITH p AS ({_GROUPS_SQL}) SELECT l.g,l.a,r.a FROM p l JOIN p r ON l.g=r.g WHERE ABS(r.g)=2"
    for cols, rows in _pivot_paths(
        session, "(128,0,1),(4,1,1),(1,0,2),(7,1,2)", q, qualify, "x,y,g"
    ):
        assert (cols, rows) == (["g", "a", "a"], [(2, 7, 7)])


@pytest.mark.parametrize("qualify", [False, True])
def test_pivot_sibling_duplicate_names(session, qualify):
    q = f"SELECT p.*,s.* FROM ({_DUPLICATE_SQL}) p CROSS JOIN (SELECT 42 AS z,43 AS z) s"
    for cols, rows in _pivot_paths(session, "(3,1),(7,2)", q, qualify):
        assert (cols, rows) == (["a", "a", "z", "z"], [(3, 7, 42, 43)])


@pytest.mark.parametrize("qualify", [False, True])
def test_pivot_shared_ordinal(session, qualify):
    q = f"WITH p AS ({_DUPLICATE_SQL}) SELECT l.*,r.* FROM p l CROSS JOIN p r ORDER BY 1"
    for cols, rows in _pivot_paths(session, "(3,1),(7,2)", q, qualify):
        assert (cols, rows) == (["a", "a", "a", "a"], [(3, 7, 3, 7)])


@pytest.mark.parametrize("qualify", [False, True])
def test_pivot_ordered_cte_fields(session, qualify):
    q = f"WITH p(k,n) AS ({_GROUPS_SQL} ORDER BY g LIMIT 1) SELECT * FROM p WHERE n=128"
    for cols, rows in _pivot_paths(
        session, "(128,0,1),(4,1,1),(1,0,2),(7,1,2)", q, qualify, "x,y,g"
    ):
        assert rows == []


@pytest.mark.parametrize("qualify", [False, True])
def test_pivot_qualified_missing(session, qualify):
    q = f"SELECT (SELECT z.a FROM (SELECT 1 AS b) z) AS c FROM ({_DUPLICATE_SQL}) p CROSS JOIN (SELECT 42 AS a) s"
    conn = session._conn
    conn.execute("CREATE TABLE t AS SELECT * FROM (VALUES (3,1),(7,2)) v(x,y)")
    session.catalog.add_table("t", session.catalog.get_columns("t"))
    frame = session.sql(q, dialect="spark", qualify=qualify)
    for sql in (frame.sql(optimize=False), frame.sql(), frame.sql(optimize=True)):
        with pytest.raises(
            duckdb.BinderException, match="(?i)(unresolved_column|not found|does not have a column)"
        ):
            conn.execute(sql)


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize(
    "predicate,other", [("CAST(g AS SMALLINT)=2", 1), ("TRY_CAST(g AS SMALLINT)=2", 32768)]
)
def test_pivot_group_signed_cast(session, qualify, predicate, other):
    q = f"{_GROUPS_SQL} WHERE {predicate}"
    for cols, rows in _pivot_paths(
        session, f"(128,0,{other}),(4,1,{other}),(1,0,2),(7,1,2)", q, qualify, "x,y,g"
    ):
        assert (cols, rows) == (["g", "a"], [(2, 7)])


def test_pivot_strict_group_signed_cast(session):
    for action in _query(
        session,
        _GROUPS_SQL + " WHERE CAST(g AS SMALLINT)=2",
        "SELECT * FROM (VALUES (128,0,32768),(4,1,32768),(1,0,2),(7,1,2)) v(x,y,g)",
    ):
        with pytest.raises(duckdb.ConversionException, match="(?i)32768"):
            action()


@pytest.mark.parametrize("bound", ["127.00000000000000001", "CAST(127.0000001 AS FLOAT)"])
def test_pivot_float_promoted_bound(session, bound):
    q = f"SELECT * FROM ({_GROUPS_SQL} ORDER BY g LIMIT 1) r WHERE CAST(a AS FLOAT)={bound}"
    for action in _query(
        session, q, "SELECT * FROM (VALUES (128,0,1),(4,1,1),(1,0,2),(7,1,2)) v(x,y,g)"
    ):
        with pytest.raises(duckdb.ConversionException, match="(?i)(out of range|overflow)"):
            action()


@pytest.mark.parametrize("qualify", [False, True])
def test_pivot_repeated_cte_stars(session, qualify):
    q = f"WITH p AS ({_GROUPS_SQL}) SELECT l.*,r.* FROM p l CROSS JOIN p r ORDER BY 1"
    for cols, rows in _pivot_paths(session, "(3,0,1),(4,1,1),(1,0,2),(7,1,2)", q, qualify, "x,y,g"):
        assert cols == ["g", "a", "g", "a"]
        assert sorted(rows) == [(1, 4, 1, 4), (1, 4, 2, 7), (2, 7, 1, 4), (2, 7, 2, 7)]


@pytest.mark.parametrize("qualify", [False, True])
def test_pivot_inferred_guard_keeps_source_calls(session, qualify):
    conn = session._conn
    conn.execute(
        "CREATE TABLE t AS SELECT * FROM (VALUES (1,0,1),(4,1,1),(1,0,2),(7,1,2)) v(x,y,g)"
    )
    session.catalog.add_table("t", session.catalog.get_columns("t"))
    q = (
        _GROUPS_SQL.replace("FROM t", "FROM (SELECT x,y,g FROM t WHERE NEXTVAL('src')>0) u")
        + " WHERE (g=2 AND a=7) OR (g=3 AND a=7)"
    )
    # Compare against this engine's own plan. The two supported
    # DuckDB versions push down the grouping filter differently.
    probe = "SELECT last_value FROM duckdb_sequences() WHERE sequence_name='src'"
    conn.execute("CREATE OR REPLACE SEQUENCE src START 1")
    assert conn.execute(q).fetchall() == [(2, 7)]
    calls = conn.execute(probe).fetchone()
    for opts in [None, {}, {"optimize": True}, {"optimize": False}]:
        conn.execute("CREATE OR REPLACE SEQUENCE src START 1")
        frame = session.sql(q, dialect="spark", qualify=qualify)
        statement = frame.sql(**opts) if opts is not None else None
        assert conn.execute(probe).fetchone() == (None,)
        assert (
            conn.execute(statement).fetchall() if statement else list(map(tuple, frame.collect()))
        ) == [(2, 7)]
        assert conn.execute(probe).fetchone() == calls


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize("second", ["b", "B"])
def test_pivot_cte_name_multiplicity(session, qualify, second):
    conn = session._conn
    conn.execute("CREATE TABLE t AS SELECT * FROM (VALUES (3,1),(7,2)) t(x,y)")
    session.catalog.add_table("t", session.catalog.get_columns("t"))
    prefix = f"WITH u(b,{second}) AS ({_DUPLICATE_SQL}) "
    for suffix in ("SELECT b FROM u", "SELECT l.b FROM u l CROSS JOIN u r"):
        frame = session.sql(prefix + suffix, dialect="spark", qualify=qualify)
        with pytest.raises(duckdb.BinderException, match="(?i)ambiguous"):
            frame.collect()
        for sql in [frame.sql(optimize=False), frame.sql(), frame.sql(optimize=True)]:
            with pytest.raises(duckdb.BinderException, match="(?i)ambiguous"):
                conn.execute(sql)
    frame = session.sql(prefix + "SELECT * FROM u", dialect="spark", qualify=qualify)
    (row,) = frame.collect()
    assert tuple(row) == (3, 7)
    assert list(row.__fields__) == ["b", second]
    for sql in [frame.sql(optimize=False), frame.sql(), frame.sql(optimize=True)]:
        cursor = conn.execute(sql)
        assert [col[0] for col in cursor.description] == ["b", second]
        assert cursor.fetchall() == [(3, 7)]


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize(
    "query,names,values",
    [
        ("SELECT s.z AS a FROM ({q}) p CROSS JOIN (SELECT 42 AS z) s ORDER BY a+0", ["a"], (42,)),
        (
            "SELECT p.*,s.*,s.* FROM ({q}) p CROSS JOIN (SELECT 11 AS z,12 AS z) s",
            ["a", "a", "z", "z", "z", "z"],
            (3, 7, 11, 12, 11, 12),
        ),
        (
            "SELECT p.*,s.* FROM ({q}) p CROSS JOIN (SELECT 42 AS a,43 AS a) s ORDER BY 1",
            ["a"] * 4,
            (3, 7, 42, 43),
        ),
        (
            "WITH u(b,c) AS ({q}) SELECT l.b,r.c FROM u l CROSS JOIN u r ORDER BY l.b",
            ["b", "c"],
            (3, 7),
        ),
    ],
)
def test_pivot_projection(session, qualify, query, names, values):
    for fields, rows in _pivot_paths(
        session, "(3,1),(7,2)", query.format(q=_DUPLICATE_SQL), qualify
    ):
        assert (fields, rows) == (names, [values])


@pytest.mark.parametrize("field", ["__sqlframe_bucket_s23_real", "__sqlframe_bucket_s0_X"])
@pytest.mark.parametrize("reverse", [False, True])
def test_pivot_late_wrapped_star(session, field, reverse):
    pivot = _DUPLICATE_SQL.replace("FROM t", "FROM (SELECT x,y FROM t) d")
    stars = "p.*,u.*" if reverse else "u.*,p.*"
    q = f"SELECT z.* FROM (SELECT {stars} FROM ({pivot}) p CROSS JOIN t u) z"
    df = session.sql(q, dialect="spark", qualify=False)
    conn = session._conn
    statements = [df.sql(optimize=False), df.sql(), df.sql(optimize=True)]
    conn.execute(f"CREATE TABLE t AS SELECT * FROM (VALUES (3,1,42),(7,2,91)) t(x,y,{field})")
    names = ["x", "y", field]
    rows = [(3, 1, 42), (7, 2, 91)]
    names = ["a", "a"] + names if reverse else names + ["a", "a"]
    expected = [(3, 7) + row if reverse else row + (3, 7) for row in rows]
    assert statements == [df.sql(optimize=False), df.sql(), df.sql(optimize=True)]
    got = df.collect()
    assert list(got[0].__fields__) == names
    assert sorted(map(tuple, got)) == expected
    for sql in statements:
        cursor = conn.execute(sql)
        assert [col[0] for col in cursor.description] == names
        assert sorted(cursor.fetchall()) == expected


@pytest.mark.parametrize("inner", ["SELECT a FROM t", "SELECT a FROM (SELECT * FROM t) i LIMIT 1"])
@pytest.mark.parametrize("local", [False, True])
def test_pivot_open_correlation(session, inner, local):
    q = f"SELECT ({inner}) AS c FROM ({_DUPLICATE_SQL}) p CROSS JOIN (SELECT 42 AS a) s"
    for action in _query(
        session, q, "SELECT 3 AS x,1 AS y" + (",5 AS a" if local else ""), late=True
    ):
        if local:
            assert list(map(tuple, action())) == [(5,)]
        else:
            with pytest.raises(
                duckdb.BinderException,
                match="(?i)(not found|does not have a column|unresolved_column)",
            ):
                action()


@pytest.mark.parametrize("bad", [128, -129])
@pytest.mark.parametrize(
    "predicate",
    [
        "(g=2 AND a=-7) OR (g=3 AND a=-7)",
        "(g=2 AND a=-7) OR (g=3 AND -7=a)",
        "(g=2 AND CAST(a AS INT)=-7) OR (g=3 AND CAST(a AS INT)=-7)",
        "(g=2 AND a IS NOT NULL) OR (g=3 AND a IS NOT NULL)",
    ],
)
def test_pivot_common_tests(session, bad, predicate):
    q = _GROUPS_SQL.replace("SELECT g,a", "SELECT g,b,a") + " WHERE " + predicate
    for fields, rows in _pivot_paths(
        session, f"({bad},0,1),(4,1,1),(1,0,2),(-7,1,2)", q, False, "x,y,g"
    ):
        assert (fields, rows) == (["g", "b", "a"], [(2, 1, -7)])


@pytest.mark.parametrize(
    "predicate",
    [
        "a IN (128,129)",
        "a IN (-129,128,NULL)",
        "a <=> 999",
        "-129 <=> a",
        "CAST(a AS FLOAT)='127.0000001'",
    ],
)
def test_pivot_empty_domain(session, predicate):
    query = f"SELECT * FROM ({_GROUPS_SQL} ORDER BY g LIMIT 1) r WHERE {predicate}"
    for action in _query(session, query, "SELECT * FROM (VALUES (128,0,1),(7,1,2)) t(x,y,g)"):
        assert action() == []


@pytest.mark.parametrize(
    "tail",
    [
        " WHERE (g=2 AND a=-7) OR (g=3 AND a=-6)",
        " ORDER BY g LIMIT 1) r WHERE a IN (127,128)",
        " ORDER BY g LIMIT 1) r WHERE a <=> -128",
        " ORDER BY g LIMIT 1) r WHERE a <=> NULL",
    ],
)
def test_pivot_consumed_group_after_limit(session, tail):
    query = ("SELECT * FROM (" if "LIMIT" in tail else "") + _GROUPS_SQL + tail
    for action in _query(session, query, "SELECT * FROM (VALUES (128,0,1),(-7,1,2)) t(x,y,g)"):
        with pytest.raises(duckdb.ConversionException, match="128"):
            action()


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize(
    "body,names,row",
    [
        (
            "SELECT l.g,l.a,r.g FROM p l CROSS JOIN p r WHERE l.g=2 AND r.g=1",
            ["g", "a", "g"],
            (2, 7, 1),
        ),
        (
            "SELECT l.g,l.a,r.a FROM p l LEFT JOIN p r ON l.g=r.g WHERE r.g=2",
            ["g", "a", "a"],
            (2, 7, 7),
        ),
    ],
)
def test_pivot_demanded_readers(session, qualify, body, names, row):
    q = f"WITH p AS ({_GROUPS_SQL}) " + body
    for fields, rows in _pivot_paths(session, "(128,0,1),(7,1,2)", q, qualify, "x,y,g"):
        assert (fields, rows) == (names, [row])


def test_pivot_both_readers_consume(session):
    q = f"WITH p AS ({_GROUPS_SQL}) SELECT l.g,l.a,r.g,r.a FROM p l CROSS JOIN p r WHERE l.g=2 AND r.g=1"
    for action in _query(session, q, "SELECT * FROM (VALUES (128,0,1),(7,1,2)) t(x,y,g)"):
        with pytest.raises(duckdb.ConversionException, match="128"):
            action()


@pytest.mark.parametrize("op", ["<=2", ">2", ">0"])
@pytest.mark.parametrize("single", [True, False])
def test_pivot_source_filter(session, op, single):
    conn = session._conn
    conn.execute(
        "CREATE TABLE t AS SELECT * FROM (VALUES (1,0,1),(4,1,1),(1,0,2),(7,1,2)) v(x,y,g)"
    )
    session.catalog.add_table("t", session.catalog.get_columns("t"))
    source = _GROUPS_SQL.replace("FROM t", f"FROM (SELECT * FROM t WHERE NEXTVAL('seq'){op}) u")
    q = (
        source + " WHERE g=2"
        if single
        else f"WITH p AS ({source}) SELECT l.g,l.a,r.a FROM p l JOIN p r ON l.g=r.g WHERE l.g=2"
    )
    reset = "CREATE OR REPLACE SEQUENCE seq START 1"
    probe = "SELECT last_value FROM duckdb_sequences() WHERE sequence_name='seq'"
    conn.execute(reset)
    expected = conn.execute(q).fetchall()
    calls = conn.execute(probe).fetchone()
    for opts in (None, {}, {"optimize": True}, {"optimize": False}):
        conn.execute(reset)
        df = session.sql(q, dialect="spark", qualify=False)
        sql = df.sql(**opts) if opts is not None else None
        assert conn.execute(probe).fetchone() == (None,)
        got = conn.execute(sql).fetchall() if sql else list(map(tuple, df.collect()))
        assert (got, conn.execute(probe).fetchone()) == (expected, calls)


@pytest.mark.parametrize(
    "aggregate",
    [
        "CAST(MAX(x)+SUM(x) AS TINYINT)",
        "CAST(MAX(x)+0 AS TINYINT) AS n, MAX(x) AS m",
        "CAST(MAX(x)+0 AS TINYINT) AS n, COUNT(x) FILTER (WHERE x>0) AS c",
        "CAST(MAX(x)+0 AS TINYINT) AS n, AVG(x) AS av",
    ],
)
def test_pivot_aggregate_overflow(session, aggregate):
    query = f"SELECT * FROM t PIVOT({aggregate} FOR y IN (1.0 AS a))"
    for action in _query(session, query, "SELECT * FROM (VALUES (128,0),(4,1)) t(x,y)"):
        with pytest.raises(
            duckdb.ConversionException, match="256" if "SUM" in aggregate else "128"
        ):
            action()


@pytest.mark.parametrize("bad,cast", [(12, "CAST"), (128, "TRY_CAST")])
def test_pivot_aggregate_safe(session, bad, cast):
    query = f"SELECT * FROM t PIVOT({cast}(MAX(x)+SUM(x) AS TINYINT) FOR y IN (1.0 AS a))"
    for fields, rows in _pivot_paths(session, f"({bad},0),(4,1)", query, False):
        assert (fields, rows) == (["a"], [(8,)])


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize(
    "shape,names,values",
    [
        (
            "WITH u(b,c) AS ({q}) SELECT l.*,r.* FROM u l CROSS JOIN u r",
            ["b", "c", "b", "c"],
            (3, 7, 3, 7),
        ),
        (
            "WITH u(a,b) AS ({q}) SELECT u.*,s.* FROM u CROSS JOIN (SELECT 42 AS a,43 AS b) s",
            ["a", "b", "a", "b"],
            (3, 7, 42, 43),
        ),
        (
            "SELECT v.* FROM (SELECT p.*,s.*,s.* FROM ({q}) p CROSS JOIN (SELECT 11 AS z,12 AS Z) s) v",
            ["a", "a", "z", "Z", "z", "Z"],
            (3, 7, 11, 12, 11, 12),
        ),
        (
            "SELECT v.* FROM (SELECT s.*,s.*,p.* FROM ({q}) p CROSS JOIN (SELECT 11 AS a,12 AS a,13 AS a_1) s) v",
            ["a", "a", "a_1", "a", "a", "a_1", "a", "a"],
            (11, 12, 13, 11, 12, 13, 3, 7),
        ),
    ],
)
def test_pivot_reader_stars(session, qualify, shape, names, values):
    for cols, rows in _pivot_paths(session, "(3,1),(7,2)", shape.format(q=_DUPLICATE_SQL), qualify):
        assert (cols, rows) == (names, [values])


@pytest.mark.parametrize("qualify", [False, True])
def test_pivot_reader_unique_and_duplicate(session, qualify):
    q = "WITH p AS (SELECT * FROM t PIVOT(MAX(x) FOR y IN (0.0 AS z,1 AS a,2 AS a))) SELECT l.*,r.* FROM p l CROSS JOIN p r"
    for cols, rows in _pivot_paths(session, "(9,0),(3,1),(7,2)", q, qualify):
        assert (cols, rows) == (["z", "a", "a"] * 2, [(9, 3, 7, 9, 3, 7)])


@pytest.mark.parametrize("qualify", [False, True])
def test_pivot_reader_exists(session, qualify):
    q = f"WITH p AS ({_GROUPS_SQL}) SELECT l.g,l.a FROM p l WHERE EXISTS(SELECT 1 FROM p r WHERE l.g=r.g AND r.g=2)"
    for cols, rows in _pivot_paths(session, "(128,0,1),(7,1,2)", q, qualify, "x,y,g"):
        assert (cols, rows) == (["g", "a"], [(2, 7)])


@pytest.mark.parametrize("predicate", ["CAST(g AS FLOAT)=2", "CAST(g AS DECIMAL(12,1))=2"])
def test_pivot_reader_cast_group(session, predicate):
    for cols, rows in _pivot_paths(
        session, "(128,0,32768),(7,1,2)", _GROUPS_SQL + " WHERE " + predicate, False, "x,y,g"
    ):
        assert (cols, rows) == (["g", "a"], [(2, 7)])


@pytest.mark.parametrize("predicate", ["a='127.1'", "'127.1'=a"])
def test_pivot_reader_invalid_integer(session, predicate):
    q = f"SELECT * FROM ({_GROUPS_SQL} ORDER BY g LIMIT 1) z WHERE {predicate}"
    for action in _query(session, q, "SELECT * FROM (VALUES (128,0,1),(7,1,2)) t(x,y,g)"):
        with pytest.raises(duckdb.Error, match="CAST_INVALID_INPUT"):
            action()


@pytest.mark.parametrize("qualify", [True, False])
@pytest.mark.parametrize("names", ["a,2 AS a", "first,2 AS second"])
def test_pivot_reader_renamed_sort(session, qualify, names):
    conn = session._conn
    conn.execute("CREATE TABLE t AS SELECT * FROM (VALUES (3,1),(7,2)) t(x,y)")
    session.catalog.add_table("t", session.catalog.get_columns("t"))
    prefix = f"WITH u(b,B) AS (SELECT * FROM t PIVOT(MAX(x) FOR y IN (1.0 AS {names}))) "
    for suffix, reason in [
        ("SELECT b FROM u", "ambiguous_reference"),
        ("SELECT * FROM u ORDER BY b+0", "unresolved_column"),
    ]:
        frame = session.sql(prefix + suffix, dialect="spark", qualify=qualify)
        with pytest.raises(duckdb.BinderException, match="(?i)" + reason):
            frame.collect()
        for optimize in [False, True]:
            with pytest.raises(duckdb.BinderException, match="(?i)" + reason):
                conn.execute(frame.sql(optimize=optimize))
    for suffix, expected, values in [
        ("SELECT * FROM u", ["b", "B"], (3, 7)),
        ("SELECT 13 AS b FROM u ORDER BY b+0", ["b"], (13,)),
    ]:
        frame = session.sql(prefix + suffix, dialect="spark", qualify=qualify)
        for optimize in [False, True]:
            cursor = conn.execute(frame.sql(optimize=optimize))
            assert [item[0] for item in cursor.description] == expected
            assert cursor.fetchall() == [values]


@pytest.mark.parametrize("source", ["t", "(SELECT * FROM t) i"])
@pytest.mark.parametrize("qualify", [False, True])
def test_pivot_reader_known_local(session, source, qualify):
    q = f"SELECT (SELECT a FROM {source} LIMIT 1) AS c FROM ({_DUPLICATE_SQL}) p CROSS JOIN (SELECT 24 AS a) s"
    for cols, rows in _pivot_paths(session, "(3,1,12)", q, qualify, "x,y,a"):
        assert (cols, rows) == (["c"], [(12,)])


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize(
    "projection,names,types",
    [
        ("l.*, r.g", ["g", "a", "g"], ["INTEGER", "TINYINT", "INTEGER"]),
        ("r.g, l.*", ["g", "g", "a"], ["INTEGER", "INTEGER", "TINYINT"]),
        ("l.g,l.a,r.g", ["g", "a", "g"], ["INTEGER", "TINYINT", "INTEGER"]),
        ("l.*,r.g AS rg", ["g", "a", "rg"], ["INTEGER", "TINYINT", "INTEGER"]),
        ("l.a", ["a"], ["TINYINT"]),
        ("l.a + 1 AS inc, r.g", ["inc", "g"], ["INTEGER", "INTEGER"]),
        ("1 + l.a AS inc, r.g AS rg", ["inc", "rg"], ["INTEGER", "INTEGER"]),
    ],
)
@pytest.mark.parametrize("safe", [127, -7])
def test_pivot_reader_projection(session, qualify, projection, names, types, safe):
    query = f"WITH p AS ({_GROUPS_SQL}) SELECT {projection} FROM p l CROSS JOIN p r WHERE l.g=2 AND r.g=1"
    wanted = (
        (safe + 1, 1)
        if "inc" in names
        else (safe,)
        if len(names) == 1
        else (1, 2, safe)
        if projection.startswith("r.")
        else (2, safe, 1)
    )
    for fields, rows in _pivot_paths(session, f"(128,0,1),({safe},1,2)", query, qualify, "x,y,g"):
        assert (fields, rows) == (names, [wanted])
    raw = session.sql(query, dialect="spark", qualify=qualify).sql(optimize=False)
    assert [x[1] for x in session._conn.execute("DESCRIBE " + raw).fetchall()] == types


@pytest.mark.parametrize("projection", ["l.a,r.a", "l.*,r.g,r.a"])
def test_pivot_consumed_pivot_reader(session, projection):
    query = f"WITH p AS ({_GROUPS_SQL}) SELECT {projection} FROM p l CROSS JOIN p r WHERE l.g=2 AND r.g=1"
    for action in _query(session, query, "SELECT * FROM (VALUES (128,0,1),(7,1,2)) t(x,y,g)"):
        with pytest.raises(duckdb.ConversionException, match="128"):
            action()


@pytest.mark.parametrize(
    "source",
    ["SELECT * FROM t WHERE FALSE", "SELECT * FROM t LIMIT 0", "SELECT * FROM t WHERE g > 1"],
)
@pytest.mark.parametrize("limited", [True, False])
def test_pivot_pruned_pivot_reader(session, source, limited):
    inner = _GROUPS_SQL.replace("FROM t", f"FROM ({source}) src")
    query = (
        f"SELECT * FROM ({inner} ORDER BY g LIMIT 1) z" if limited else inner
    ) + " WHERE a='7.0'"
    for action in _query(session, query, "SELECT 7 AS x,1 AS y,1 AS g"):
        assert action() == []
    plan = session.sql(query, dialect="spark", qualify=False).sql()
    assert [x[:2] for x in session._conn.execute("DESCRIBE " + plan).fetchall()] == [
        ("g", "INTEGER"),
        ("a", "TINYINT"),
    ]


@pytest.mark.parametrize(
    "source",
    [
        "SELECT * FROM (VALUES (7,1,1)) v(x,y,g) WHERE FALSE",
        "SELECT CAST(NULL AS INT) AS x,1 AS y,1 AS g",
        "SELECT 7 AS x,1 AS y,1 AS g",
    ],
)
def test_pivot_physical_pivot_source(session, source):
    for action in _query(session, _GROUPS_SQL + " WHERE a='7.0'", source):
        with pytest.raises(duckdb.InvalidInputException, match="CAST_INVALID_INPUT"):
            action()


@pytest.mark.parametrize(
    "predicate",
    [
        "a='127.1'",
        "a='127.1' AND 1=1",
        "a<>'127.1'",
        "a IN ('bad','1')",
        "a='9223372036854775808'",
        "a='127.1' OR a='127.1'",
    ],
)
def test_pivot_string_before_pivot_overflow(session, predicate):
    query = f"SELECT * FROM ({_GROUPS_SQL} ORDER BY g LIMIT 1) u WHERE {predicate}"
    for action in _query(
        session, query, "SELECT * FROM (VALUES (128,0,1),(4,1,1),(1,0,2),(7,1,2)) v(x,y,g)"
    ):
        with pytest.raises(duckdb.InvalidInputException, match="CAST_INVALID_INPUT"):
            action()


@pytest.mark.parametrize("limit,unit", [(2**63 - 1, 1), (-(2**63), -1)])
@pytest.mark.parametrize("cast", ["CAST", "TRY_CAST"])
@pytest.mark.parametrize("operation", ["sum", "addition", "sibling"])
def test_pivot_checked_arithmetic(session, limit, unit, cast, operation):
    query = f"SELECT * FROM t PIVOT({cast}(MAX(x)+SUM(x) AS TINYINT) FOR y IN (1.0 AS a))"
    if operation == "sibling":
        query = query.replace(
            "MAX(x)+SUM(x) AS TINYINT)", "MAX(x)-MAX(x) AS TINYINT) AS n,SUM(x) AS m"
        )
    data = f"(CAST('{limit}' AS BIGINT),1)" + (f",({unit},1)" if operation != "addition" else "")
    message = "Overflow in addition" if operation == "addition" else "Overflow in HUGEINT addition"
    for action in _query(session, query, f"SELECT * FROM (VALUES {data}) v(x,y)"):
        with pytest.raises(duckdb.OutOfRangeException, match=message):
            action()


@pytest.mark.parametrize("cast", ["CAST", "TRY_CAST"])
def test_pivot_checked_sibling_type(session, cast):
    query = f"SELECT * FROM t PIVOT({cast}(MAX(x)+SUM(x) AS TINYINT) AS n,SUM(x) AS m FOR y IN (1.0 AS a))"
    for fields, rows in _pivot_paths(session, "(4,1)", query, False):
        assert (fields, rows) == (["a_n", "a_m"], [(8, 4)])
    raw = session.sql(query, dialect="spark", qualify=False).sql(optimize=False)
    assert [x[1] for x in session._conn.execute("DESCRIBE " + raw).fetchall()] == [
        "TINYINT",
        "BIGINT",
    ]


@pytest.mark.parametrize("second", ["t j", "(SELECT * FROM t) j"])
@pytest.mark.parametrize("name", ["a", "s.a"])
def test_pivot_two_open_sources(session, second, name):
    query = f"SELECT (SELECT {name} FROM t i CROSS JOIN {second} LIMIT 1) AS c FROM ({_DUPLICATE_SQL}) p CROSS JOIN (SELECT 24 AS a) s"
    for action in _query(session, query, "SELECT 3 AS x,1 AS y", late=True):
        if name == "s.a":
            assert list(map(tuple, action())) == [(24,)]
        else:
            with pytest.raises(
                duckdb.BinderException,
                match="(?i)(not found|unresolved_column|does not have a column)",
            ):
                action()


@pytest.mark.parametrize(
    "cols,result",
    [
        ("z.*,0 AS tag", "after"),
        ("0 AS tag,z.*", "before"),
        ("z.*,z.*", "twice"),
        ("z.*,z.x", "named"),
    ],
)
def test_pivot_mixed_pivot_star(session, cols, result):
    label = "__sqlframe_bucket_s23_real"
    pivot = _DUPLICATE_SQL.replace("FROM t", "FROM (SELECT x,y FROM t) d")
    query = f"SELECT {cols} FROM (SELECT u.*,p.* FROM ({pivot}) p CROSS JOIN t u) z"
    conn = session._conn
    frame = session.sql(query, dialect="spark", qualify=False)
    plans = [frame.sql(optimize=False), frame.sql(), frame.sql(optimize=True)]
    conn.execute(f"CREATE TABLE t AS SELECT 3 AS x,1 AS y,42 AS {label}")
    names = ["x", "y", label, "a", "a"]
    data = (3, 1, 42, 3, None)
    expected = {
        "after": (names + ["tag"], data + (0,)),
        "before": (["tag"] + names, (0,) + data),
        "twice": (names * 2, data * 2),
        "named": (names + ["x"], data + (3,)),
    }[result]
    (row,) = frame.collect()
    assert (list(row.__fields__), tuple(row)) == expected
    for sql in plans:
        cur = conn.execute(sql)
        assert ([c[0] for c in cur.description], cur.fetchone()) == expected


@pytest.mark.parametrize(
    "data,expected",
    [
        ("(4,1)", (4,)),
        ("(NULL::INT,1)", (None,)),
        ("(9223372036854775807::BIGINT,1),(1,1)", None),
        ("('-9223372036854775808'::BIGINT,1),(-1,1)", None),
    ],
)
def test_pivot_checked_pivot_sum(session, data, expected):
    sql = "SELECT * FROM t PIVOT(SUM(x) FOR y IN (1.0 AS a))"
    for action in _query(session, sql, f"SELECT * FROM (VALUES {data}) t(x,y)"):
        if expected is None:
            with pytest.raises(duckdb.OutOfRangeException, match="Overflow in HUGEINT addition"):
                action()
        else:
            assert list(map(tuple, action())) == [expected]
            raw = session.sql(sql, dialect="spark", qualify=False).sql(optimize=False)
            assert session._conn.execute("DESCRIBE " + raw).fetchone()[:2] == ("a", "BIGINT")


@pytest.mark.parametrize("both", [False, True])
def test_pivot_local_pivot_binding(session, both):
    right = "t" if both else "(SELECT * FROM t)"
    left = "t" if both else "(SELECT x,y FROM t)"
    pivot = _DUPLICATE_SQL.replace("FROM t", "FROM (SELECT x,y FROM t) d")
    q = f"SELECT (SELECT a FROM {left} i CROSS JOIN {right} j LIMIT 1) AS c FROM ({pivot}) p CROSS JOIN (SELECT 42 AS a) s"
    for action in _query(session, q, "SELECT 3 AS x, 1 AS y, 24 AS a", late=True):
        if both:
            with pytest.raises(duckdb.BinderException, match="(?i)ambiguous"):
                action()
        else:
            assert list(map(tuple, action())) == [(24,)]


@pytest.mark.parametrize(
    "inner,pred",
    [("ORDER BY g LIMIT 1", "a='bad' AND FALSE"), ("LIMIT 0", "a='bad'"), ("", "1=0 AND a='bad'")],
)
def test_pivot_invalid_constant(session, inner, pred):
    q = f"SELECT * FROM ({_GROUPS_SQL} {inner}) p WHERE {pred}"
    for action in _query(session, q, "SELECT 7 AS x,1 AS y,1 AS g"):
        with pytest.raises(duckdb.InvalidInputException, match="CAST_INVALID_INPUT"):
            action()


@pytest.mark.parametrize("operand", ["SUM(x)", "MAX(x)+SUM(x)"])
@pytest.mark.parametrize("late", [False, True])
def test_pivot_inner_overflow(session, operand, late):
    q = f"SELECT * FROM t PIVOT(TRY_CAST({operand} AS TINYINT) FOR y IN (1.0 AS a))"
    for action in _query(
        session, q, "SELECT * FROM (VALUES (9223372036854775807::BIGINT,1),(1,1)) v(x,y)", late=late
    ):
        with pytest.raises(duckdb.OutOfRangeException, match="Overflow in HUGEINT addition"):
            action()


@pytest.mark.parametrize("both", [False, True])
def test_pivot_qualified_pivot_binding(session, both):
    left = "t" if both else "(SELECT x,y FROM t)"
    pivot = _DUPLICATE_SQL.replace("FROM t", "FROM (SELECT x,y FROM t) d")
    q = f"SELECT (SELECT a FROM {left} i CROSS JOIN t j LIMIT 1) AS c FROM ({pivot}) p CROSS JOIN (SELECT 42 AS a) s"
    c = session._conn
    c.execute("CREATE TABLE t AS SELECT 3 AS x, 1 AS y, 24 AS a")
    session.catalog.add_table("t", session.catalog.get_columns("t"))
    df = session.sql(q, dialect="spark", qualify=True)
    for action in (
        df.collect,
        lambda: c.execute(df.sql(optimize=False)).fetchall(),
        lambda: c.execute(df.sql()).fetchall(),
    ):
        if both:
            with pytest.raises(duckdb.BinderException, match="(?i)ambiguous"):
                action()
        else:
            assert list(map(tuple, action())) == [(24,)]


@pytest.mark.parametrize("source", ["TRUE", "1=1", "g IS NOT NULL"])
@pytest.mark.parametrize("bad", [128, -129])
@pytest.mark.parametrize("literal", ["bad", "7"])
def test_pivot_validation_precedes_aggregate(session, source, bad, literal):
    inner = _GROUPS_SQL.replace("FROM t", f"FROM (SELECT * FROM t WHERE {source}) u")
    query = f"SELECT * FROM ({inner} ORDER BY g LIMIT 1) q WHERE a='{literal}'"
    data = f"SELECT * FROM (VALUES ({bad},0,1),(7,1,1)) v(x,y,g)"
    expected = "CAST_INVALID_INPUT" if literal == "bad" else str(bad)
    for action in _query(session, query, data):
        with pytest.raises(duckdb.Error, match=expected):
            action()


@pytest.mark.parametrize("depth", [0, 1, 2])
@pytest.mark.parametrize("use_cte", [False, True])
@pytest.mark.parametrize("comparison", ["a IN ('bad','1')", "a<>'bad'", "a='9223372036854775808'"])
def test_pivot_pruned_values(session, depth, use_cte, comparison):
    start = "SELECT * FROM VALUES (7,1,1) v(x,y,g) WHERE FALSE"
    if use_cte:
        ctes = [f"c0 AS ({start})"] + [f"c{i + 1} AS (SELECT * FROM c{i})" for i in range(depth)]
        query = "WITH " + ",".join(ctes) + " " + _GROUPS_SQL.replace("FROM t", f"FROM c{depth}")
    else:
        for i in range(depth):
            start = f"SELECT * FROM ({start}) v{i}"
        query = _GROUPS_SQL.replace("FROM t", f"FROM ({start}) u")
    query += f" WHERE {comparison}"
    for action in _query(session, query, "SELECT 1 AS unused"):
        assert action() == []
    sql = session.sql(query, dialect="spark", qualify=False).sql(optimize=False)
    assert [x[:2] for x in session._conn.execute("DESCRIBE " + sql).fetchall()] == [
        ("g", "INTEGER"),
        ("a", "TINYINT"),
    ]


@pytest.mark.parametrize(
    "expr,condition,expected",
    [
        ("a+s.a", "", 66),
        ("s.a+a", " LIMIT 1", 66),
        ("a", " WHERE i.x<s.a", 24),
        ("a", " WHERE i.x>s.a", None),
        ("MAX(a)+s.a", "", "CORRELATED_REFERENCE"),
        ("MAX(a)", " WHERE i.x<s.a", 24),
        ("i.a+s.a", "", 66),
    ],
)
@pytest.mark.parametrize("late", [True, False])
def test_pivot_local_correlation(session, expr, condition, expected, late):
    c = session._conn
    create = "CREATE TABLE auxj AS SELECT 10 AS k"
    if not late:
        c.execute(create)
        session.catalog.add_table("auxj", session.catalog.get_columns("auxj"))
    pivot = _DUPLICATE_SQL.replace("FROM t", "FROM (SELECT x,y FROM t) d")
    q = f"SELECT (SELECT {expr} FROM t i CROSS JOIN auxj j{condition}) AS c FROM ({pivot}) p CROSS JOIN (SELECT 42 AS a) s"
    actions = _query(session, q, "SELECT 3 AS x,1 AS y,24 AS a", late=late)
    if late:
        c.execute(create)
    for action in actions:
        if expected == "CORRELATED_REFERENCE":
            with pytest.raises(
                duckdb.BinderException,
                match=r"(?i)UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY\.CORRELATED_REFERENCE",
            ):
                action()
            continue
        assert list(map(tuple, action())) == [(expected,)]


@pytest.mark.parametrize("length", [0, 1, 2])
@pytest.mark.parametrize("suffix", ["", " WHERE TRUE", " WHERE FALSE"])
@pytest.mark.parametrize("limit", ["", " LIMIT 0"])
def test_pivot_range_validation(session, length, suffix, limit):
    source = f"(SELECT CAST(id AS INT) AS x,1 AS y,1 AS g FROM range({length}) r(id){suffix}) u"
    q = _GROUPS_SQL.replace("FROM t", "FROM " + source) + " WHERE a='bad'" + limit
    for action in _query(session, q, "SELECT 1 AS unused"):
        if limit and length and suffix != " WHERE FALSE":
            assert action() == []
        else:
            with pytest.raises(duckdb.InvalidInputException, match="CAST_INVALID_INPUT"):
                action()


@pytest.mark.parametrize("pred", ["l.g IN (2)", "2=l.g"])
@pytest.mark.parametrize("use_right", [False, True])
@pytest.mark.parametrize("bad", [128, -129])
def test_pivot_reader_membership(session, pred, use_right, bad):
    col = "r.a" if use_right else "l.a"
    q = f"WITH p AS ({_GROUPS_SQL}) SELECT {col} FROM p l CROSS JOIN p r WHERE {pred} AND r.g=1"
    for action in _query(
        session, q, f"SELECT * FROM (VALUES ({bad},0,1),(7,1,2),(5,1,3)) v(x,y,g)"
    ):
        if use_right:
            with pytest.raises(duckdb.ConversionException, match=str(bad)):
                action()
        else:
            assert list(map(tuple, action())) == [(7,)]


@pytest.mark.parametrize("v", [127, -128])
@pytest.mark.parametrize("expr", ["l.a-1", "l.a*2", "l.a+1", "1-l.a"])
def test_pivot_reader_width(session, v, expr):
    q = f"WITH p AS ({_GROUPS_SQL}) SELECT {expr} AS a,r.g,l.a FROM p l CROSS JOIN p r WHERE l.g=2 AND r.g=1"
    expected = {"l.a-1": v - 1, "l.a*2": v * 2, "l.a+1": v + 1, "1-l.a": 1 - v}[expr]
    for names, rows in _pivot_paths(session, f"(128,0,1),({v},1,2)", q, False, "x,y,g"):
        assert (names, rows) == (["a", "g", "a"], [(expected, 1, v)])
    plan = session.sql(q, dialect="spark", qualify=False).sql(optimize=False)
    assert [x[1] for x in session._conn.execute("DESCRIBE " + plan).fetchall()] == [
        "INTEGER",
        "INTEGER",
        "TINYINT",
    ]


@pytest.mark.parametrize("late", [False, True])
@pytest.mark.parametrize("edge,step", [(2**63 - 1, 1), (-(2**63), -1)])
@pytest.mark.parametrize(
    "expr", ["SUM(x+0)", "SUM(x) FILTER (WHERE x IS NOT NULL)", "SUM(x)+({step})"]
)
@pytest.mark.parametrize("overflow", [False, True])
def test_pivot_checked_sum(session, late, edge, step, expr, overflow):
    v = edge if overflow else edge - step
    data = f"(CAST('{v}' AS BIGINT),1)" + ("" if "{step}" in expr else f",({step},1)")
    q = f"SELECT * FROM t PIVOT(TRY_CAST({expr.format(step=step)} AS TINYINT) FOR y IN (1.0 AS a))"
    for action in _query(session, q, f"SELECT * FROM (VALUES {data}) v(x,y)", late=late):
        if overflow:
            with pytest.raises(duckdb.Error, match="(?i)overflow in (HUGEINT )?addition"):
                action()
        else:
            assert list(map(tuple, action())) == [(None,)]


@pytest.mark.parametrize("bad", [128, -129, 4])
@pytest.mark.parametrize("cast", ["CAST", "TRY_CAST"])
def test_pivot_computed_numeric_sibling(session, bad, cast):
    from sqlglot import errors, parse_one

    q = f"SELECT * FROM t PIVOT({cast}(MAX(x)+SUM(x) AS TINYINT) AS n,MAX(x)+0 AS m FOR y IN (1.0 AS a,2 AS b))"
    try:
        parse_one(q, read="spark")
    except errors.ParseError:
        pytest.skip("This SQLGlot version cannot parse a binary PIVOT sibling")
    for action in _query(session, q, f"SELECT * FROM (VALUES ({bad},0),(4,1)) v(x,y)"):
        if cast == "CAST" and bad != 4:
            with pytest.raises(duckdb.ConversionException, match=str(2 * bad)):
                action()
        else:
            assert list(map(tuple, action())) == [(8, 4, None, None)]


@pytest.mark.parametrize("cast", ["CAST", "TRY_CAST"])
@pytest.mark.parametrize("bad", [128, -129])
def test_pivot_text_sibling_only_consumes_selected_keys(session, cast, bad):
    q = f"SELECT * FROM t PIVOT({cast}(MAX(x)+SUM(x) AS TINYINT) AS n,MAX(CAST(x AS STRING)) AS m FOR y IN (1.0 AS a,2 AS b))"
    for names, rows in _pivot_paths(session, f"({bad},0),(4,1)", q, False):
        assert (names, rows) == (["a_n", "a_m", "b_n", "b_m"], [(8, "4", None, None)])


@pytest.mark.parametrize("value,unit", [(2**63 - 1, 1), (-(2**63), -1)])
def test_pivot_late_sum_overflow(session, value, unit):
    q = "SELECT * FROM t PIVOT(SUM(x) FOR y IN (1.0 AS a))"
    data = f"SELECT * FROM (VALUES (CAST('{value}' AS BIGINT),1),({unit},1)) v(x,y)"
    for action in _query(session, q, data, late=True):
        with pytest.raises(duckdb.OutOfRangeException, match="Overflow in HUGEINT addition"):
            action()


@pytest.mark.parametrize("x", ["7", "CAST(id AS INT)"])
def test_pivot_global_limit(session, x):
    source = f"(SELECT {x} AS x,1 AS y FROM range(0) r(id)) u"
    q = (
        _GROUPS_SQL.replace("FROM t", "FROM " + source).replace("g,a", "a")
        + " WHERE a='bad' LIMIT 0"
    )
    for action in _query(session, q, "SELECT 1 AS unused"):
        assert action() == []


@pytest.mark.parametrize("pred", ["TRUE", "1=1", "g=0 OR TRUE"])
def test_pivot_pass_through_empty(session, pred):
    query = (
        _GROUPS_SQL.replace("FROM t", f"FROM (SELECT * FROM t WHERE {pred}) u") + " WHERE a='bad'"
    )
    for action in _query(session, query, "SELECT 7 AS x,1 AS y,1 AS g WHERE FALSE"):
        with pytest.raises(duckdb.InvalidInputException, match="CAST_INVALID_INPUT"):
            action()


@pytest.mark.parametrize("limit", ["", " LIMIT 0"])
@pytest.mark.parametrize(
    "order,positive_limit",
    [
        (" ORDER BY g LIMIT 1", True),
        (" LIMIT 1", True),
        (" LIMIT 0", False),
        (" ORDER BY g", False),
        (" LIMIT 1 OFFSET 0", True),
    ],
)
def test_pivot_range_inner_boundary(session, limit, order, positive_limit):
    source = "(SELECT CAST(id AS INT) AS x,1 AS y,1 AS g FROM range(0) r(id)) u"
    pivot = _GROUPS_SQL.replace("FROM t", "FROM " + source)
    q = f"SELECT * FROM ({pivot}{order}) z WHERE a='bad'{limit}"
    for action in _query(session, q, "SELECT 1 AS unused"):
        if limit and positive_limit:
            assert action() == []
        else:
            with pytest.raises(duckdb.InvalidInputException, match="CAST_INVALID_INPUT"):
                action()


def _assert_pivot_sum(session, query, row, late, value, dtype):
    c = session._conn
    if not late:
        c.execute(f"CREATE TABLE t AS {row}")
        session.catalog.add_table("t", session.catalog.get_columns("t"))
    df = session.sql(query, dialect="spark", qualify=False)
    statements = [df.sql(optimize=False), df.sql(), df.sql(optimize=True)]
    if late:
        c.execute(f"CREATE TABLE t AS {row}")
    assert list(map(tuple, df.collect())) == [(value,)]
    for stmt in statements:
        assert c.execute(stmt).fetchall() == [(value,)]
        assert c.execute("DESCRIBE " + stmt).fetchone()[:2] == ("a", dtype)


@pytest.mark.parametrize("late", [True, False])
@pytest.mark.parametrize(
    "expr,value",
    [("SUM(x+z)", 1.5), ("SUM(x*z)", 0.3125), ("SUM(x) FILTER (WHERE z IS NOT NULL)", 1.25)],
)
@pytest.mark.parametrize("sign", [1, -1])
def test_pivot_fractional_sum(session, late, expr, value, sign):
    row = f"SELECT CAST({1.25 * sign} AS DOUBLE) AS x, CAST(0.25 AS DOUBLE) AS z, 1 AS y"
    query = f"SELECT * FROM t PIVOT({expr} FOR y IN (1.0 AS a))"
    if expr == "SUM(x+z)" and sign < 0:
        value = 1
    _assert_pivot_sum(session, query, row, late, value * sign, "DOUBLE")


@pytest.mark.parametrize("late", [True, False])
def test_pivot_integral_sum(session, late):
    q = "SELECT * FROM t PIVOT(SUM(x+z) FOR y IN (1.0 AS a))"
    _assert_pivot_sum(session, q, "SELECT 1 AS x,2 AS z,1 AS y", late, 3, "BIGINT")


@pytest.mark.parametrize("late", [False, True])
@pytest.mark.parametrize("bad", [128, -129, 4])
@pytest.mark.parametrize(
    "sibling",
    [
        "COALESCE(MAX(x),0)",
        "MAX(CAST(x AS INT))",
        "COALESCE(MAX(CAST(x AS INT)),0)",
        "MAX(CAST(x AS STRING))",
    ],
)
@pytest.mark.parametrize("cast", ["CAST", "TRY_CAST"])
def test_pivot_sibling_domain(session, late, bad, sibling, cast):
    q = f"SELECT * FROM t PIVOT({cast}(MAX(x)+SUM(x) AS TINYINT) AS n,{sibling} AS m FOR y IN (1.0 AS a,2 AS b))"
    data = f"SELECT * FROM (VALUES ({bad},0),(4,1)) v(x,y)"
    text = "STRING" in sibling
    for action in _query(session, q, data, late=late):
        if cast == "CAST" and bad != 4 and not text:
            with pytest.raises(duckdb.ConversionException, match=str(2 * bad)):
                action()
        else:
            assert list(map(tuple, action())) == [(8, "4" if text else 4, None, None)]


@pytest.mark.parametrize("late", [False, True])
@pytest.mark.parametrize(
    "operand, x", [(2**63, 1), (-(2**63) - 1, -1), (2**63 - 1, 1), (-(2**63), -1)]
)
def test_pivot_width(session, late, operand, x):
    q = (
        f"SELECT * FROM t PIVOT(TRY_CAST(SUM(x + {operand}) - ({operand}) AS TINYINT)"
        " FOR y IN (1.0 AS a))"
    )
    row = f"SELECT CAST({x} AS BIGINT) AS x,1 AS y"
    if -(2**63) <= operand < 2**63:
        for action in _query(session, q, row, late=late):
            with pytest.raises(duckdb.Error, match="(?i)overflow"):
                action()
    else:
        _assert_pivot_sum(session, q, row, late, x, "TINYINT")


@pytest.mark.parametrize("operand", [2**63, -(2**63) - 1])
def test_pivot_width_plain(session, operand):
    stmt = f"SELECT * FROM t PIVOT(SUM(x + {operand}) FOR y IN (1.0 AS a))"
    c = session._conn
    c.execute("CREATE TABLE t AS SELECT 1 AS x,1 AS y")
    session.catalog.add_table("t", session.catalog.get_columns("t"))
    df = session.sql(stmt, dialect="spark", qualify=False)
    for sql in [df.sql(optimize=False), df.sql(), df.sql(optimize=True)]:
        assert c.execute(sql).fetchall() == [(decimal.Decimal(operand + 1),)]
        assert c.execute("DESCRIBE " + sql).fetchone()[:2] == ("a", "DECIMAL(30,0)")


@pytest.mark.parametrize("late", [False, True])
@pytest.mark.parametrize("operand", [2**63, -(2**63) - 1])
def test_pivot_width_collect(session, late, operand):
    c = session._conn
    if not late:
        c.execute("CREATE TABLE t AS SELECT 1 AS x,1 AS y")
        session.catalog.add_table("t", session.catalog.get_columns("t"))
    query = f"SELECT * FROM t PIVOT(SUM(x + {operand}) FOR y IN (1.0 AS a))"
    df = session.sql(query, dialect="spark", qualify=False)
    df.sql()
    if late:
        c.execute("CREATE TABLE t AS SELECT 1 AS x,1 AS y")
    [row] = df.collect()
    assert isinstance(row.a, decimal.Decimal)
    assert row.a == decimal.Decimal(operand + 1)
    assert isinstance(session.sql("SELECT 1.125 AS v").collect()[0].v, float)


def _assert_pivot_comparison(session, query, invalid):
    df = session.sql(query, dialect="spark", qualify=False)
    for action in [
        df.collect,
        *[
            lambda sql=q: session._conn.execute(sql).fetchall()
            for q in (df.sql(optimize=False), df.sql(), df.sql(optimize=True))
        ],
    ]:
        if invalid:
            with pytest.raises(duckdb.Error, match="CAST_INVALID_INPUT"):
                action()
        else:
            assert action() == []


@pytest.mark.parametrize("where", ["", " WHERE TRUE", " WHERE g>1", " WHERE FALSE", " LIMIT 0"])
@pytest.mark.parametrize("view", ["local", "const", "range", "file", "live"])
def test_pivot_view_lineage(session, tmp_path, view, where):
    if view in ("file", "live"):
        path = tmp_path / "source.parquet"
        session._conn.execute(
            f"COPY (SELECT 7 AS x,1 AS y,1 AS g WHERE {view == 'live'}) TO '{path}' (FORMAT PARQUET)"
        )
        base = session.read.load(str(path), format="parquet", schema="x INT,y INT,g INT")
    else:
        statement = {
            "local": "SELECT x,y,g FROM VALUES (7,1,1) AS v(x,y,g) WHERE FALSE",
            "const": "SELECT 7 AS x,1 AS y,1 AS g WHERE FALSE",
            "range": "SELECT CAST(id AS INT) AS x,1 AS y,1 AS g FROM range(0) r(id)",
        }[view]
        base = session.sql(statement, dialect="spark", qualify=False)
    base.createOrReplaceTempView("t")
    q = _GROUPS_SQL.replace("FROM t", f"FROM (SELECT * FROM t{where}) s") + " WHERE a='bad'"
    _assert_pivot_comparison(session, q, view != "local")
    if not where:
        _assert_pivot_comparison(session, q + " LIMIT 0", view in ("const", "range"))


def test_pivot_view_shadow(session):
    local = "SELECT x,y,g FROM VALUES (7,1,1) AS v(x,y,g) WHERE FALSE"
    other = "SELECT 7 AS x,1 AS y,1 AS g WHERE FALSE"
    q = _GROUPS_SQL.replace("FROM t", "FROM (SELECT * FROM t WHERE TRUE) s") + " WHERE a='bad'"
    for named, shadow in [(local, other), (other, local)]:
        session.sql(named, dialect="spark", qualify=False).createOrReplaceTempView("t")
        _assert_pivot_comparison(session, q, named == other)
        _assert_pivot_comparison(session, f"WITH t AS ({shadow}) {q}", shadow == other)


@pytest.mark.parametrize("optimize", [False, True])
def test_pivot_view_export(session, tmp_path, optimize):
    from sqlglot import exp, parse_one

    path = tmp_path / "Single Input.parquet"
    session._conn.execute(
        f"COPY (SELECT 7 AS x,1 AS y,1 AS g WHERE FALSE) TO '{path}' (FORMAT PARQUET)"
    )
    session.read.load(
        str(path), format="parquet", schema="x INT,y INT,g INT"
    ).createOrReplaceTempView("t")
    q = _GROUPS_SQL.replace("FROM t", "FROM (SELECT * FROM t WHERE FALSE) s") + " WHERE a='bad'"
    df = session.sql(q, dialect="spark", qualify=True)
    stmt = df.sql(dialect="spark", optimize=optimize)
    trees = parse_one(stmt, read="spark").find_all(exp.Table)
    assert any(table.db.lower() == "parquet" and table.name == str(path) for table in trees)
    with pytest.raises(duckdb.Error, match="CAST_INVALID_INPUT"):
        session._conn.execute(df.sql(optimize=optimize))


@pytest.mark.parametrize(
    "fields",
    ["CAST(id AS INT) AS x,1 AS y,1 AS g", "*,1 AS y,1 AS g", "CAST(id AS INT) AS x,1 AS y"],
)
@pytest.mark.parametrize(
    "clause, positive",
    [
        ("", False),
        (" ORDER BY y LIMIT 1", True),
        (" LIMIT 2", True),
        (" LIMIT 1 OFFSET 0", True),
        (" OFFSET 1", False),
        (" LIMIT 0", False),
    ],
)
def test_pivot_range_source_boundary(session, fields, clause, positive):
    grouped = " AS g" in fields
    alias = "x" if "*" in fields else "id"
    source = f"(SELECT * FROM (SELECT {fields} FROM range(0) r({alias}){clause}) v) u"
    pivot = _GROUPS_SQL.replace("FROM t", "FROM " + source)
    if not grouped:
        pivot = pivot.replace("g,a", "a")
    for action in _query(session, pivot + " WHERE a='bad' LIMIT 0", "SELECT 1 AS unused"):
        if positive or not grouped:
            assert action() == []
        else:
            with pytest.raises(duckdb.InvalidInputException, match="CAST_INVALID_INPUT"):
                action()


@pytest.mark.parametrize("late", [False, True])
@pytest.mark.parametrize(
    "expr,join,expected",
    [
        ("a+s.a", "JOIN auxj j ON i.x<s.a", 66),
        ("a+s.a", "JOIN auxj j ON i.x> s.a", None),
        ("a+s.a", "JOIN auxj j ON i.x<j.k AND j.k<s.a", 66),
        ("a+(SELECT s.a)", "CROSS JOIN auxj j", "UNRESOLVED_COLUMN"),
        ("i.a+(SELECT s.a)", "CROSS JOIN auxj j", "UNRESOLVED_COLUMN"),
        ("a+(SELECT i.a)", "CROSS JOIN auxj j", 48),
        ("a+(SELECT s.a FROM (SELECT 10 AS a) s)", "CROSS JOIN auxj j", 34),
    ],
)
def test_pivot_scope(session, late, expr, join, expected):
    c = session._conn
    create = "CREATE TABLE auxj AS SELECT 10 AS k"
    if not late:
        c.execute(create)
        session.catalog.add_table("auxj", session.catalog.get_columns("auxj"))
    pivot = _DUPLICATE_SQL.replace("FROM t", "FROM (SELECT x,y FROM t) d")
    q = f"SELECT (SELECT {expr} FROM t i {join}) AS c FROM ({pivot}) p CROSS JOIN (SELECT 42 AS a) s"
    actions = _query(session, q, "SELECT 3 AS x,1 AS y,24 AS a", late=late)
    if late:
        c.execute(create)
    for action in actions:
        if expected == "UNRESOLVED_COLUMN":
            with pytest.raises(duckdb.BinderException, match="(?i)UNRESOLVED_COLUMN"):
                action()
        else:
            assert list(map(tuple, action())) == [(expected,)]


@pytest.mark.parametrize("late", [False, True])
@pytest.mark.parametrize("edge,step", [(2**63 - 1, 1), (-(2**63), -1)])
@pytest.mark.parametrize(
    "expr",
    [
        "SUM(x)",
        "SUM(x+0)",
        "SUM(CASE WHEN x IS NOT NULL THEN x END)",
        "SUM(x) FILTER (WHERE x IS NOT NULL)",
    ],
)
@pytest.mark.parametrize("cancel_first", [True, False])
def test_pivot_order(session, edge, step, late, expr, cancel_first):
    first = -step if cancel_first else step
    data = f"SELECT * FROM (VALUES (CAST('{edge}' AS BIGINT),1),(NULL,1),({first},1),({-first},1)) v(x,y)"
    q = f"SELECT * FROM t PIVOT(TRY_CAST({expr} AS TINYINT) FOR y IN (1.0 AS a))"
    for action in _query(session, q, data, late=late):
        if cancel_first:
            assert list(map(tuple, action())) == [(None,)]
        else:
            with pytest.raises(duckdb.OutOfRangeException, match="Overflow in HUGEINT addition"):
                action()


@pytest.mark.parametrize("late", [True, False])
@pytest.mark.parametrize(
    "edge,expr,second,expected",
    [
        (2**63 - 1, "SUM(x)+1-1", None, "overflow"),
        (-(2**63), "SUM(x)-1+1", None, "overflow"),
        (2**63 - 1, "SUM(ABS(x))", -1, "overflow"),
        (2**63 - 1, "SUM(COALESCE(x,0))", 1, "overflow"),
        (-(2**63), "SUM(ABS(x)) FILTER (WHERE x>0)", 4, 4),
        (2**63 - 1, "SUM(x) FILTER (WHERE FALSE)", 1, None),
        (2**63 - 1, "SUM(CAST(x AS DECIMAL(20,0)))", 1, None),
    ],
)
def test_pivot_order_arithmetic(session, late, edge, expr, second, expected):
    data = f"(CAST('{edge}' AS BIGINT),1)"
    if second is not None:
        data += f",({second},1)"
    q = f"SELECT * FROM t PIVOT(TRY_CAST({expr} AS TINYINT) FOR y IN (1.0 AS a))"
    for action in _query(session, q, f"SELECT * FROM (VALUES {data}) v(x,y)", late=late):
        if expected == "overflow":
            with pytest.raises(
                duckdb.Error, match="(?i)overflow in (HUGEINT )?(addition|subtraction)"
            ):
                action()
        else:
            assert list(map(tuple, action())) == [(expected,)]


@pytest.mark.parametrize("good,bad", [(127, 128), (-128, -129)])
@pytest.mark.parametrize(
    "expr,operation",
    [
        ("(l.a)*2", "mul"),
        ("2*((l.a))", "mul"),
        ("((l.a)) - (1)", "sub"),
        ("1 - ((l.a))", "rev"),
        ("((l.a))+1", "add"),
        ("(l.a)*(-2)", "negative"),
        ("(r.a)*2", "consume"),
        ("((l.a))+{edge}", "overflow"),
    ],
)
def test_pivot_promote(session, good, bad, expr, operation):
    edge = 2147483647 if good > 0 else -2147483648
    q = (
        f"WITH p AS ({_GROUPS_SQL}) SELECT {expr.format(edge=edge)} AS a,r.g,l.a "
        "FROM p l CROSS JOIN p r WHERE l.g IN (2) AND r.g=1"
    )
    data = f"SELECT * FROM (VALUES ({bad},0,1),({good},1,2),(7,1,3)) t(x,y,g)"
    for action in _query(session, q, data):
        if operation == "consume":
            with pytest.raises(duckdb.ConversionException, match=str(bad)):
                action()
        elif operation == "overflow":
            with pytest.raises(duckdb.OutOfRangeException, match="(?i)overflow in addition"):
                action()
        else:
            result = dict(
                mul=good * 2, sub=good - 1, rev=1 - good, add=good + 1, negative=good * (-2)
            )[operation]
            assert list(map(tuple, action())) == [(result, 1, good)]
    if operation not in ("consume", "overflow"):
        frame = session.sql(q, dialect="spark", qualify=False)
        assert list(frame.collect()[0].__fields__) == ["a", "g", "a"]
        stmt = frame.sql(optimize=False)
        assert [f[:2] for f in session._conn.execute("DESCRIBE " + stmt).fetchall()] == [
            ("a", "INTEGER"),
            ("g", "INTEGER"),
            ("a", "TINYINT"),
        ]


@pytest.mark.parametrize("late", [True, False])
@pytest.mark.parametrize("sign", [1, -1])
@pytest.mark.parametrize(
    "kind, aggregate, cancel, target",
    [
        ("FLOAT", "SUM(x)", False, "DOUBLE"),
        ("FLOAT", "CAST(SUM(x) AS INT)", True, "INTEGER"),
        ("FLOAT", "SUM(x) FILTER (WHERE x IS NOT NULL)", True, "DOUBLE"),
        ("DOUBLE", "SUM(x)", True, "DOUBLE"),
    ],
)
def test_sum_accumulates_in_double(session, late, sign, kind, aggregate, cancel, target):
    edge = sign * 2**24
    rows = f"({edge}),({sign})"
    if cancel:
        rows += f",({-edge})"
    data = f"SELECT CAST(v AS {kind}) AS x, 1 AS y FROM (VALUES {rows}) t(v)"
    q = f"SELECT * FROM t PIVOT({aggregate} FOR y IN (1.0 AS a))"
    _assert_pivot_sum(session, q, data, late, sign if cancel else edge + sign, target)


@pytest.mark.parametrize("late", [True, False])
@pytest.mark.parametrize("sign", [1, -1])
@pytest.mark.parametrize(
    "mode", ["bare", "cancel", "try", "sibling", "overflow", "two_terms", "partial", "balanced"]
)
def test_sum_widens_decimal_before_narrowing(session, late, sign, mode):
    number = "60000000000000000000.1"
    precision = 21
    if mode in ("overflow", "two_terms", "partial", "balanced"):
        precision = 38
        number = "6" + "0" * 36 + ".1"
    pos, neg = f"({number})", f"(-{number})"
    if sign < 0:
        pos, neg = neg, pos
    rows = [pos] * (2 if mode == "two_terms" else 18)
    if mode == "partial":
        rows = [pos, pos, neg, neg]
    if mode == "balanced":
        rows = [pos, neg, pos, neg]
    if mode == "cancel":
        rows += [neg] * 18
    data = (
        f"SELECT CAST(v AS DECIMAL({precision},1)) AS x, 1 AS y FROM (VALUES {','.join(rows)}) s(v)"
    )
    expr = {
        "bare": "SUM(x)",
        "cancel": "CAST(SUM(x) AS INT)",
        "try": "TRY_CAST(SUM(x) AS BIGINT)",
        "sibling": "TRY_CAST(MAX(x) AS BIGINT) AS n, SUM(x) AS amount",
        "overflow": "TRY_CAST(SUM(x) AS BIGINT)",
        "two_terms": "TRY_CAST(SUM(x) AS BIGINT)",
        "partial": "TRY_CAST(SUM(x) AS BIGINT)",
        "balanced": "TRY_CAST(SUM(x) AS BIGINT)",
    }[mode]
    q = f"SELECT * FROM t PIVOT({expr} FOR y IN (1.0 AS a))"
    amount = sign * 18 * decimal.Decimal(number)
    if mode in ("overflow", "two_terms", "partial"):
        for run in _query(session, q, data, late=late):
            with pytest.raises(duckdb.Error, match="(?i)(overflow|out of range)"):
                run()
    elif mode == "sibling":
        for run in _query(session, q, data, late=late):
            assert list(map(tuple, run())) == [(None, amount)]
        sql = session.sql(q, dialect="spark", qualify=False).sql(optimize=False)
        assert [col[:2] for col in session._conn.execute("DESCRIBE " + sql).fetchall()] == [
            ("a_n", "BIGINT"),
            ("a_amount", "DECIMAL(31,1)"),
        ]
    else:
        value, dtype = {
            "bare": (amount, "DECIMAL(31,1)"),
            "cancel": (0, "INTEGER"),
            "balanced": (0, "BIGINT"),
            "try": (None, "BIGINT"),
        }[mode]
        _assert_pivot_sum(session, q, data, late, value, dtype)


@pytest.mark.parametrize("late", [True, False])
@pytest.mark.parametrize("edge, step", [(2**63 - 1, 1), (-(2**63), -1)])
@pytest.mark.parametrize("cast", ["CAST", "TRY_CAST"])
@pytest.mark.parametrize(
    "sibling, expected",
    [
        ("MAX('x')", "x"),
        ("COALESCE(MAX(CAST(x AS STRING)), '0')", "4"),
        ("COALESCE(MAX(x), 0)", None),
        ("COUNT(*)", None),
    ],
)
def test_checked_sum_respects_sibling_type(session, late, edge, step, cast, sibling, expected):
    data = f"SELECT * FROM (VALUES (CAST('{edge}' AS BIGINT),0),({step},0),(4,1)) v(x,y)"
    query = (
        f"SELECT * FROM t PIVOT({cast}(SUM(x) AS TINYINT) AS n, {sibling} AS m FOR y IN (1.0 AS a))"
    )
    for run in _query(session, query, data, late=late):
        if expected is None:
            with pytest.raises(duckdb.OutOfRangeException, match="Overflow in HUGEINT addition"):
                run()
        else:
            assert list(map(tuple, run())) == [(4, expected)]


@pytest.mark.parametrize(
    "predicate, limited, invalid",
    [
        ("1=0", True, False),
        ("1+1=3", True, False),
        ("1 IS NULL", True, False),
        ("FALSE", True, True),
        ("TRUE", True, False),
        ("CAST(NULL AS BOOLEAN)", True, False),
        ("id<0", True, False),
        ("1=0", False, True),
    ],
)
def test_range_bound_preserves_predicate_stage(session, predicate, limited, invalid):
    query = (
        f"SELECT g,a FROM (SELECT CAST(id AS INT) AS x,1 AS y,1 AS g FROM range(2) AS z(id) WHERE {predicate}) u "
        "PIVOT(CAST(MAX(x)+0 AS TINYINT) FOR y IN (0.0 AS b,1 AS a)) WHERE a='bad'"
    )
    if limited:
        query += " LIMIT 0"
    _assert_pivot_comparison(session, query, invalid)
    if predicate == "1=0":
        df = session.sql(query, dialect="spark", qualify=False)
        for optimize in (False, True):
            sql = df.sql(dialect="spark", optimize=optimize)
            assert "WHERE FALSE" not in " ".join(sql.upper().split())


@pytest.mark.parametrize("late", [False, True])
@pytest.mark.parametrize("edge, step", [(2**63 - 1, 1), (-(2**63), -1)])
@pytest.mark.parametrize("cancel_first", [False, True])
@pytest.mark.parametrize(
    "expr",
    [
        "SUM(IF(x IS NOT NULL,x,0))",
        "SUM(IF(x IS NULL,NULL,x)) FILTER (WHERE x IS NOT NULL)",
        "SUM(CASE WHEN x IS NULL THEN 0 ELSE x END)",
        "SUM(NULLIF(x,0))",
        "SUM(GREATEST(x,x))",
    ],
)
def test_checked_sum_tracks_conditional_branches(session, late, edge, step, cancel_first, expr):
    first = -step if cancel_first else step
    rows = f"(CAST('{edge}' AS BIGINT),1),(NULL,1),({first},1),({-first},1)"
    data = f"SELECT * FROM (VALUES {rows}) t(x,y)"
    q = f"SELECT * FROM t PIVOT(TRY_CAST({expr} AS TINYINT) FOR y IN (1.0 AS a))"
    for run in _query(session, q, data, late=late):
        if cancel_first:
            assert list(map(tuple, run())) == [(None,)]
        else:
            with pytest.raises(duckdb.OutOfRangeException, match="Overflow in HUGEINT addition"):
                run()


@pytest.mark.parametrize("late", [True, False])
def test_checked_sum_fractional_branch(session, late):
    rows = "SELECT * FROM (VALUES (1,1),(NULL,1),(2,1)) s(x,y)"
    q = "SELECT * FROM t PIVOT(SUM(IF(x IS NULL, CAST(0.5 AS DOUBLE), x)) FOR y IN (1.0 AS a))"
    _assert_pivot_sum(session, q, rows, late, 3.5, "DOUBLE")


@pytest.mark.parametrize("sign", [1, -1])
def test_checked_sum_streams_across_batches(session, sign):
    edge = 2**63 - 1 if sign == 1 else -(2**63)
    q = "SELECT * FROM t PIVOT(SUM(x) FOR y IN (1.0 AS a))"
    c = session._conn
    c.execute("CREATE TABLE t(x BIGINT, y INT)")
    session.catalog.add_table("t", session.catalog.get_columns("t"))
    df = session.sql(q, dialect="spark", qualify=False)
    sql = df.sql(optimize=False)
    c.execute(f"INSERT INTO t VALUES ('{edge}',1)")
    c.execute("INSERT INTO t SELECT 0,1 FROM range(8192)")
    c.execute(f"INSERT INTO t VALUES ({-sign},1),({sign},1)")
    assert c.execute(sql).fetchall() == [(edge,)]
    c.execute(f"INSERT INTO t VALUES ({sign},1),({-sign},1)")
    with pytest.raises(duckdb.Error, match="(?i)overflow"):
        c.execute(sql)
    assert "LIST_REDUCE" not in sql


@pytest.mark.parametrize("late", [False, True])
@pytest.mark.parametrize("sign", [-1, 1])
@pytest.mark.parametrize("cast", ["CAST", "TRY_CAST"])
def test_sum_without_integral_digits(session, late, sign, cast):
    value = ("-" if sign < 0 else "") + "0." + "6" * 38
    data = f"SELECT CAST('{value}' AS DECIMAL(38,38)) AS x, 1 AS y"
    q = f"SELECT * FROM t PIVOT({cast}(SUM(x) AS BIGINT) FOR y IN (1.0 AS a))"
    _assert_pivot_sum(session, q, data, late, 0, "BIGINT")


def _check_pivot_aggregate(
    session,
    mode,
    rows,
    aggregates,
    expected,
    schema,
    overflow=None,
    projection="*",
    outer="{}",
    fields="x,y",
):
    conn = session._conn
    create = f"CREATE TABLE t AS SELECT * FROM (VALUES {rows}) v({fields})"
    if mode != "late":
        conn.execute(create)
        session.catalog.add_table("t", session.catalog.get_columns("t"))
    query = f"SELECT {projection} FROM t PIVOT({aggregates} FOR y IN (1.0 AS a))"
    df = session.sql(outer.format(query), dialect="spark", qualify=mode == "qualified")
    statements = [df.sql(optimize=False), df.sql(), df.sql(optimize=True)]
    if mode == "late":
        conn.execute(create)
    if overflow:
        with pytest.raises(duckdb.OutOfRangeException, match=overflow):
            df.collect()
    else:
        result = df.collect()
        assert list(map(tuple, result)) == [expected]
        assert list(result[0].__fields__) == [name for name, _ in schema]
    for sql in statements:
        assert [col[:2] for col in conn.execute("DESCRIBE " + sql).fetchall()] == schema
        if overflow:
            with pytest.raises(duckdb.OutOfRangeException, match=overflow):
                conn.execute(sql).fetchall()
        else:
            assert conn.execute(sql).fetchall() == [expected]


@pytest.mark.parametrize("mode", ["registered", "qualified", "late"])
@pytest.mark.parametrize(
    "sibling, text",
    [
        ("FIRST('x')", "x"),
        ("FIRST(CAST(x AS STRING))", "5"),
        ("LAST(CAST(x AS STRING))", "5"),
        ("FIRST(CAST(x AS STRING)) FILTER (WHERE x IS NOT NULL)", "5"),
        ("MAX('x')", "x"),
        ("FIRST(x)", None),
    ],
)
def test_first_last_sibling_controls_sum_demand(session, mode, sibling, text):
    # The unselected key overflows before the outer cast if SUM reads it.
    rows = "(CAST('9223372036854775807' AS BIGINT), CAST(0 AS DOUBLE)), (1,0), (5,1)"
    _check_pivot_aggregate(
        session,
        mode,
        rows,
        f"CAST(SUM(x) AS INT) AS s, {sibling} AS t",
        (5, text),
        [("a_s", "INTEGER"), ("a_t", "VARCHAR" if text else "BIGINT")],
        overflow=None if text else "Overflow in HUGEINT addition",
    )


@pytest.mark.parametrize("mode", ["registered", "qualified", "late"])
@pytest.mark.parametrize("edge, step", [(2**63 - 1, 1), (-(2**63), -1)])
@pytest.mark.parametrize("cancel_first", [False, True])
def test_count_sibling_checks_sum(session, mode, edge, step, cancel_first):
    second = -step if cancel_first else step
    rows = f"(CAST('{edge}' AS BIGINT), CAST(1 AS DOUBLE)), ({second},1), ({-second},1)"
    _check_pivot_aggregate(
        session,
        mode,
        rows,
        "SUM(x) AS s, COUNT(*) AS n",
        (edge, 3),
        [("a_s", "BIGINT"), ("a_n", "BIGINT")],
        overflow=None if cancel_first else "Overflow in HUGEINT addition",
    )


@pytest.mark.parametrize("mode", ["registered", "qualified", "late"])
def test_count_sibling_checks_sum_type(session, mode):
    _check_pivot_aggregate(
        session,
        mode,
        "(CAST(3 AS BIGINT), CAST(1 AS DOUBLE))",
        "COUNT(*) AS n, SUM(x) AS s",
        (1, 3),
        [("a_n", "BIGINT"), ("a_s", "BIGINT")],
    )


@pytest.mark.parametrize("mode", ["registered", "qualified", "late"])
@pytest.mark.parametrize("edge, step", [(2**63 - 1, 1), (-(2**63), -1)])
@pytest.mark.parametrize("cancel_first", [False, True])
@pytest.mark.parametrize(
    "operand", ["x DIV 1", "x DIV CAST(1 AS DECIMAL(2,0))", "CAST(x AS DECIMAL(38,1))"]
)
def test_operand_sum_checks_before_try_cast(session, mode, edge, step, cancel_first, operand):
    if "DIV" in operand:
        second = -step if cancel_first else step
        values = [edge, second, -second]
        dtype, answer, error = "BIGINT", None, "Overflow in HUGEINT addition"
    else:
        amount = f"{6 * 10**36}.1"
        pos, neg = (amount, "-" + amount) if step > 0 else ("-" + amount, amount)
        values = [pos, neg, pos, neg] if cancel_first else [pos, pos, neg, neg]
        dtype, answer, error = "DECIMAL(38,1)", 0, "Overflow in addition"
    rows = ", ".join(f"(CAST('{x}' AS {dtype}), CAST(1 AS DOUBLE))" for x in values)
    _check_pivot_aggregate(
        session,
        mode,
        rows,
        f"TRY_CAST(SUM({operand}) AS INT)",
        (answer,),
        [("a", "INTEGER")],
        overflow=None if cancel_first else error,
    )


@pytest.mark.parametrize("mode", ["registered", "qualified", "late"])
def test_operand_sum_widens_cast_decimal(session, mode):
    _check_pivot_aggregate(
        session,
        mode,
        "(CAST('1.5' AS DECIMAL(17,1)), CAST(1 AS DOUBLE)), (1.7,1)",
        "SUM(CAST(x AS DECIMAL(22,2)))",
        (decimal.Decimal("3.20"),),
        [("a", "DECIMAL(32,2)")],
    )


@pytest.mark.parametrize("mode", ["registered", "qualified", "late"])
def test_capped_decimal_cast_in_bare_sum(session, mode):
    amount = f"{6 * 10**36}.1"
    rows = ", ".join(
        f"(CAST('{sign}{amount}' AS DECIMAL(38,1)), CAST(1 AS DOUBLE))"
        for sign in ("", "", "-", "-")
    )
    _check_pivot_aggregate(
        session,
        mode,
        rows,
        "SUM(CAST(x AS DECIMAL(38,1)))",
        (decimal.Decimal("0.0"),),
        [("a", "DECIMAL(38,1)")],
        overflow="Overflow in addition",
    )


@pytest.mark.parametrize("mode", ["registered", "qualified", "late"])
@pytest.mark.parametrize("edge, step", [(2**63 - 1, 1), (-(2**63), -1)])
@pytest.mark.parametrize(
    "sibling", ["TRY_CAST(MAX(x) AS INT)", "CAST(MAX(x) AS BIGINT)", "COUNT(*)"]
)
def test_projected_pivot_sum_overflow(session, mode, edge, step, sibling):
    rows = f"(CAST('{edge}' AS BIGINT), CAST(1 AS DOUBLE)), ({step},1), ({-step},1)"
    _check_pivot_aggregate(
        session,
        mode,
        rows,
        f"SUM(x) AS s, {sibling} AS m",
        None,
        [("a_s", "BIGINT")],
        overflow="Overflow in HUGEINT addition",
        projection="a_s",
    )


@pytest.mark.parametrize("mode", ["registered", "qualified", "late"])
@pytest.mark.parametrize(
    "projection, expected, schema",
    [
        ("a_s", (3,), [("a_s", "BIGINT")]),
        ("a_m", (3,), [("a_m", "INTEGER")]),
        ("*", (3, 3), [("a_s", "BIGINT"), ("a_m", "INTEGER")]),
    ],
)
def test_projected_pivot_sum_types(session, mode, projection, expected, schema):
    _check_pivot_aggregate(
        session,
        mode,
        "(CAST(3 AS BIGINT), CAST(1 AS DOUBLE))",
        "SUM(x) AS s, TRY_CAST(MAX(x) AS INT) AS m",
        expected,
        schema,
        projection=projection,
    )


@pytest.mark.parametrize("mode", ["registered", "qualified", "late"])
@pytest.mark.parametrize(
    "projection, sibling, second, expected, dtype",
    [
        ("a_s", "CAST(MAX(x) AS INT)", -1, 2**63 - 1, "BIGINT"),
        ("a_s", "TRY_CAST(MAX(x) AS BIGINT)", -1, 2**63 - 1, "BIGINT"),
        ("a_m", "TRY_CAST(MAX(x) AS INT)", 1, None, "INTEGER"),
        ("a_m", "COUNT(*)", 1, 3, "BIGINT"),
    ],
)
def test_projected_pivot_sum_unused(session, mode, projection, sibling, second, expected, dtype):
    # A projected SUM must not evaluate an unused narrowing cast, or vice versa.
    rows = (
        f"(CAST('9223372036854775807' AS BIGINT), CAST(1 AS DOUBLE)), ({second},1), ({-second},1)"
    )
    _check_pivot_aggregate(
        session,
        mode,
        rows,
        f"SUM(x) AS s, {sibling} AS m",
        (expected,),
        [(projection, dtype)],
        projection=projection,
    )


@pytest.mark.parametrize("mode", ["registered", "qualified", "late"])
@pytest.mark.parametrize(
    "sibling, value, fields",
    [
        ("COUNT(*) AS n", (1,), [("a_n", "BIGINT")]),
        ("CAST(COUNT(*) AS BIGINT) AS n", (1,), [("a_n", "BIGINT")]),
        ("CAST(MAX(x) AS DECIMAL(21,0)) AS n", (decimal.Decimal(5),), [("a_n", "DECIMAL(21,0)")]),
        (
            "CAST(MAX(x) AS BIGINT) AS n, TRY_CAST(MIN(x) AS INT) AS m",
            (5, 5),
            [("a_n", "BIGINT"), ("a_m", "INTEGER")],
        ),
    ],
)
@pytest.mark.parametrize("star", [False, True])
def test_checked_pivot_div_siblings(session, mode, sibling, value, fields, star):
    _check_pivot_aggregate(
        session,
        mode,
        "(CAST(5 AS BIGINT), CAST(1 AS DOUBLE))",
        f"SUM(x DIV CAST(3 AS DECIMAL(2,0))) AS s, {sibling}",
        (1, *value) if star else (1,),
        [("a_s", "BIGINT"), *(fields if star else [])],
        projection="*" if star else "a_s",
    )


@pytest.mark.parametrize("mode", ["registered", "qualified", "late"])
@pytest.mark.parametrize("edge, step", [(2**63 - 1, 1), (-(2**63), -1)])
@pytest.mark.parametrize("cancel_first", [False, True])
@pytest.mark.parametrize(
    "sibling",
    [
        "CAST(COUNT(*) AS BIGINT) AS n",
        "CAST(MAX(x) AS DECIMAL(21,0)) AS n",
        "CAST(MAX(x) AS BIGINT) AS n, TRY_CAST(MIN(x) AS INT) AS m",
    ],
)
def test_checked_pivot_sibling_order(session, mode, edge, step, cancel_first, sibling):
    second = -step if cancel_first else step
    _check_pivot_aggregate(
        session,
        mode,
        f"(CAST('{edge}' AS BIGINT), CAST(1 AS DOUBLE)), ({second},1), ({-second},1)",
        f"SUM(x) AS s, {sibling}",
        (edge,),
        [("a_s", "BIGINT")],
        overflow=None if cancel_first else "Overflow in HUGEINT addition",
        projection="a_s",
    )


@pytest.mark.parametrize("mode", ["registered", "qualified", "late"])
@pytest.mark.parametrize(
    "inner, outer, name",
    [
        ("*", "SELECT a_m FROM ({}) p", "a_m"),
        ("*", "SELECT a_m FROM (SELECT DISTINCT * FROM ({}) p) q", "a_m"),
        ("*", "WITH p AS ({}) SELECT a_m AS a_s FROM p", "a_s"),
        ("a_m AS m, a_s AS s", "SELECT p.m FROM ({}) p", "m"),
        ("*", "WITH p AS ({}), q AS (SELECT * FROM p) SELECT q.a_m FROM q", "a_m"),
    ],
)
def test_checked_pivot_unused_sum(session, mode, inner, outer, name):
    _check_pivot_aggregate(
        session,
        mode,
        "(CAST('9223372036854775807' AS BIGINT), CAST(1 AS DOUBLE)), (1,1), (-1,1)",
        "SUM(x) AS s, TRY_CAST(MAX(x) AS TINYINT) AS m",
        (None,),
        [(name, "TINYINT")],
        projection=inner,
        outer=outer,
    )


@pytest.mark.parametrize(
    "outer,count,last",
    [
        ("WITH w(i,i) AS ({}) SELECT * FROM w", "CAST(COUNT(*) AS BIGINT)", "i"),
        ("WITH w(i,I) AS ({}) SELECT w.* FROM w", "COUNT(*)", "I"),
    ],
)
@pytest.mark.parametrize("edge, step", [(2**63 - 1, 1), (-(2**63), -1)])
@pytest.mark.parametrize("tail", ["overflow", "cancel_late", "cancel_first", "small"])
def test_checked_pivot_duplicate_star(session, outer, count, last, edge, step, tail):
    values = {
        "overflow": [edge, step],
        "cancel_late": [edge, step, -step],
        "cancel_first": [edge, -step, step],
        "small": [4, 1],
    }[tail]
    rows = ", ".join(f"(CAST('{x}' AS BIGINT), CAST(1 AS DOUBLE))" for x in values)
    _check_pivot_aggregate(
        session,
        "registered",
        rows,
        f"SUM(x) AS s, {count} AS n",
        (sum(values), len(values)),
        [("i", "BIGINT"), (last, "BIGINT")],
        overflow="Overflow in HUGEINT addition" if tail in ("overflow", "cancel_late") else None,
        outer=outer,
    )


@pytest.mark.parametrize("mode", ["registered", "qualified", "late"])
@pytest.mark.parametrize("value,expected", [(5, 1), (-5, -1)])
def test_checked_pivot_duplicate_star_div(session, mode, value, expected):
    _check_pivot_aggregate(
        session,
        mode,
        f"(CAST({value} AS BIGINT), CAST(1 AS DOUBLE))",
        "SUM(x DIV CAST(3 AS DECIMAL(2,0))) AS s, COUNT(*) AS n",
        (expected, 1),
        [("i", "BIGINT"), ("i", "BIGINT")],
        outer="WITH w(i,i) AS ({}) SELECT * FROM w",
    )


@pytest.mark.parametrize("sign", [1, -1])
@pytest.mark.parametrize("cancel_first", [False, True])
@pytest.mark.parametrize("operand", ["x DIV 1", "CAST(x AS DECIMAL(38,1))"])
def test_checked_pivot_duplicate_star_try_cast(session, sign, cancel_first, operand):
    if operand == "x DIV 1":
        edge = 2**63 - 1 if sign > 0 else -(2**63)
        step = -sign if cancel_first else sign
        values = [edge, step, -step]
        dtype, answer, error = "BIGINT", None, "Overflow in HUGEINT addition"
    else:
        amount = decimal.Decimal(f"{6 * 10**36}.1")
        opposite = amount.copy_negate()
        a, b = (amount, opposite) if sign > 0 else (opposite, amount)
        values = [a, b, a, b] if cancel_first else [a, a, b, b]
        dtype, answer, error = "DECIMAL(38,1)", 0, "Overflow in addition"
    rows = ", ".join(f"(CAST('{x}' AS {dtype}), CAST(1 AS DOUBLE))" for x in values)
    _check_pivot_aggregate(
        session,
        "registered",
        rows,
        f"TRY_CAST(SUM({operand}) AS INT) AS s, COUNT(*) AS n",
        (answer, len(values)),
        [("i", "INTEGER"), ("i", "BIGINT")],
        overflow=None if cancel_first else error,
        outer="WITH w(i,i) AS ({}) SELECT * FROM w",
    )


@pytest.mark.parametrize(
    "outer",
    [
        "WITH w(i,I) AS ({}) SELECT i FROM w",
        "SELECT i FROM ({}) w(i,I)",
        "WITH w AS ({}) SELECT i FROM w AS p(i,I)",
    ],
)
def test_checked_pivot_duplicate_star_ambiguous_name(session, outer):
    session._conn.execute("CREATE TABLE t AS SELECT 5::BIGINT AS x, 1::DOUBLE AS y")
    session.catalog.add_table("t", session.catalog.get_columns("t"))
    df = session.sql(
        outer.format("SELECT * FROM t PIVOT(SUM(x) AS s, COUNT(*) AS n FOR y IN (1.0 AS a))"),
        dialect="spark",
        qualify=False,
    )
    with pytest.raises(duckdb.BinderException, match="(?i)ambiguous_reference"):
        df.collect()
    with pytest.raises(duckdb.BinderException, match="(?i)ambiguous_reference"):
        session._conn.execute(df.sql(optimize=False))


@pytest.mark.parametrize("mode", ["registered", "qualified", "late"])
@pytest.mark.parametrize(
    "outer",
    [
        "SELECT w.* FROM ({}) w(i,I)",
        "WITH w AS ({}) SELECT p.* FROM w AS p(i,I)",
    ],
)
def test_checked_pivot_duplicate_star_reader(session, mode, outer):
    _check_pivot_aggregate(
        session,
        mode,
        "(CAST(5 AS BIGINT), CAST(1 AS DOUBLE)), (1,1)",
        "SUM(x) AS s, COUNT(*) AS n",
        (6, 2),
        [("i", "BIGINT"), ("I", "BIGINT")],
        outer=outer,
    )


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize(
    "data",
    [
        "SELECT 5::BIGINT AS x, 1::DOUBLE AS y, 7 AS g",
        "SELECT 5::BIGINT AS x, 1::DOUBLE AS y, 7 AS g WHERE FALSE",
        "SELECT * FROM (VALUES (9223372036854775807::BIGINT,1::DOUBLE,7),(1,1,7),(-1,1,7)) v(x,y,g)",
    ],
)
@pytest.mark.parametrize(
    "outer",
    [
        "WITH w(i,j) AS ({}) SELECT j FROM w",
        "SELECT j FROM ({}) w(i,j)",
        "WITH w AS ({}) SELECT i FROM w p(i,j)",
        "WITH w(i,j,k,l) AS ({}) SELECT j FROM w",
        "WITH w AS ({}), u(i,j) AS (SELECT * FROM w) SELECT i FROM u",
    ],
)
def test_checked_pivot_known_arity(session, qualify, data, outer):
    c = session._conn
    c.execute("CREATE TABLE t AS " + data)
    session.catalog.add_table("t", session.catalog.get_columns("t"))
    df = session.sql(
        outer.format(
            "SELECT * FROM t PIVOT(SUM(x) AS s, CAST(COUNT(*) AS BIGINT) AS n FOR y IN (1.0 AS a))"
        ),
        dialect="spark",
        qualify=qualify,
    )
    # A mismatched list fails at binding even when no rows would reach SUM.
    with pytest.raises(duckdb.BinderException, match="(?i)assignment_arity_mismatch"):
        df.collect()
    for query in [df.sql(optimize=False), df.sql(), df.sql(optimize=True)]:
        with pytest.raises(duckdb.BinderException, match="(?i)assignment_arity_mismatch"):
            c.execute("DESCRIBE " + query)


@pytest.mark.parametrize(
    "outer", ["WITH w(i,j) AS ({}) SELECT j FROM w", "SELECT j FROM ({}) w(i,j)"]
)
@pytest.mark.parametrize("edge, step", [(2**63 - 1, 1), (-(2**63), -1)])
@pytest.mark.parametrize(
    "count, dtype",
    [
        ("COUNT(*)", "BIGINT"),
        ("CAST(COUNT(*) AS BIGINT)", "BIGINT"),
        ("CAST(COUNT(*) AS DECIMAL(10,0))", "DECIMAL(10,0)"),
    ],
)
def test_checked_pivot_positional_count(session, outer, edge, step, count, dtype):
    # Without qualification the star and the positional names survive until lowering.
    _check_pivot_aggregate(
        session,
        "registered",
        f"(CAST('{edge}' AS BIGINT), CAST(1 AS DOUBLE)), ({step},1)",
        f"SUM(x) AS s, {count} AS n",
        (2,),
        [("j", dtype)],
        outer=outer,
    )


@pytest.mark.parametrize(
    "inner, outer, fields, expected",
    [
        ("*", "WITH w AS ({}) SELECT a_n AS j FROM w", ["j"], (3,)),
        ("a_n, a_s", "WITH w(j,i) AS ({}) SELECT j FROM w", ["j"], (3,)),
        ("*", "WITH w(i,j) AS ({}) SELECT i FROM w", ["i"], None),
        ("*", "SELECT i,j FROM ({}) w(i,j)", ["i", "j"], None),
        ("*", "WITH w(i,j) AS ({}) SELECT j FROM w WHERE i > 0", ["j"], None),
        ("a_n, a_s", "SELECT i FROM ({}) w(j,i)", ["i"], None),
    ],
)
def test_checked_pivot_positional_demand(session, inner, outer, fields, expected):
    _check_pivot_aggregate(
        session,
        "registered",
        "(CAST('9223372036854775807' AS BIGINT), CAST(1 AS DOUBLE)), (1,1), (-1,1)",
        "SUM(x) AS s, CAST(COUNT(*) AS BIGINT) AS n",
        expected,
        [(name, "BIGINT") for name in fields],
        overflow="Overflow in HUGEINT addition" if expected is None else None,
        projection=inner,
        outer=outer,
    )


@pytest.mark.parametrize("mode", ["registered", "qualified"])
def test_checked_pivot_positional_order(session, mode):
    _check_pivot_aggregate(
        session,
        mode,
        "(CAST('9223372036854775807' AS BIGINT), CAST(1 AS DOUBLE)), (-1,1), (1,1)",
        "SUM(x) AS s, CAST(COUNT(*) AS BIGINT) AS n",
        (3, 2**63 - 1),
        [("j", "BIGINT"), ("i", "BIGINT")],
        outer="WITH w(i,j) AS ({}) SELECT j,i FROM w",
    )


@pytest.mark.parametrize("mode", ["registered", "late"])
@pytest.mark.parametrize(
    "outer", ["WITH w(h,i,j) AS ({}) SELECT j,h FROM w", "SELECT j,h FROM ({}) w(h,i,j)"]
)
def test_checked_pivot_positional_group_key(session, mode, outer):
    _check_pivot_aggregate(
        session,
        mode,
        "(CAST('9223372036854775807' AS BIGINT), CAST(1 AS DOUBLE),7), (1,1,7)",
        "SUM(x) AS s, CAST(COUNT(*) AS BIGINT) AS n",
        (2, 7),
        [("j", "BIGINT"), ("h", "INTEGER")],
        outer=outer,
        fields="x,y,g",
    )


@pytest.mark.parametrize("projection", ["i", "j"])
def test_checked_pivot_positional_late(session, projection):
    _check_pivot_aggregate(
        session,
        "late",
        "(CAST('-9223372036854775808' AS BIGINT), CAST(1 AS DOUBLE)), (-1,1), (1,1)",
        "SUM(x) AS s, CAST(COUNT(*) AS BIGINT) AS n",
        (3,),
        [(projection, "BIGINT")],
        overflow="Overflow in HUGEINT addition" if projection == "i" else None,
        outer=f"WITH w(i,j) AS ({{}}) SELECT {projection} FROM w",
    )


@pytest.mark.parametrize(
    "outer", ["WITH w(i,j) AS ({}) SELECT j FROM w", "SELECT j FROM ({}) w(i,j)"]
)
def test_checked_pivot_positional_arity(session, outer):
    # An extra implicit group shifts both positions. Spark requires a complete list.
    df = session.sql(
        outer.format(
            "SELECT * FROM t PIVOT(SUM(x) AS s, CAST(COUNT(*) AS BIGINT) AS n FOR y IN (1.0 AS a))"
        ),
        dialect="spark",
        qualify=False,
    )
    queries = [df.sql(optimize=False), df.sql(), df.sql(optimize=True)]
    session._conn.execute("CREATE TABLE t AS SELECT 5::BIGINT AS x, 1::DOUBLE AS y, 7 AS g")
    for query in queries:
        with pytest.raises(duckdb.TypeMismatchException, match="different size"):
            session._conn.execute("DESCRIBE " + query)


@pytest.mark.parametrize("mode", ["registered", "qualified", "late"])
@pytest.mark.parametrize("field", ["i", "j"])
def test_checked_pivot_positional_reader(session, mode, field):
    _check_pivot_aggregate(
        session,
        mode,
        "(CAST('9223372036854775807' AS BIGINT), CAST(1 AS DOUBLE)), (1,1), (-1,1)",
        "SUM(x) AS s, CAST(COUNT(*) AS BIGINT) AS n",
        (3,),
        [(field, "BIGINT")],
        overflow="Overflow in HUGEINT addition" if field == "i" else None,
        outer=f"WITH w AS ({{}}) SELECT {field} FROM w AS p(i,j)",
    )


@pytest.mark.parametrize("mode", ["registered", "qualified"])
def test_checked_pivot_unused_global_order(session, mode):
    _check_pivot_aggregate(
        session,
        mode,
        "(CAST('9223372036854775807' AS BIGINT), CAST(1 AS DOUBLE)), (1,1), (-1,1)",
        "SUM(x) AS s, TRY_CAST(MAX(x) AS TINYINT) AS m",
        (None,),
        [("a_m", "TINYINT")],
        outer="SELECT a_m FROM ({} ORDER BY a_s LIMIT 1) p",
    )


@pytest.mark.parametrize("mode", ["registered", "qualified", "late"])
@pytest.mark.parametrize("projection", ["*", "a_s, a_m"])
def test_checked_pivot_distinct_keys(session, mode, projection):
    # DISTINCT compares the SUM only if it can collapse groups.
    _check_pivot_aggregate(
        session,
        mode,
        "(CAST('9223372036854775807' AS BIGINT), CAST(1 AS DOUBLE),0), (1,1,0), (-1,1,0)",
        "SUM(x) AS s, TRY_CAST(MAX(x) AS TINYINT) AS m",
        (None,),
        [("a_m", "TINYINT")],
        overflow=None if projection == "*" else "Overflow in HUGEINT addition",
        projection=f"DISTINCT {projection}",
        outer="SELECT a_m FROM ({}) p",
        fields="x,y,g",
    )


@pytest.mark.parametrize("mode", ["registered", "qualified", "late"])
@pytest.mark.parametrize(
    "name, value, dtype", [("a_s", 2**63 - 1, "BIGINT"), ("a_n", -1, "TINYINT")]
)
def test_checked_pivot_unused_narrowing(session, mode, name, value, dtype):
    _check_pivot_aggregate(
        session,
        mode,
        "(CAST('9223372036854775807' AS BIGINT), CAST(1 AS DOUBLE)), (-1,1), (1,1)",
        "SUM(x) AS s, TRY_CAST(MIN(x) AS TINYINT) AS n, CAST(MAX(x) AS TINYINT) AS m",
        (value,),
        [(name, dtype)],
        outer=f"WITH p AS ({{}}) SELECT {name} FROM p",
    )


@pytest.mark.parametrize("mode", ["registered", "qualified", "late"])
@pytest.mark.parametrize(
    "outer, fields",
    [
        ("SELECT * FROM ({}) p", [("a_s", "BIGINT"), ("a_m", "TINYINT")]),
        ("SELECT a_m FROM ({}) p WHERE a_s > 0", [("a_m", "TINYINT")]),
        (
            "WITH p AS ({}) SELECT l.a_m, r.a_s FROM p l CROSS JOIN p r",
            [("a_m", "TINYINT"), ("a_s", "BIGINT")],
        ),
    ],
)
def test_checked_pivot_consumed_sum(session, mode, outer, fields):
    _check_pivot_aggregate(
        session,
        mode,
        "(CAST('9223372036854775807' AS BIGINT), CAST(1 AS DOUBLE)), (1,1), (-1,1)",
        "SUM(x) AS s, TRY_CAST(MAX(x) AS TINYINT) AS m",
        None,
        fields,
        overflow="Overflow in HUGEINT addition",
        outer=outer,
    )


@pytest.mark.parametrize("mode", ["registered", "qualified", "late"])
@pytest.mark.parametrize(
    "x, divisor, expected",
    [
        ("CAST(5 AS BIGINT)", "CAST(3 AS DECIMAL(2,0))", 1),
        ("CAST(-5 AS BIGINT)", "CAST(3 AS DECIMAL(2,0))", -1),
        ("CAST('9223372036854775807' AS BIGINT)", "CAST(3 AS DECIMAL(2,0))", 3074457345618258602),
        ("CAST('-9223372036854775808' AS BIGINT)", "CAST(-3 AS DECIMAL(2,0))", 3074457345618258602),
        ("CAST('9223372036854775807.99' AS DECIMAL(22,2))", "3", 3074457345618258602),
        ("CAST('5.7' AS DECIMAL(3,1))", "CAST(-1.9 AS DECIMAL(3,1))", -3),
        ("CAST(5 AS BIGINT)", "CAST(-1.25 AS DECIMAL(3,2))", -4),
        ("CAST(5 AS BIGINT)", "-3", -1),
        ("CAST(NULL AS BIGINT)", "CAST(3 AS DECIMAL(2,0))", None),
    ],
)
def test_operand_sum_integral_division(session, mode, x, divisor, expected):
    _check_pivot_aggregate(
        session,
        mode,
        f"({x}, CAST(1 AS DOUBLE))",
        f"SUM(x DIV {divisor}) AS s, COUNT(*) AS n",
        (expected, 1),
        [("a_s", "BIGINT"), ("a_n", "BIGINT")],
    )


@pytest.mark.parametrize("mode", ["registered", "qualified", "late"])
@pytest.mark.parametrize(
    "x, divisor, expected",
    [
        (2, "'0.90000000000000000000000000000000000001' AS DECIMAL(38,38)", 2),
        (-5, "'0.50000000000000000000000000000000000000' AS DECIMAL(38,38)", -10),
        (2**63 - 1, "'1.0000000000000000000001' AS DECIMAL(29,22)", 2**63 - 2),
        (-(2**63), "-1 AS DECIMAL(2,0)", -(2**63)),
    ],
)
def test_pivot_div_wide_decimal(session, mode, x, divisor, expected):
    # A scaled numerator can need more than 38 digits even for a small quotient.
    _check_pivot_aggregate(
        session,
        mode,
        f"(CAST('{x}' AS BIGINT), CAST(1 AS DOUBLE))",
        f"SUM(x DIV CAST({divisor}))",
        (expected,),
        [("a", "BIGINT")],
    )


@pytest.mark.parametrize("mode", ["registered", "qualified", "late"])
def test_pivot_div_signed_overflow(session, mode):
    _check_pivot_aggregate(
        session,
        mode,
        "(CAST('-9223372036854775808' AS BIGINT), CAST(1 AS DOUBLE))",
        "TRY_CAST(SUM(x DIV CAST(-1 AS BIGINT)) AS INT)",
        None,
        [("a", "INTEGER")],
        overflow="Overflow in division",
    )


@pytest.mark.parametrize("mode", ["registered", "qualified", "late"])
@pytest.mark.parametrize(
    "dtype, divisor, error, reason",
    [
        ("BIGINT", "CAST(0 AS DECIMAL(2,0))", duckdb.InvalidInputException, "DIVIDE_BY_ZERO"),
        (
            "DOUBLE",
            "3",
            duckdb.BinderException,
            '(?i)Could not find key "datatype_mismatch" in struct',
        ),
    ],
)
def test_pivot_div_invalid_inputs(session, mode, dtype, divisor, error, reason):
    conn = session._conn
    create = f"CREATE TABLE t AS SELECT CAST(5 AS {dtype}) AS x, CAST(1 AS DOUBLE) AS y"
    if mode != "late":
        conn.execute(create)
        session.catalog.add_table("t", session.catalog.get_columns("t"))
    query = f"SELECT * FROM t PIVOT(SUM(x DIV {divisor}) FOR y IN (1.0 AS a))"
    df = session.sql(query, dialect="spark", qualify=mode == "qualified")
    statements = [df.sql(optimize=False), df.sql(), df.sql(optimize=True)]
    if mode == "late":
        conn.execute(create)
    with pytest.raises(error, match=reason):
        df.collect()
    for sql in statements:
        with pytest.raises(error, match=reason):
            conn.execute(sql).fetchall()


@pytest.mark.parametrize("mode", ["registered", "qualified", "late"])
@pytest.mark.parametrize(
    "first,second,projection,aggregate,expected,names",
    [
        ("i,j", "h,h", "p.*", "x", (11, 1), ("h", "h")),
        ("i,j", "h,H", "*", "x", (11, 1), ("h", "H")),
        ("i,j", "h,h", "p.*", "x DIV CAST(3 AS DECIMAL(2,0))", (3, 1), ("h", "h")),
        ("i,I", "s,c", "p.c,p.s", "x", (1, 11), ("c", "s")),
        ("i,i", "s,c", "p.*", "x", (11, 1), ("s", "c")),
    ],
)
def test_checked_pivot_cte_reference_list(
    session, mode, first, second, projection, aggregate, expected, names
):
    _check_pivot_aggregate(
        session,
        mode,
        "(11::BIGINT, 1::DOUBLE)",
        f"SUM({aggregate}) AS s, COUNT(*) AS n",
        expected,
        [(name, "BIGINT") for name in names],
        outer=f"WITH w({first}) AS ({{}}) SELECT {projection} FROM w AS p({second})",
    )


@pytest.mark.parametrize("mode", ["registered", "qualified", "late"])
@pytest.mark.parametrize("first", ["i,j", "i,i"])
@pytest.mark.parametrize(
    "reader,overflow",
    [("p.c", False), ("p.c WHERE p.c=2", False), ("p.s", True), ("p.c WHERE p.s>0", True)],
)
def test_checked_pivot_cte_reference_demand(session, mode, first, reader, overflow):
    field, _, predicate = reader.partition(" WHERE ")
    outer = f"WITH w({first}) AS ({{}}) SELECT {field} FROM w AS p(s,c)"
    if predicate:
        outer += f" WHERE {predicate}"
    _check_pivot_aggregate(
        session,
        mode,
        "(9223372036854775807::BIGINT, 1::DOUBLE), (1,1)",
        "SUM(x) AS s, COUNT(*) AS n",
        (2,),
        [(field[-1], "BIGINT")],
        overflow="Overflow in HUGEINT addition" if overflow else None,
        outer=outer,
    )


@pytest.mark.parametrize("qualify", [False, True])
@pytest.mark.parametrize(
    "first,second,projection,error",
    [
        ("i,j", "h,H", "p.h", "ambiguous_reference"),
        ("i,j", "h,h", "h", "ambiguous_reference"),
        ("i,j", "h", "p.*", "assignment_arity_mismatch"),
        ("i,j", "h,k,l", "p.*", "assignment_arity_mismatch"),
        ("i", "h,k", "p.*", "assignment_arity_mismatch"),
        ("i,j,k", "h,k", "p.*", "assignment_arity_mismatch"),
    ],
)
def test_checked_pivot_cte_reference_binding(session, qualify, first, second, projection, error):
    conn = session._conn
    conn.execute("CREATE TABLE t (x BIGINT, y DOUBLE)")
    session.catalog.add_table("t", session.catalog.get_columns("t"))
    df = session.sql(
        f"WITH w({first}) AS (SELECT * FROM t PIVOT(SUM(x) AS s, COUNT(*) AS n FOR y IN (1.0 AS a))) "
        f"SELECT {projection} FROM w AS p({second})",
        dialect="spark",
        qualify=qualify,
    )
    with pytest.raises(duckdb.BinderException, match=f"(?i){error}"):
        df.collect()
    for stmt in [df.sql(optimize=False), df.sql(), df.sql(optimize=True)]:
        with pytest.raises(duckdb.BinderException, match=f"(?i){error}"):
            conn.execute("DESCRIBE " + stmt)
