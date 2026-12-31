import json
import typing as t
from unittest.mock import Mock, patch

import pytest
import sqlglot
from sqlglot import expressions as exp
from sqlglot.errors import OptimizeError
from sqlglot.optimizer.qualify_columns import quote_identifiers

from sqlframe.base.dataframe import OpenAIConfig
from sqlframe.base.exceptions import UnsupportedOperationError
from sqlframe.base.function_alternatives import (
    array_max_from_subquery,
    array_min_from_subquery,
    slice_bgutil,
    sort_array_bgutil,
)
from sqlframe.base.optimizer import _sqlglot_version
from sqlframe.standalone import functions as F
from sqlframe.standalone.dataframe import StandaloneDataFrame
from sqlframe.standalone.session import StandaloneSession

pytest_plugins = ["tests.common_fixtures", "tests.unit.standalone.fixtures"]


@pytest.mark.parametrize(
    "dialect", ["duckdb", "spark", "databricks", "trino", "clickhouse", "snowflake"]
)
@pytest.mark.parametrize("optimize", [False, True])
@pytest.mark.parametrize("accessor", ["getItem", "element_at"])
@pytest.mark.parametrize("key", [10, 0, -1])
def test_integer_map_keys_preserved_across_dialects(dialect, optimize, accessor, key):
    session = StandaloneSession()
    session.catalog.add_table("maps", {"m": "MAP<INT, INT>"})
    df = session.table("maps")
    value = F.col("m").getItem(key) if accessor == "getItem" else F.element_at("m", key)

    # Parse with a zero-based dialect to inspect the emitted keys without rebasing them.
    statement = sqlglot.parse_one(
        df.select(value.alias("v")).sql(
            dialect=dialect, optimize=optimize, quote_identifiers=False
        ),
        read="spark",
    )
    lookup = statement.find(exp.Bracket)
    assert lookup is not None
    assert lookup.expressions == [exp.convert(key)]


@pytest.mark.parametrize("dialect", ["duckdb", "spark", "databricks", "trino", "clickhouse"])
@pytest.mark.parametrize("optimize", [False, True])
@pytest.mark.parametrize("accessor", ["getItem", "element_at", "chained"])
@pytest.mark.parametrize("key", [10, 0, -1])
@pytest.mark.parametrize("typed", [True, False])
def test_map_from_entries_integer_keys_preserved_across_dialects(
    dialect, optimize, accessor, key, typed
):
    session = StandaloneSession()
    if typed:
        session.catalog.add_table("entries", {"data": "ARRAY<STRUCT<k: INT, v: INT>>"})
    else:
        session.catalog.add_table("entries", {"data": "UNKNOWN"})
    df = session.table("entries")
    if accessor == "chained":
        query = df.select(F.map_from_entries("data").alias("m")).select(F.col("m")[key].alias("v"))
    elif accessor == "getItem":
        query = df.select(F.map_from_entries("data").getItem(key).alias("v"))
    else:
        query = df.select(F.element_at(F.map_from_entries("data"), key).alias("v"))

    # Parse with a zero-based dialect to inspect the emitted keys without rebasing them.
    statement = sqlglot.parse_one(
        query.sql(dialect=dialect, optimize=optimize, quote_identifiers=False),
        read="spark",
    )
    lookup = statement.find(exp.Bracket)
    assert lookup is not None
    assert lookup.expressions == [exp.convert(key)]


def test_container_type_annotator_preserves_metadata_and_schema_ownership():
    from sqlglot.dialects.dialect import Dialect
    from sqlglot.schema import MappingSchema

    from sqlframe.base.transforms import ContainerTypeAnnotator

    metadata_snapshot = {
        expr_cls: dict(spec) if isinstance(spec, dict) else spec
        for expr_cls, spec in Dialect.EXPRESSION_METADATA.items()
    }

    schema = MappingSchema(
        {
            "t": {
                "m": "MAP<INT, STRUCT<k: INT, v: ARRAY<INT>>>",
                "a": "ARRAY<STRUCT<k: INT, v: ARRAY<INT>>>",
                "bad_arity": "ARRAY<STRUCT<a: INT, b: INT, c: INT>>",
            }
        },
        dialect="spark",
    )
    schema_map_type = schema.get_column_type("t", "m")
    assert isinstance(schema_map_type, exp.DataType)
    schema_value_type = schema_map_type.expressions[1]
    assert schema_value_type.parent is schema_map_type

    schema_array_type = schema.get_column_type("t", "a")
    assert isinstance(schema_array_type, exp.DataType)
    schema_elem_type = schema_array_type.expressions[0]
    assert schema_elem_type.parent is schema_array_type

    tree = sqlglot.parse_one(
        "SELECT MAP_FROM_ENTRIES(ARRAY(t.m[1]))[10][0], "
        "MAP_FROM_ENTRIES(ARRAY(t.a[0], t.a[1]))[10][0], "
        "MAP_FROM_ENTRIES(t.bad_arity) FROM t",
        read="spark",
    )
    ContainerTypeAnnotator(schema=schema).annotate(tree)

    assert schema_value_type.parent is schema_map_type
    assert schema_elem_type.parent is schema_array_type
    assert tree.expressions[2].type == exp.DataType(this=exp.DataType.Type.MAP)

    from sqlglot.optimizer.annotate_types import TypeAnnotator

    snowflake_schema = MappingSchema(dialect="snowflake")
    snowflake_tree = sqlglot.parse_one("SELECT ARRAY_CONSTRUCT(1, 2)", read="snowflake")
    expected_snowflake_tree = sqlglot.parse_one("SELECT ARRAY_CONSTRUCT(1, 2)", read="snowflake")
    ContainerTypeAnnotator(schema=snowflake_schema).annotate(snowflake_tree)
    TypeAnnotator(schema=snowflake_schema).annotate(expected_snowflake_tree)
    assert snowflake_tree.expressions[0].type == expected_snowflake_tree.expressions[0].type

    conflict_tree = sqlglot.parse_one(
        "SELECT MAP_FROM_ENTRIES(ARRAY(STRUCT(5 AS k, MAP(0, 42) AS v), "
        "STRUCT(10 AS k, ARRAY(42, 99) AS v))) AS m",
        read="spark",
    )
    ContainerTypeAnnotator(schema=MappingSchema(dialect="spark")).annotate(conflict_tree)
    conflict_map_type = conflict_tree.expressions[0].this.type
    assert conflict_map_type is not None
    assert conflict_map_type.is_type(exp.DataType.Type.MAP)
    assert conflict_map_type.expressions[1].is_type(exp.DataType.Type.UNKNOWN)

    assert Dialect.EXPRESSION_METADATA == metadata_snapshot


def test_hash_select_expression(standalone_employee: StandaloneDataFrame):
    expression = exp.select("cola").from_("table")
    assert standalone_employee._create_hash_from_expression(expression) == "t17051938"


@pytest.mark.parametrize(
    "config, expected_model",
    [
        ({"mode": "cte_only"}, "gpt-6-luna"),
        ({"model": "gpt-6.2-sol"}, "gpt-6.2-sol"),
        (OpenAIConfig(), "gpt-6-luna"),
    ],
)
def test_sql_openai_config_cte_only(standalone_session: StandaloneSession, config, expected_model):
    df = standalone_session.sql("WITH source AS (SELECT 1 AS id) SELECT id FROM source")
    original_sql = df.sql()
    parsed = sqlglot.parse_one(original_sql, read="spark").assert_is(exp.Select)
    cte_name = parsed.ctes[0].alias_or_name
    content = json.dumps({cte_name: "source_rows"})

    with patch("openai.OpenAI") as openai:
        create = openai.return_value.chat.completions.create
        create.return_value.choices = [Mock(message=Mock(content=content))]
        result = df.sql(openai_config=config)

    create.assert_called_once()
    assert create.call_args.kwargs["model"] == expected_model
    assert result == original_sql.replace(cte_name, "source_rows")


def test_sql_openai_config_full(standalone_session: StandaloneSession):
    config = {"mode": "full"}
    with patch("openai.OpenAI") as openai:
        create = openai.return_value.chat.completions.create
        create.return_value.choices = [Mock(message=Mock(content="SELECT 1 AS renamed"))]
        result = standalone_session.sql("SELECT 1 AS id").sql(openai_config=config)

    assert result == "SELECT 1 AS renamed"
    assert config == {"mode": "full"}


@pytest.mark.parametrize("optimize", [True, False])
def test_sql_empty_openai_config_behaves_like_none(standalone_session: StandaloneSession, optimize):
    df = standalone_session.sql("WITH source AS (SELECT 1 AS id) SELECT id FROM source")
    with patch("openai.OpenAI") as openai:
        assert df.sql(openai_config={}, optimize=optimize) == df.sql(optimize=optimize)

    openai.assert_not_called()


def test_cte_hashing_preserves_qualified_source_and_its_alias(
    standalone_session: StandaloneSession,
):
    standalone_session.catalog.add_table("memory.test.orders", {"order_id": "int"})
    df = standalone_session.sql(
        "WITH orders AS (SELECT order_id FROM memory.test.orders) SELECT order_id FROM orders"
    )

    statement = sqlglot.parse_one(df.sql(pretty=False, optimize=False), read="spark").assert_is(
        exp.Select
    )
    source_cte, result_cte = statement.ctes
    source = source_cte.this.args["from_"].this
    reference = result_cte.this.args["from_"].this

    assert source.name == "orders"
    assert source.db == "test"
    assert source.catalog == "memory"
    assert source.alias == "orders"
    assert source_cte.this.expressions[0].this.table == "orders"
    assert reference.name == source_cte.alias_or_name
    assert reference.alias == "orders"
    assert result_cte.this.expressions[0].this.table == "orders"


def test_cte_hashing_respects_nested_shadowing_and_table_aliases(
    standalone_session: StandaloneSession,
):
    df = standalone_session.sql("SELECT 1 AS id")
    expression = sqlglot.parse_one(
        "WITH orders AS (SELECT 1 AS id), "
        "later AS (SELECT orders.id FROM orders), "
        "physical AS (SELECT orders.id FROM memory.test.shipments AS orders) "
        "SELECT orders.id FROM orders WHERE EXISTS ("
        "WITH orders AS (SELECT 2 AS id) SELECT 1 FROM orders WHERE orders.id = 2)"
    ).assert_is(exp.Select)

    result = df._replace_cte_names_with_hashes(expression)
    outer_cte, later_cte, physical_cte = result.ctes
    inner_select = result.args["where"].this.this
    inner_cte = inner_select.ctes[0]

    assert later_cte.this.args["from_"].this.name == outer_cte.alias_or_name
    assert later_cte.this.expressions[0].table == outer_cte.alias_or_name
    physical_source = physical_cte.this.args["from_"].this
    assert physical_source.name == "shipments"
    assert physical_source.alias == "orders"
    assert physical_cte.this.expressions[0].table == "orders"
    assert result.args["from_"].this.name == outer_cte.alias_or_name
    assert result.expressions[0].table == outer_cte.alias_or_name
    assert inner_cte.alias_or_name != outer_cte.alias_or_name
    assert inner_select.args["from_"].this.name == inner_cte.alias_or_name
    assert inner_select.args["where"].this.left.table == inner_cte.alias_or_name


def test_cte_hashing_renames_nested_recursive_self_reference(
    standalone_session: StandaloneSession,
):
    df = standalone_session.sql("SELECT 1")
    expression = sqlglot.parse_one(
        "SELECT q.n FROM (WITH RECURSIVE nums(n) AS ("
        "SELECT 1 UNION ALL SELECT n + 1 FROM nums WHERE n < 3"
        ") SELECT n FROM nums) AS q"
    ).assert_is(exp.Select)

    result = df._replace_cte_names_with_hashes(expression)
    nested = result.args["from_"].this.this
    recursive_cte = nested.ctes[0]

    assert recursive_cte.this.right.args["from_"].this.name == recursive_cte.alias_or_name
    assert nested.args["from_"].this.name == recursive_cte.alias_or_name


def test_cte_hashing_preserves_correlated_qualifier_in_nested_cte(
    standalone_session: StandaloneSession,
):
    df = standalone_session.sql("SELECT 1")
    expression = sqlglot.parse_one(
        "WITH orders AS (SELECT 1 AS id) "
        "SELECT (WITH x AS (SELECT orders.id AS v) SELECT v FROM x) AS v FROM orders"
    ).assert_is(exp.Select)

    result = df._replace_cte_names_with_hashes(expression)
    outer_cte = result.ctes[0]
    inner_cte = result.expressions[0].this.this.ctes[0]

    assert inner_cte.this.expressions[0].this.table == outer_cte.alias_or_name


def test_cte_hashing_distinguishes_declared_column_names(
    standalone_session: StandaloneSession,
):
    df = standalone_session.sql("SELECT 1")
    expression = sqlglot.parse_one(
        "SELECT q.y FROM (WITH a(x) AS (SELECT 1), b(y) AS (SELECT 1) SELECT b.y FROM b) AS q"
    ).assert_is(exp.Select)

    result = df._replace_cte_names_with_hashes(expression)
    nested = result.args["from_"].this.this
    first_cte, second_cte = nested.ctes

    assert first_cte.alias_or_name != second_cte.alias_or_name
    assert first_cte.args["alias"].columns[0].name == "x"
    assert second_cte.args["alias"].columns[0].name == "y"
    assert nested.args["from_"].this.name == second_cte.alias_or_name
    assert nested.expressions[0].table == second_cte.alias_or_name


def test_columns(standalone_employee: StandaloneDataFrame):
    assert standalone_employee.columns == ["employee_id", "fname", "lname", "age", "store_id"]


def test_cache(standalone_employee: StandaloneDataFrame, compare_sql: t.Callable):
    df = standalone_employee.select("fname").cache()
    expected_statements = [
        "DROP VIEW IF EXISTS `t31563989`",
        "CACHE LAZY TABLE `t31563989` OPTIONS('storageLevel' = 'MEMORY_AND_DISK') AS SELECT CAST(`a1`.`fname` AS STRING) AS `fname` FROM VALUES (1, 'Jack', 'Shephard', 37, 1), (2, 'John', 'Locke', 65, 1), (3, 'Kate', 'Austen', 37, 2), (4, 'Claire', 'Littleton', 27, 2), (5, 'Hugo', 'Reyes', 29, 100) AS `a1`(`employee_id`, `fname`, `lname`, `age`, `store_id`)",
        "SELECT `t31563989`.`fname` AS `fname` FROM `t31563989` AS `t31563989`",
    ]
    compare_sql(df, expected_statements)


def test_persist_default(standalone_employee: StandaloneDataFrame, compare_sql: t.Callable):
    df = standalone_employee.select("fname").persist()
    expected_statements = [
        "DROP VIEW IF EXISTS `t31563989`",
        "CACHE LAZY TABLE `t31563989` OPTIONS('storageLevel' = 'MEMORY_AND_DISK_SER') AS SELECT CAST(`a1`.`fname` AS STRING) AS `fname` FROM VALUES (1, 'Jack', 'Shephard', 37, 1), (2, 'John', 'Locke', 65, 1), (3, 'Kate', 'Austen', 37, 2), (4, 'Claire', 'Littleton', 27, 2), (5, 'Hugo', 'Reyes', 29, 100) AS `a1`(`employee_id`, `fname`, `lname`, `age`, `store_id`)",
        "SELECT `t31563989`.`fname` AS `fname` FROM `t31563989` AS `t31563989`",
    ]
    compare_sql(df, expected_statements)


def test_persist_storagelevel(standalone_employee: StandaloneDataFrame, compare_sql: t.Callable):
    df = standalone_employee.select("fname").persist("DISK_ONLY_2")
    expected_statements = [
        "DROP VIEW IF EXISTS `t31563989`",
        "CACHE LAZY TABLE `t31563989` OPTIONS('storageLevel' = 'DISK_ONLY_2') AS SELECT CAST(`a1`.`fname` AS STRING) AS `fname` FROM VALUES (1, 'Jack', 'Shephard', 37, 1), (2, 'John', 'Locke', 65, 1), (3, 'Kate', 'Austen', 37, 2), (4, 'Claire', 'Littleton', 27, 2), (5, 'Hugo', 'Reyes', 29, 100) AS `a1`(`employee_id`, `fname`, `lname`, `age`, `store_id`)",
        "SELECT `t31563989`.`fname` AS `fname` FROM `t31563989` AS `t31563989`",
    ]
    compare_sql(df, expected_statements)


def test_with_column_duplicate_alias(standalone_employee: StandaloneDataFrame):
    df = standalone_employee.withColumn("fName", F.col("age").cast("string"))
    assert df.columns == ["employee_id", "fName", "lname", "age", "store_id"]
    # Make sure that the new columns is added with an alias to `fname`
    assert (
        df.sql(pretty=False)
        == "SELECT `a1`.`employee_id` AS `employee_id`, CAST(`a1`.`age` AS STRING) AS `fName`, CAST(`a1`.`lname` AS STRING) AS `lname`, `a1`.`age` AS `age`, `a1`.`store_id` AS `store_id` FROM VALUES (1, 'Jack', 'Shephard', 37, 1), (2, 'John', 'Locke', 65, 1), (3, 'Kate', 'Austen', 37, 2), (4, 'Claire', 'Littleton', 27, 2), (5, 'Hugo', 'Reyes', 29, 100) AS `a1`(`employee_id`, `fname`, `lname`, `age`, `store_id`)"
    )


def test_with_columns(standalone_employee: StandaloneDataFrame):
    df = standalone_employee.withColumns({"new_col1": F.col("age"), "new_col2": F.col("store_id")})
    assert df.columns == [
        "employee_id",
        "fname",
        "lname",
        "age",
        "store_id",
        "new_col1",
        "new_col2",
    ]
    assert (
        df.sql(pretty=False)
        == "SELECT `a1`.`employee_id` AS `employee_id`, CAST(`a1`.`fname` AS STRING) AS `fname`, CAST(`a1`.`lname` AS STRING) AS `lname`, `a1`.`age` AS `age`, `a1`.`store_id` AS `store_id`, `a1`.`age` AS `new_col1`, `a1`.`store_id` AS `new_col2` FROM VALUES (1, 'Jack', 'Shephard', 37, 1), (2, 'John', 'Locke', 65, 1), (3, 'Kate', 'Austen', 37, 2), (4, 'Claire', 'Littleton', 27, 2), (5, 'Hugo', 'Reyes', 29, 100) AS `a1`(`employee_id`, `fname`, `lname`, `age`, `store_id`)"
    )


def test_with_columns_renamed(standalone_employee: StandaloneDataFrame):
    df = standalone_employee.withColumnsRenamed(
        {"fname": "first_name", "lname": "last_name", "nonexistent_col": "new_name"}
    )
    assert df.columns == [
        "employee_id",
        "first_name",
        "last_name",
        "age",
        "store_id",
    ]
    assert (
        df.sql(pretty=False)
        == "SELECT `a1`.`employee_id` AS `employee_id`, CAST(`a1`.`fname` AS STRING) AS `first_name`, CAST(`a1`.`lname` AS STRING) AS `last_name`, `a1`.`age` AS `age`, `a1`.`store_id` AS `store_id` FROM VALUES (1, 'Jack', 'Shephard', 37, 1), (2, 'John', 'Locke', 65, 1), (3, 'Kate', 'Austen', 37, 2), (4, 'Claire', 'Littleton', 27, 2), (5, 'Hugo', 'Reyes', 29, 100) AS `a1`(`employee_id`, `fname`, `lname`, `age`, `store_id`)"
    )


def test_with_columns_renamed_nonexistent(standalone_employee: StandaloneDataFrame):
    # Test that non-existent columns are silently ignored
    df = standalone_employee.withColumnsRenamed({"nonexistent_col": "new_name"})
    # Verify that the DataFrame columns remain unchanged
    assert df.columns == ["employee_id", "fname", "lname", "age", "store_id"]


def test_transform(standalone_employee: StandaloneDataFrame):
    def cast_all_to_int(input_df):
        return input_df.select([F.col(col_name).cast("int") for col_name in input_df.columns])

    def sort_columns_asc(input_df):
        return input_df.select(*sorted(input_df.columns))

    df = standalone_employee.transform(cast_all_to_int).transform(sort_columns_asc)
    assert df.columns == ["age", "employee_id", "fname", "lname", "store_id"]
    assert df.sql(pretty=False, optimize=False).endswith(
        "SELECT CAST(`employee_id` AS INT) AS `employee_id`, CAST(`fname` AS INT) AS `fname`, CAST(`lname` AS INT) AS `lname`, CAST(`age` AS INT) AS `age`, CAST(`store_id` AS INT) AS `store_id` FROM `t51718876`) SELECT `age` AS `age`, `employee_id` AS `employee_id`, `fname` AS `fname`, `lname` AS `lname`, `store_id` AS `store_id` FROM `t16881256`"
    )


# https://github.com/eakmanrq/sqlframe/issues/19
def test_with_column_dual_expression(standalone_employee: StandaloneDataFrame):
    df1 = standalone_employee.withColumn("new_col1", standalone_employee.age)
    df2 = df1.withColumn("new_col2", standalone_employee.store_id)
    assert df2.columns == [
        "employee_id",
        "fname",
        "lname",
        "age",
        "store_id",
        "new_col1",
        "new_col2",
    ]
    assert (
        df2.sql(pretty=False)
        == "SELECT `a1`.`employee_id` AS `employee_id`, CAST(`a1`.`fname` AS STRING) AS `fname`, CAST(`a1`.`lname` AS STRING) AS `lname`, `a1`.`age` AS `age`, `a1`.`store_id` AS `store_id`, `a1`.`age` AS `new_col1`, `a1`.`store_id` AS `new_col2` FROM VALUES (1, 'Jack', 'Shephard', 37, 1), (2, 'John', 'Locke', 65, 1), (3, 'Kate', 'Austen', 37, 2), (4, 'Claire', 'Littleton', 27, 2), (5, 'Hugo', 'Reyes', 29, 100) AS `a1`(`employee_id`, `fname`, `lname`, `age`, `store_id`)"
    )


def test_where_expr(standalone_employee: StandaloneDataFrame):
    df = standalone_employee.where("fname = 'Jack' AND age = 37")
    assert df.columns == ["employee_id", "fname", "lname", "age", "store_id"]
    assert (
        df.sql(pretty=False)
        == "SELECT `a1`.`employee_id` AS `employee_id`, CAST(`a1`.`fname` AS STRING) AS `fname`, CAST(`a1`.`lname` AS STRING) AS `lname`, `a1`.`age` AS `age`, `a1`.`store_id` AS `store_id` FROM VALUES (1, 'Jack', 'Shephard', 37, 1), (2, 'John', 'Locke', 65, 1), (3, 'Kate', 'Austen', 37, 2), (4, 'Claire', 'Littleton', 27, 2), (5, 'Hugo', 'Reyes', 29, 100) AS `a1`(`employee_id`, `fname`, `lname`, `age`, `store_id`) WHERE `a1`.`age` = 37 AND CAST(`a1`.`fname` AS STRING) = 'Jack'"
    )


def test_missing_method(standalone_employee: StandaloneDataFrame):
    with pytest.raises(
        UnsupportedOperationError, match="Tried to call a column which is unexpected.*"
    ):
        standalone_employee.missing_method("blah")


def test_expand_star(standalone_employee: StandaloneDataFrame):
    assert (
        standalone_employee.select("*").sql(pretty=False, optimize=False)
        == "WITH `t51718876` AS (SELECT CAST(`employee_id` AS INT) AS `employee_id`, CAST(`fname` AS STRING) AS `fname`, CAST(`lname` AS STRING) AS `lname`, CAST(`age` AS INT) AS `age`, CAST(`store_id` AS INT) AS `store_id` FROM VALUES (1, 'Jack', 'Shephard', 37, 1), (2, 'John', 'Locke', 65, 1), (3, 'Kate', 'Austen', 37, 2), (4, 'Claire', 'Littleton', 27, 2), (5, 'Hugo', 'Reyes', 29, 100) AS `a1`(`employee_id`, `fname`, `lname`, `age`, `store_id`)) SELECT `employee_id` AS `employee_id`, `fname` AS `fname`, `lname` AS `lname`, `age` AS `age`, `store_id` AS `store_id` FROM `t51718876`"
    )


def test_expand_star_table_alias(standalone_employee: StandaloneDataFrame):
    assert (
        standalone_employee.alias("blah").select("blah.*").sql(pretty=False, optimize=False)
        == "WITH `t51718876` AS (SELECT CAST(`employee_id` AS INT) AS `employee_id`, CAST(`fname` AS STRING) AS `fname`, CAST(`lname` AS STRING) AS `lname`, CAST(`age` AS INT) AS `age`, CAST(`store_id` AS INT) AS `store_id` FROM VALUES (1, 'Jack', 'Shephard', 37, 1), (2, 'John', 'Locke', 65, 1), (3, 'Kate', 'Austen', 37, 2), (4, 'Claire', 'Littleton', 27, 2), (5, 'Hugo', 'Reyes', 29, 100) AS `a1`(`employee_id`, `fname`, `lname`, `age`, `store_id`)), `t37842204` AS (SELECT `employee_id`, `fname`, `lname`, `age`, `store_id` FROM `t51718876`) SELECT `t37842204`.`employee_id` AS `employee_id`, `t37842204`.`fname` AS `fname`, `t37842204`.`lname` AS `lname`, `t37842204`.`age` AS `age`, `t37842204`.`store_id` AS `store_id` FROM `t37842204`"
    )


def test_lineage(standalone_employee: StandaloneDataFrame):
    assert (
        standalone_employee.lineage("age").source.sql()
        == """SELECT "a1"."age" AS "age" FROM (VALUES (1, 'Jack', 'Shephard', 37, 1), (2, 'John', 'Locke', 65, 1), (3, 'Kate', 'Austen', 37, 2), (4, 'Claire', 'Littleton', 27, 2), (5, 'Hugo', 'Reyes', 29, 100)) AS "a1"("employee_id", "fname", "lname", "age", "store_id")"""
    )
    assert (
        standalone_employee.session.sql("SELECT * FROM employee").lineage("age").source.sql()
        == 'SELECT "employee"."age" AS "age" FROM "employee" AS "employee"'
    )


# Issue: https://github.com/eakmanrq/sqlframe/issues/286
def test_unquoted_identifiers(standalone_employee: StandaloneDataFrame):
    assert (
        standalone_employee.sql(dialect="snowflake", pretty=False, quote_identifiers=False)
        == """SELECT A1.EMPLOYEE_ID AS "employee_id", CAST(A1.FNAME AS VARCHAR) AS "fname", CAST(A1.LNAME AS VARCHAR) AS "lname", A1.AGE AS "age", A1.STORE_ID AS "store_id" FROM (VALUES (1, 'Jack', 'Shephard', 37, 1), (2, 'John', 'Locke', 65, 1), (3, 'Kate', 'Austen', 37, 2), (4, 'Claire', 'Littleton', 27, 2), (5, 'Hugo', 'Reyes', 29, 100)) AS A1(EMPLOYEE_ID, FNAME, LNAME, AGE, STORE_ID)"""
    )


# https://github.com/eakmanrq/sqlframe/issues/356
def test_aliased_dictionary_agg(standalone_employee: StandaloneDataFrame):
    assert (
        standalone_employee.groupBy("fname").agg({"age": "avg", "lname": "count"}).sql(pretty=False)
        == "SELECT CAST(`a1`.`fname` AS STRING) AS `fname`, AVG(`a1`.`age`) AS `avg(age)`, COUNT(CAST(`a1`.`lname` AS STRING)) AS `count(lname)` FROM VALUES (1, 'Jack', 'Shephard', 37, 1), (2, 'John', 'Locke', 65, 1), (3, 'Kate', 'Austen', 37, 2), (4, 'Claire', 'Littleton', 27, 2), (5, 'Hugo', 'Reyes', 29, 100) AS `a1`(`employee_id`, `fname`, `lname`, `age`, `store_id`) GROUP BY CAST(`a1`.`fname` AS STRING)"
    )


def test_aliased_group_by(standalone_employee: StandaloneDataFrame):
    assert (
        standalone_employee.alias("employee")
        .select(F.col("employee.fname"))
        .groupBy(F.col("employee.fname"))
        .count()
        .sql(pretty=False)
        == "SELECT CAST(`a1`.`fname` AS STRING) AS `fname`, COUNT(*) AS `count` FROM VALUES (1, 'Jack', 'Shephard', 37, 1), (2, 'John', 'Locke', 65, 1), (3, 'Kate', 'Austen', 37, 2), (4, 'Claire', 'Littleton', 27, 2), (5, 'Hugo', 'Reyes', 29, 100) AS `a1`(`employee_id`, `fname`, `lname`, `age`, `store_id`) GROUP BY CAST(`a1`.`fname` AS STRING)"
    )


# https://github.com/eakmanrq/sqlframe/issues/549
def test_chained_with_column_renamed_after_join(standalone_session: StandaloneSession):
    """Test that chaining multiple withColumnRenamed after a join doesn't produce duplicate columns."""
    from sqlframe.standalone import types as T

    schema_a = T.StructType(
        [
            T.StructField("foo", T.IntegerType(), False),
            T.StructField("bar", T.StringType(), False),
            T.StructField("baz", T.IntegerType(), False),
        ]
    )
    schema_b = T.StructType(
        [
            T.StructField("foo", T.IntegerType(), False),
            T.StructField("baz", T.IntegerType(), False),
            T.StructField("qux", T.StringType(), False),
        ]
    )
    df_a = standalone_session.createDataFrame([(1, "a", 10)], schema=schema_a)
    df_b = standalone_session.createDataFrame([(1, 20, "b")], schema=schema_b)

    joined = df_a.join(df_b, df_a["foo"] == df_b["foo"])
    renamed = joined.withColumnRenamed("bar", "bar2").withColumnRenamed("qux", "qux2")

    sql = renamed.sql(pretty=False)
    # The SQL should have correct table-qualified references for both tables
    # Before the fix, the CTE conversion caused all ambiguous columns to resolve to `a1`
    assert "`a2`.`foo`" in sql, f"Expected a2.foo in SQL but got: {sql}"
    assert "`a2`.`baz`" in sql, f"Expected a2.baz in SQL but got: {sql}"
    columns = renamed.columns
    assert "bar2" in columns
    assert "qux2" in columns
    assert "bar" not in columns
    assert "qux" not in columns


# https://github.com/eakmanrq/sqlframe/issues/184
def test_join_select_join_alias_resolution(standalone_session: StandaloneSession):
    """Test that alias references resolve correctly after join().select().join() chain."""
    from sqlframe.standalone import types as T

    # Both employee and store share "store_id" column to reproduce the ambiguity issue
    employee_schema = T.StructType(
        [
            T.StructField("employee_id", T.IntegerType(), False),
            T.StructField("fname", T.StringType(), False),
            T.StructField("store_id", T.IntegerType(), False),
        ]
    )
    store_schema = T.StructType(
        [
            T.StructField("store_id", T.IntegerType(), False),
            T.StructField("store_name", T.StringType(), False),
        ]
    )
    district_schema = T.StructType(
        [
            T.StructField("district_id", T.IntegerType(), False),
            T.StructField("district_name", T.StringType(), False),
        ]
    )

    employee = standalone_session.createDataFrame([(10, "Jack", 10)], schema=employee_schema)
    store = standalone_session.createDataFrame([(10, "Main St")], schema=store_schema)
    district = standalone_session.createDataFrame([(10, "Downtown")], schema=district_schema)

    result = (
        employee.alias("employee")
        .join(
            store.filter(F.col("store_name") != "test").alias("store"),
            on=F.col("employee.employee_id") == F.col("store.store_id"),
        )
        .select(
            F.col("employee.employee_id"),
            F.col("employee.fname"),
            F.col("employee.store_id"),
            F.col("store.store_id"),
            F.col("store.store_name"),
        )
        .join(
            district.alias("district"),
            on=F.col("store.store_id") == F.col("district.district_id"),
        )
    )

    sql = result.sql(pretty=False, optimize=False)
    # After the first join is wrapped into a CTE, "store.store_id" in the second join's
    # ON clause should resolve to the wrapper CTE, not the inner store CTE.
    # Parse the outer query's FROM/JOIN tables and verify the ON clause only references those.
    parsed = sqlglot.parse_one(sql, dialect="spark")
    # Get tables in the outer FROM clause
    from_tables = set()
    if parsed.args.get("from_"):
        from_tables.add(parsed.args["from_"].this.alias_or_name)
    if parsed.args.get("joins"):
        for join in parsed.args["joins"]:
            from_tables.add(join.this.alias_or_name)
    # Get tables referenced in the ON clause
    on_clause = parsed.args["joins"][-1].args["on"]
    on_tables = {col.table for col in on_clause.find_all(exp.Column) if col.table}
    # All tables in ON clause must be in FROM clause
    assert on_tables.issubset(from_tables), (
        f"ON clause references {on_tables - from_tables} which are not in FROM {from_tables}"
    )


def _id_value_dataframe(session: StandaloneSession) -> StandaloneDataFrame:
    from sqlframe.standalone import types as T

    schema = T.StructType(
        [
            T.StructField("id", T.IntegerType(), False),
            T.StructField("value", T.IntegerType(), False),
        ]
    )
    return session.createDataFrame([(1, 2)], schema=schema).where(F.col("value") > 0)


def _cte_texts(df: StandaloneDataFrame) -> t.List[str]:
    return [cte.sql(dialect="spark") for cte in df.expression.ctes]


# https://github.com/eakmanrq/sqlframe/issues/739
def test_derived_dataframe_shares_finished_ctes(standalone_employee: StandaloneDataFrame):
    base = standalone_employee.select("employee_id", "age").select("employee_id", "age")
    derived = base.where(F.col("age") > 1).select("employee_id").select("employee_id")

    assert len(base.expression.ctes) > 1
    assert len(derived.expression.ctes) > len(base.expression.ctes)
    for base_cte, derived_cte in zip(base.expression.ctes, derived.expression.ctes):
        assert derived_cte is base_cte


def test_join_renaming_a_shared_cte_leaves_the_other_dataframe_unchanged(
    standalone_session: StandaloneSession,
):
    df = _id_value_dataframe(standalone_session)
    left = df.alias("a")
    right = df.alias("b")
    right_ctes = _cte_texts(right)

    # Both sides hold a CTE with the same name and body but a different sequence id, so the
    # join adds a renamed copy of the right side's CTE.
    joined = left.join(right, on=F.col("a.id") == F.col("b.id"))

    assert _cte_texts(right) == right_ctes
    assert len(joined.expression.ctes) > len(left.expression.ctes)


def test_join_by_column_name_references_the_renamed_right_side(
    standalone_session: StandaloneSession,
):
    right = _id_value_dataframe(standalone_session).alias("b")
    left = right.alias("c")
    right_ctes = _cte_texts(right)

    # The right side's leaf CTE collides with one of the left side's and is renamed.
    joined = left.join(right, on="id")

    assert _cte_texts(right) == right_ctes
    parsed = sqlglot.parse_one(joined.sql(pretty=False, optimize=False), dialect="spark")
    from_tables = {parsed.args["from_"].this.alias_or_name}
    from_tables.update(join.this.alias_or_name for join in parsed.args.get("joins") or [])
    on_clause = parsed.args["joins"][-1].args["on"]
    on_tables = {col.table for col in on_clause.find_all(exp.Column) if col.table}
    assert len(on_tables) == 2
    assert on_tables.issubset(from_tables)


def test_join_hint_leaves_the_hinted_ctes_intact(standalone_session: StandaloneSession):
    df = _id_value_dataframe(standalone_session)
    left = df.alias("a")
    right = df.where(F.col("id") > 0).alias("b").hint("broadcast")
    joined = left.join(right, on=F.col("a.id") == F.col("b.id"))

    assert "BROADCAST" in joined.sql(pretty=False, optimize=False)
    for cte in joined.expression.ctes:
        for node in cte.walk():
            for child in node.iter_expressions():
                assert child.parent is node


@pytest.mark.parametrize("alias", [None, "other"])
def test_join_and_order_by_function_without_its_alias(
    standalone_session: StandaloneSession, alias: t.Optional[str]
):
    def aliased(column):
        return column.alias(alias) if alias else column

    left = _id_value_dataframe(standalone_session).alias("a")
    right = _id_value_dataframe(standalone_session).alias("b")
    condition = F.coalesce(F.col("a.id") == F.col("b.id"), F.lit(False))

    joined = left.join(right, aliased(condition))
    ordered = left.orderBy(aliased(F.abs("value")), aliased(F.abs("id")), ascending=[False, True])

    on = joined.expression.args["joins"][-1].args["on"]
    order = ordered.expression.args["order"]
    for column in [*on.find_all(exp.Column), *order.find_all(exp.Column)]:
        column.set("table", None)
    assert on.sql(dialect="spark") == "COALESCE(id = id, FALSE)"
    assert order.sql(dialect="spark").strip() == "ORDER BY ABS(value) DESC, ABS(id) ASC"


def _order_text(df: StandaloneDataFrame) -> str:
    return df.expression.args["order"].sql(dialect="spark").strip()


def test_order_by_keeps_sql_that_finds_the_right_column(standalone_session: StandaloneSession):
    # The source has no `size`, and the projection has no `value`
    df = _id_value_dataframe(standalone_session).select("id", F.length("value").alias("size"))

    for columns, expected in (
        (["id", "size"], "ORDER BY id, size"),
        ([F.col("size").desc()], "ORDER BY size DESC"),
        ([F.abs("size").desc()], "ORDER BY ABS(size) DESC"),
        ([F.col("size") * 2, F.abs("id").asc()], "ORDER BY (size * 2), ABS(id) ASC"),
        ([F.abs("value").desc()], "ORDER BY ABS(value) DESC"),
        ([1, F.lit(2)], "ORDER BY 1, 2"),
    ):
        ordered = df.orderBy(*columns)

        assert _order_text(ordered) == expected
        assert _cte_texts(ordered) == _cte_texts(df)


def test_order_by_keeps_sql_after_a_join(standalone_session: StandaloneSession):
    left = _id_value_dataframe(standalone_session)
    right = standalone_session.createDataFrame([(1, 3)], ["id", "size"])
    joined = left.join(right, "id")
    # The projection has the same `value`, but without the name of its table
    grouped = joined.groupBy("value").agg(F.max("size").alias("size"))
    table = joined.expression.args["from_"].this.name

    for df in (joined, grouped):
        for column, expected in (
            ("value", f"ORDER BY {table}.value"),
            (F.length("value").desc(), f"ORDER BY LENGTH({table}.value) DESC"),
            (F.length("value"), f"ORDER BY LENGTH({table}.value) ASC"),
        ):
            ordered = df.orderBy(column)

            assert _order_text(ordered) == expected
            assert _cte_texts(ordered) == _cte_texts(df)


def test_order_by_uses_the_projected_column_after_a_join(standalone_session: StandaloneSession):
    left = _id_value_dataframe(standalone_session)
    right = standalone_session.createDataFrame([(1, "a")], ["id", "value"])
    other = standalone_session.createDataFrame([(1, 3)], ["id", "size"])
    condition = left.id == right.id
    chained = left.join(right, condition).join(other, right.id == other.id)

    # The two columns are equal, so the first one of them, which has always been here, is right as well
    for selected in (
        left.join(right, condition).select(right.id),
        left.join(right, [left.value != right.value, right.id == left.id]).select(right.id),
        left.join(right, left.id.eqNullSafe(right.id)).select(right.id),
        left.crossJoin(right).where(condition).select(right.id),
        chained.select(other.id),
    ):
        table = selected.expression.args["from_"].this.name
        for column, expected in (
            ("id", "id"),
            (F.col("id").desc(), "id DESC"),
            (F.abs("id").desc(), "ABS(id) DESC"),
        ):
            ordered = selected.orderBy(column)
            assert _order_text(ordered) == f"ORDER BY {expected.replace('id', f'{table}.id')}"
            assert _cte_texts(ordered) == _cte_texts(selected)

    # These can be different, so it has to be the one of the projection
    for selected, name in (
        (left.join(right, condition).select(left.id, right.value), "value"),
        (left.join(right, condition | (left.value == right.value)).select(right.id), "id"),
        (left.join(right, condition, "left").select(right.id), "id"),
    ):
        table = selected.expression.args["joins"][0].this.name
        for df in (selected, selected.orderBy("id")):
            for column in (name, F.col(name), selected[name]):
                ordered = df.orderBy(column)
                assert _order_text(ordered) == f"ORDER BY {table}.{name}"
                assert _cte_texts(ordered) == _cte_texts(selected)


def test_order_by_replaces_an_earlier_order(standalone_session: StandaloneSession):
    df = _id_value_dataframe(standalone_session)
    table = df.expression.args["from_"].this.name

    for first in ("id", F.abs("id"), ["id", "value"]):
        for column, expected in (
            ("value", f"ORDER BY {table}.value"),
            (F.col("value").desc(), f"ORDER BY {table}.value DESC"),
            (F.length("value"), f"ORDER BY LENGTH({table}.value) ASC"),
        ):
            assert _order_text(df.orderBy(first).orderBy(column)) == expected


def test_order_by_keeps_a_cte_for_a_name_that_is_gone(standalone_session: StandaloneSession):
    source = _id_value_dataframe(standalone_session)
    df = source.select("id", F.length("value").alias("value"))

    for column in (["value"], F.col("value").alias("key")):
        ordered = df.orderBy(column)
        # SQLGlot moves the ORDER BY into the last query, which can return the same `value`
        for result in (ordered.select("value", "id"), ordered.where("id > 0"), ordered.limit(1)):
            assert "WITH" not in result.sql()
            assert "ORDER BY" in result.sql()
        for result in (ordered.select("id"), ordered.withColumn("value", F.col("id"))):
            assert "WITH" in result.sql()


def test_order_by_reads_a_replaced_column_from_a_cte(standalone_session: StandaloneSession):
    source = _id_value_dataframe(standalone_session)
    df = source.select("id", F.length("value").alias("value"))

    for column in (F.abs("value"), F.abs(df.value), F.abs(df.value).asc()):
        ordered = df.orderBy(column)

        cte_name = ordered.expression.ctes[-1].alias
        assert len(ordered.expression.ctes) == len(df.expression.ctes) + 1
        assert _order_text(ordered) == f"ORDER BY ABS({cte_name}.value) ASC"


def test_order_by_keeps_the_inputs_of_the_projection(standalone_session: StandaloneSession):
    source = standalone_session.createDataFrame([(1, 5), (2, 3)], "id int, value int")
    df = source.where("id > 1").select(F.col("value").alias("ID"), F.col("id").alias("key"))

    # SQLGlot before version 30.22 can take an earlier output, like the new `ID`, for an input
    for column, expected in (
        (df.ID, "`a1`.`value`"),
        ("ID", "`a1`.`value`"),
        (df.ID + 1, "`a1`.`value` + 1"),
        (F.abs("ID"), "ABS(`a1`.`value`)"),
        (F.abs(df.ID).alias("key"), "ABS(`a1`.`value`)"),
    ):
        assert df.orderBy(column).sql(pretty=False) == (
            "SELECT `a1`.`value` AS `ID`, `a1`.`id` AS `key`"
            " FROM VALUES (1, 5), (2, 3) AS `a1`(`id`, `value`)"
            f" WHERE `a1`.`id` > 1 ORDER BY {expected}"
        )


@pytest.mark.parametrize("dialect", ["duckdb", "postgres", "spark"])
def test_order_by_keeps_the_values_of_the_unsorted_query(dialect: str):
    session = StandaloneSession.builder.config("sqlframe.output.dialect", dialect).getOrCreate()
    source = session.createDataFrame([(1, 5, 7), (2, 3, 8)], "id int, value int, other int")
    table = source.expression.args["from_"].alias_or_name
    first = source.select(
        F.col("other").alias("value"), F.col("value").alias("id"), source.value.alias("old")
    )
    # SQLGlot before version 30.22 takes both `value` above and `id` here for the output before them.
    # New sorts avoid that bug and return the right columns; plain sorts keep the unsorted SQL.
    second = first.select(
        F.col("old").alias("id"), F.col("old").alias("value"), (F.col("id") * -1).alias("key")
    )
    expected_first = (
        quote_identifiers(
            sqlglot.parse_one(
                f"SELECT {table}.other AS value, {table}.value AS id, {table}.value AS old",
                read="spark",
            ),
            dialect=dialect,
        )
        .assert_is(exp.Select)
        .selects
    )
    expected_second = (
        quote_identifiers(
            sqlglot.parse_one(
                f"SELECT {table}.value AS id, {table}.value AS value, {table}.value * -1 AS key",
                read="spark",
            ),
            dialect=dialect,
        )
        .assert_is(exp.Select)
        .selects
    )

    for df, expected in (
        (first, expected_first),
        (first.where("old > 0"), expected_first),
        (second, expected_second),
        (second.where("key < 0"), expected_second),
    ):
        selects = sqlglot.parse_one(df.sql(), read=dialect).assert_is(exp.Select).selects
        for column in ("value", df.value, df.value + 1, F.abs("value"), F.abs("value").desc()):
            ordered = df.orderBy(column)
            query = sqlglot.parse_one(ordered.sql(), read=dialect).assert_is(exp.Select)

            assert query.args.get("order")
            if ordered.expression.args["order"].meta["is_changed"]:
                projection = query.ctes[-1].this if query.ctes else query
                assert projection.selects == expected
                assert query.named_selects == [select.alias for select in expected]
            else:
                assert query.selects == selects


def test_order_by_keeps_a_reference_to_an_earlier_output(standalone_session: StandaloneSession):
    source = _id_value_dataframe(standalone_session)
    # The source has no `next`
    df = source.select((F.col("id") + 1).alias("next"), (F.col("next") * 2).alias("ID"))

    ordered = df.orderBy(F.abs("ID"))

    assert "(next * 2) AS id FROM" in _cte_texts(ordered)[-1]


def test_order_by_keeps_the_inputs_of_an_unknown_source(standalone_session: StandaloneSession):
    source = standalone_session.sql("SELECT * FROM READ_FILES('x.csv')")
    df = source.select(F.col("value").alias("ID"), F.col("id").alias("key"))
    table = df.expression.args["from_"].this.name

    for column in ("ID", df.ID, F.col("ID") + 1, F.abs("ID")):
        ordered = df.orderBy(column)

        # Without an `id` in the source, this would be a reference to the new `ID`. The engine finds out.
        assert f"SELECT value AS id, id AS key FROM {table}" in _cte_texts(ordered)[-1]
        assert f"{ordered.expression.ctes[-1].alias}.id" in _order_text(ordered)


def test_order_by_keeps_the_inputs_of_an_unknown_source_in_optimized_sql(
    standalone_session: StandaloneSession,
):
    source = standalone_session.sql("SELECT * FROM READ_FILES('x.csv')")
    df = source.select(F.col("value").alias("ID"), F.col("id").alias("key"))
    try:
        df.sql()
    except OptimizeError:
        pytest.skip("This version of SQLGlot has to know the columns")

    for column in ("ID", df.ID, F.col("ID") + 1, F.abs("ID")):
        for ordered in (df.orderBy(column), df.orderBy(column).where("key > 0")):
            query = sqlglot.parse_one(ordered.sql(), read="spark").assert_is(exp.Select)

            assert [select.unalias().name for select in query.selects] == ["value", "id"]
            assert {select.unalias().assert_is(exp.Column).table for select in query.selects} == {
                query.args["from_"].alias_or_name
            }


@pytest.mark.parametrize(
    "dialect, finds_source_first",
    [
        ("bigquery", False),
        ("databricks", False),
        ("snowflake", False),
        ("spark", False),
        ("duckdb", True),
        ("postgres", True),
        ("redshift", True),
    ],
)
def test_order_by_keeps_sql_that_finds_a_replaced_column(dialect: str, finds_source_first: bool):
    session = StandaloneSession.builder.config("sqlframe.output.dialect", dialect).getOrCreate()
    df = _id_value_dataframe(session).select("id", F.length("value").alias("value"))

    ordered = df.orderBy(F.abs("value").desc())

    if finds_source_first:
        cte_name = ordered.expression.ctes[-1].alias
        assert len(ordered.expression.ctes) == len(df.expression.ctes) + 1
        assert _order_text(ordered) == f"ORDER BY ABS({cte_name}.value) DESC"
    else:
        assert _order_text(ordered) == "ORDER BY ABS(value) DESC"
        assert _cte_texts(ordered) == _cte_texts(df)


def test_order_by_keeps_sql_that_finds_an_original_column(standalone_session: StandaloneSession):
    source = _id_value_dataframe(standalone_session).alias("source")
    numbered = source.withColumn("n", F.lit(1))
    filtered = numbered.where("id > 0")
    projected = filtered.select("value", "id").where("id > 1")
    replaced = projected.withColumn("value", F.col("value") * 2).where("id > 2")
    renamed = replaced.withColumnRenamed("value", "other").where("id > 3")

    for df, column, name in (
        (numbered, source.value, "value"),
        (filtered, source.value, "value"),
        (projected, source.value, "value"),
        (projected, F.col("source.value"), "value"),
        (projected, filtered.id, "id"),
        (replaced, source.id, "id"),
        (replaced, replaced.value, "value"),
        (renamed, source.id, "id"),
    ):
        table = df.expression.args["from_"].this.name
        for key, expected in (
            (column, f"ORDER BY {table}.{name}"),
            (column + 1, f"ORDER BY ({table}.{name} + 1)"),
            (F.abs(column).desc(), f"ORDER BY ABS({table}.{name}) DESC"),
        ):
            ordered = df.orderBy(key)

            assert _order_text(ordered) == expected
            assert _cte_texts(ordered) == _cte_texts(df)


def test_order_by_adds_an_original_column_to_the_ctes(standalone_session: StandaloneSession):
    source = _id_value_dataframe(standalone_session).alias("source")
    replaced = source.select("id", F.col("id").alias("value"))
    filtered = replaced.where("id > 0").select("id", "value")
    ctes = _cte_texts(filtered)

    ordered = filtered.where("id > 1").orderBy(
        F.abs(source.value), source.value + 1, F.col("source.value").desc(), replaced.value
    )

    table, first, second = (cte.alias for cte in ordered.expression.ctes[-3:])
    assert _cte_texts(ordered)[-2:] == [
        f"{first} AS (SELECT id, id AS value, {table}.value AS __hidden__ FROM {table})",
        f"{second} AS (SELECT id, value, {first}.__hidden__ AS __hidden__ FROM {first} WHERE id > 0)",
    ]
    assert _order_text(ordered) == (
        f"ORDER BY ABS({second}.__hidden__) ASC, ({second}.__hidden__ + 1),"
        f" {second}.__hidden__ DESC, {second}.value"
    )
    assert ordered.columns == ["id", "value"]
    # Both DataFrames shared these CTEs
    assert _cte_texts(filtered) == ctes


def test_order_by_adds_an_original_column_to_distinct_rows(standalone_session: StandaloneSession):
    source = _id_value_dataframe(standalone_session)
    distinct = source.select("id", F.col("id").alias("value")).distinct()
    limited = distinct.orderBy(F.col("id").desc()).limit(5)

    for df, limit in (
        (distinct, ""),
        (distinct.where("id > 0"), ""),
        (limited, " ORDER BY id DESC LIMIT 5"),
    ):
        ordered = df.orderBy(source.value)

        # A limit is for the distinct rows, so it has to come after the filter
        source_name, rows, numbers, name = (cte.alias for cte in ordered.expression.ctes[-4:])
        assert _cte_texts(ordered)[-3:] == [
            f"{rows} AS (SELECT id, value, {source_name}.__hidden__ AS __hidden__ FROM {source_name})",
            f"{numbers} AS (SELECT {rows}.id, {rows}.value, {rows}.__hidden__, ROW_NUMBER() OVER"
            f" (PARTITION BY {rows}.id, {rows}.value ORDER BY {rows}.id, {rows}.value) AS __row_number__"
            f" FROM {rows})",
            f"{name} AS (SELECT {numbers}.id, {numbers}.value, {numbers}.__hidden__ FROM {numbers}"
            f" WHERE {numbers}.__row_number__ = 1{limit})",
        ]
        assert _order_text(ordered) == f"ORDER BY {name}.__hidden__"
        assert ordered.columns == ["id", "value"]
        # The optimized SQL shows the names of the CTEs, so they can't be random
        assert ordered.sql() == df.orderBy(source.value).sql()


@pytest.mark.parametrize(
    "function",
    [
        "OTHER(id)",
        "RAND()",
        "RANDN()",
        "RANDSTR(3)",
        "SHUFFLE(value)",
        "UNIFORM(0, 3)",
        "UPPER(value)",
        "UUID()",
    ],
)
def test_order_by_repeats_no_function(standalone_session: StandaloneSession, function: str):
    source = standalone_session.createDataFrame([(1, 2)], "id int, value int")
    computed = source.select("id", F.expr(function).alias("value"))
    replaced = computed.select("id", F.struct("value").alias("value"))
    renamed = computed.select("value", F.col("value").alias("other"))
    name = function.split("(")[0]
    cases = [
        (computed.distinct(), source.value),
        (computed.distinct().where("id > 0"), source.value),
        (computed.where("id > 0").distinct(), source.value),
        (computed.withColumnRenamed("value", "other").distinct(), source.value),
        (replaced.distinct(), computed.value),
        (replaced.where("id > 0"), computed.value),
        (replaced.where("id > 0").withColumn("id", F.lit(1)), computed.value),
        (renamed.distinct(), source.id),
        (renamed.distinct().where("other > 0").orderBy(source.id), computed.id),
        (computed, F.abs("value")),
        (computed, F.abs(computed.value)),
        (computed.where("id > 0"), F.abs("value")),
        (computed.where("id > 0").select("id", F.col("value").alias("z")), F.abs("z")),
    ]
    if name != "UPPER":
        cases.extend(
            [
                (computed.where("value > 0"), F.abs("id")),
                (computed.where("value > 0"), ["id"]),
                (computed.where("value > 0"), F.lit(1).alias("x")),
                (computed.where("value > 0"), [F.lit(1).alias("x")]),
            ]
        )

    for df, column in cases:
        ordered = df.orderBy(column)
        for sql in (ordered.sql().upper(), ordered.sql(optimize=False).upper()):
            # An engine can return another value for each time that the SQL calls the function
            assert sql.count(f"{name}(") == 1
            assert "DISTINCT" not in sql
    if name != "UPPER":
        filtered = computed.where("value > 0")
        empty_left = filtered.select("id", "value").where("id < 0")
        for key in (F.lit(1).alias("x"), [F.lit(1).alias("x")]):
            for unioned in (
                empty_left.union(filtered.orderBy(key)),
                filtered.orderBy(key).union(empty_left),
            ):
                for sql in (unioned.sql().upper(), unioned.sql(optimize=False).upper()):
                    assert sql.count(f"{name}(") == 1


def test_order_by_sorts_spark_unions_by_name(standalone_session: StandaloneSession):
    source = standalone_session.createDataFrame([(2, 5), (1, 6), (1, 6)], "id int, b int")
    distinct = source.distinct()
    unioned = distinct.union(distinct)

    # Spark 4.3 rejects `SELECT u.id AS id FROM u ORDER BY u.id` when both union branches read a CTE
    hidden = source.select("id").where("id > 0").orderBy(source.b)
    hidden_union = hidden.union(hidden)
    for ordered in (
        unioned.orderBy("id").orderBy("id"),
        unioned.orderBy("id").orderBy(F.col("id").desc()),
        unioned.orderBy(F.abs("id")),
        unioned.orderBy("id").orderBy(F.abs("id").desc()),
        unioned.orderBy("id").orderBy("id").limit(1),
        hidden_union.orderBy("id"),
        hidden_union.orderBy(F.abs("id")),
        hidden_union.orderBy(F.col("id").desc()),
    ):
        query = sqlglot.parse_one(ordered.sql(), read="spark").assert_is(exp.Select)
        order_columns = list(query.args["order"].find_all(exp.Column))
        assert order_columns and all(not col.table for col in order_columns)

    # Non-Spark explicit dialect preserves qualified references and is not mutated by Spark renders
    two_sorts = unioned.orderBy("id").orderBy("id")
    duck_first = two_sorts.sql(dialect="duckdb", optimize=True)
    pg_first = two_sorts.sql(dialect="postgres", optimize=True)
    spark_sql = two_sorts.sql(dialect="spark", optimize=True)
    assert all(
        not col.table
        for col in sqlglot.parse_one(spark_sql, read="spark")
        .assert_is(exp.Select)
        .args["order"]
        .find_all(exp.Column)
    )
    assert all(
        col.table
        for col in sqlglot.parse_one(duck_first, read="duckdb")
        .assert_is(exp.Select)
        .args["order"]
        .find_all(exp.Column)
    )
    assert all(
        col.table
        for col in sqlglot.parse_one(pg_first, read="postgres")
        .assert_is(exp.Select)
        .args["order"]
        .find_all(exp.Column)
    )
    assert two_sorts.sql(dialect="duckdb", optimize=True) == duck_first
    assert two_sorts.sql(dialect="postgres", optimize=True) == pg_first

    # Preserve qualified references when outputs are renamed, joined, case-colliding, or correlated
    renamed = unioned.select(F.col("id").alias("k")).orderBy(F.abs("k"))
    renamed_query = sqlglot.parse_one(renamed.sql(), read="spark").assert_is(exp.Select)
    assert all(col.table for col in renamed_query.args["order"].find_all(exp.Column))

    joined = (
        unioned.alias("x")
        .join(distinct.select("id").alias("y"), F.col("x.id") == F.col("y.id"))
        .select(F.col("x.id"))
        .orderBy(F.abs("id"))
    )
    joined_query = sqlglot.parse_one(joined.sql(), read="spark").assert_is(exp.Select)
    assert all(col.table for col in joined_query.args["order"].find_all(exp.Column))

    colliding = (
        distinct.union(distinct).select(F.col("id"), F.col("b").alias("ID")).orderBy(F.abs("id"))
    )
    colliding_query = sqlglot.parse_one(colliding.sql(), read="spark").assert_is(exp.Select)
    assert all(col.table for col in colliding_query.args["order"].find_all(exp.Column))

    from sqlframe.base.optimizer import _sort_unions_by_name

    correlated = sqlglot.parse_one(
        "WITH u AS (SELECT id FROM t UNION ALL SELECT id FROM t) "
        "SELECT o.id, (SELECT u.id AS id FROM u ORDER BY o.id LIMIT 1) AS x FROM outer_t AS o",
        read="spark",
    )
    _sort_unions_by_name(correlated)
    inner_order = list(correlated.find_all(exp.Order))[0]
    assert [col.table for col in inner_order.find_all(exp.Column)] == ["o"]


def test_order_by_keeps_the_optimized_sql_of_other_steps(standalone_session: StandaloneSession):
    source = _id_value_dataframe(standalone_session)

    computed = source.withColumn("other", F.upper("id")).where("value > 0")
    filtered_ctes = 2 if _sqlglot_version() < (30, 36) else 1

    for df, column, cte_count in (
        # The numbers of the rows need a query, and the function another one if they read its result
        (source.select("id").distinct(), source.value, 1),
        (source.select(F.upper("id").alias("id")).distinct(), source.value, 2),
        (computed.select("id").distinct(), source.value, 1),
        # The sort reads the result again
        (computed, F.abs("other"), 1),
        (
            computed.select(F.abs("other").alias("id")).where("id > 0"),
            computed.other,
            filtered_ctes,
        ),
        # Only one of the columns reads it
        (computed, F.abs("value"), 0),
        (computed.withColumn("value", F.lit(1)).where("id > 0"), source.value, 0),
        (computed.withColumn("other", F.lit(1)).where("id > 0"), computed.other, 0),
    ):
        ordered = df.orderBy(column).withColumn("one", F.lit(1))
        expression = sqlglot.parse_one(ordered.sql(), dialect="spark", into=exp.Select)

        assert len(expression.ctes) == cte_count
        # An engine doesn't have to keep the order of a CTE
        assert expression.args.get("order")


@pytest.mark.parametrize(
    "dialect, finds_table, finds_expression",
    [
        ("bigquery", True, True),
        ("databricks", False, True),
        ("duckdb", True, True),
        ("postgres", True, False),
        ("redshift", True, False),
        ("snowflake", True, True),
        ("spark", False, True),
    ],
)
def test_order_by_keeps_sql_that_sorts_distinct_rows(
    dialect: str, finds_table: bool, finds_expression: bool
):
    session = StandaloneSession.builder.config("sqlframe.output.dialect", dialect).getOrCreate()
    source = _id_value_dataframe(session)
    df = source.distinct()

    for column, is_kept in (
        ("value", True),
        (F.col("value").desc(), True),
        (df.value, finds_table),
        (source.value, finds_table),
        (F.col("value") + 1, finds_expression),
        (source.value + 1, finds_table and finds_expression),
    ):
        ordered = df.orderBy(column)

        assert bool(ordered.expression.args.get("distinct")) == is_kept
        assert (_cte_texts(ordered) == _cte_texts(df)) == is_kept


def test_order_by_keeps_the_name_of_a_column_that_distinct_rows_have_twice():
    session = StandaloneSession.builder.config("sqlframe.output.dialect", "duckdb").getOrCreate()
    source = _id_value_dataframe(session).select("id", F.col("id").alias("value"))
    df = source.distinct()

    ordered = df.orderBy(source.value)

    assert _order_text(ordered) == f"ORDER BY {df.expression.args['from_'].this.name}.value"
    assert _cte_texts(ordered) == _cte_texts(df)


def test_order_by_finds_an_original_column_of_an_unknown_source(
    standalone_session: StandaloneSession,
):
    source = standalone_session.sql("SELECT * FROM READ_FILES('x.csv')")
    df = source.select("id", F.col("other").alias("value")).where("id > 0")

    ordered = df.orderBy(source.value, source.other, df.value)

    table, name = (cte.alias for cte in ordered.expression.ctes[-2:])
    assert _cte_texts(ordered)[-1] == (
        f"{name} AS (SELECT id, other AS value, {table}.value AS __hidden__ FROM {table})"
    )
    assert _order_text(ordered) == f"ORDER BY {name}.__hidden__, {name}.value, {name}.value"


def test_order_by_finds_a_column_of_the_same_code(standalone_session: StandaloneSession):
    source = _id_value_dataframe(standalone_session)
    first, second = (source.select("id", (source.value * 2).alias("value")) for _ in range(2))
    df = first.where("id > 0")

    # Spark doesn't accept this, but the column has the same values
    ordered = df.orderBy(second.value)

    assert _order_text(ordered) == f"ORDER BY {df.expression.args['from_'].this.name}.value"
    assert _cte_texts(ordered) == _cte_texts(df)


def test_order_by_rejects_an_original_column_that_is_gone(standalone_session: StandaloneSession):
    source = _id_value_dataframe(standalone_session)
    source.createOrReplaceTempView("rejects_a_column")
    replaced = source.select("id", (source.value * 2).alias("value"))
    other = source.select("id", (source.value * 3).alias("value"))
    twice = source.join(other, source.id == other.id).select(source.id, other.id)
    queries = (
        "SELECT id, COUNT(value) AS value FROM rejects_a_column GROUP BY id",
        "SELECT COUNT(id) AS id, MAX(value) AS value FROM rejects_a_column",
        # Engines disagree about which `value` this sorts by, so another query can't do the same
        "SELECT DISTINCT id, -value AS value FROM rejects_a_column ORDER BY -value LIMIT 5",
    )

    for df, column in (
        (replaced.groupBy("id").agg(F.max("value").alias("value")), source.value),
        (replaced.groupBy("id").agg(F.max("value").alias("value")).where("id > 0"), source.value),
        (replaced.agg(F.max("value").alias("value")), source.value),
        (replaced.union(replaced), source.value),
        (replaced.intersect(replaced).where("id > 0"), source.value),
        (source.join(replaced, "id", "left_semi"), replaced.value),
        (replaced, other.value),
        (replaced.where("id > 0"), other.value),
        # Another query can't read a column if a second one has its name
        (twice.distinct().limit(5), source.value),
        *((standalone_session.sql(query).where("id > 0"), source.value) for query in queries),
    ):
        for key in (column, column.desc(), F.abs(column), [column]):
            with pytest.raises(
                UnsupportedOperationError, match="Cannot sort by `value` of another"
            ):
                df.orderBy(key)


def test_order_by_keeps_sql_if_only_the_case_of_a_name_changed():
    session = StandaloneSession.builder.config("sqlframe.output.dialect", "duckdb").getOrCreate()
    df = _id_value_dataframe(session).withColumnRenamed("value", "VALUE")

    ordered = df.orderBy(F.length("VALUE").desc())

    assert _order_text(ordered) == "ORDER BY LENGTH(value) DESC"
    assert _cte_texts(ordered) == _cte_texts(df)


def test_order_by_keeps_the_variables_of_a_lambda(standalone_session: StandaloneSession):
    df = _id_value_dataframe(standalone_session).select(
        (F.col("id") * 2).alias("id"), F.split("value", ",").alias("value")
    )

    ordered = df.orderBy(F.size(F.filter("value", lambda value: value > F.col("id"))))

    cte_name = ordered.expression.ctes[-1].alias
    assert _order_text(ordered) == (
        f"ORDER BY SIZE(FILTER({cte_name}.value, value -> value > {cte_name}.id)) ASC"
    )


@pytest.mark.parametrize(
    "dialect, get_column, expected",
    [
        (
            "postgres",
            lambda: array_max_from_subquery("a"),
            "(SELECT MAX(x) FROM UNNEST({cte}.a) AS x)",
        ),
        (
            "postgres",
            lambda: array_min_from_subquery("x"),
            "(SELECT MIN(x) FROM UNNEST({cte}.x) AS x)",
        ),
        (
            "bigquery",
            lambda: F.size(sort_array_bgutil("x")),
            "ARRAY_LENGTH(ARRAY(SELECT x FROM UNNEST({cte}.x) AS x ORDER BY x ASC))",
        ),
        (
            "bigquery",
            lambda: F.size(slice_bgutil("a", F.col("id"), 2)),
            "ARRAY_LENGTH(ARRAY(SELECT x FROM UNNEST({cte}.a) AS x WITH OFFSET AS offset"
            " WHERE offset BETWEEN ({cte}.id - 1) AND ({cte}.id + 2)))",
        ),
        # These are columns of the table
        ("spark", lambda: F.abs(F.expr("(SELECT MAX(a) FROM t)")), "ABS((SELECT MAX(a) FROM t))"),
    ],
)
def test_order_by_keeps_the_names_in_a_query(
    standalone_session: StandaloneSession, dialect: str, get_column: t.Callable, expected: str
):
    source = _id_value_dataframe(standalone_session)
    arrays = source.select("id", F.array("id").alias("a"), F.array("value").alias("x"))
    df = arrays.select((F.col("id") * 2).alias("id"), F.col("x").alias("a"), F.col("a").alias("x"))

    ordered = df.orderBy(get_column())

    key = ordered.expression.args["order"].expressions[0].this
    assert key.sql(dialect=dialect) == expected.format(cte=ordered.expression.ctes[-1].alias)


@pytest.mark.parametrize("dialect", ["spark", "snowflake"])
def test_unpivot_leaves_out_a_column_with_the_name_of_an_id(dialect: str):
    # Snowflake turns names into upper case
    session = StandaloneSession.builder.config("sqlframe.input.dialect", dialect).getOrCreate()
    df = session.createDataFrame([(1, 2, 3)], ["id", "n", "v"])

    for column in (F.col("v").alias("n"), F.abs("v").alias("n")):
        unpivoted = df.unpivot(column, None, "var", "value")

        literals = unpivoted.expression.find_all(exp.Literal)
        assert {x.name.lower() for x in literals if x.is_string} == {"id", "v"}


def test_dropna_sql_avoids_num_nulls_helper_and_preserves_user_column(
    standalone_session: StandaloneSession,
):
    standalone_session.catalog.add_table("events", {"id": "int", "payload": "int"})
    standalone_session.catalog.add_table("metrics", {"id": "int", "num_nulls": "int"})

    dropped_events = standalone_session.table("events").dropna()
    for optimize in (False, True):
        sql = dropped_events.sql(pretty=False, optimize=optimize)
        assert "num_nulls" not in sql.lower()
        parsed = sqlglot.parse_one(sql, read="spark").assert_is(exp.Select)
        assert [expr.alias_or_name for expr in parsed.expressions] == ["id", "payload"]

    metrics = standalone_session.table("metrics")
    dropped_subset = metrics.dropna(subset=["id"])
    for optimize in (False, True):
        sql = dropped_subset.sql(pretty=False, optimize=optimize)
        parsed = sqlglot.parse_one(sql, read="spark").assert_is(exp.Select)
        assert [expr.alias_or_name for expr in parsed.expressions] == ["id", "num_nulls"]
        assert parsed.args.get("where") is not None
        where_cols = {col.name for col in parsed.args["where"].find_all(exp.Column)}
        assert where_cols == {"id"}
        assert not any(
            isinstance(alias.this, exp.Case) and alias.alias.lower() == "num_nulls"
            for alias in parsed.find_all(exp.Alias)
        )

    dropped_all = metrics.dropna()
    parsed_all = sqlglot.parse_one(
        dropped_all.sql(pretty=False, optimize=False), read="spark"
    ).assert_is(exp.Select)
    assert [expr.alias_or_name for expr in parsed_all.expressions] == ["id", "num_nulls"]
    where_cols_all = {col.name for col in parsed_all.args["where"].find_all(exp.Column)}
    assert where_cols_all == {"id", "num_nulls"}


def test_dropna_after_select_or_limit_has_no_passthrough_cte(
    standalone_session: StandaloneSession,
):
    standalone_session.catalog.add_table("items", {"id": "int", "num_nulls": "int"})
    df = standalone_session.table("items")

    after_select = df.select((F.col("id") + F.lit(1)).alias("value"), "num_nulls").dropna(
        subset=["value"]
    )
    parsed_select = sqlglot.parse_one(
        after_select.sql(pretty=False, optimize=False), read="spark"
    ).assert_is(exp.Select)
    assert len(parsed_select.ctes) == 2
    source_cte, select_cte = parsed_select.ctes
    assert source_cte.this.args["from_"].this.name == "items"
    assert select_cte.this.args["from_"].this.name == source_cte.alias_or_name
    assert [expr.alias_or_name for expr in select_cte.this.expressions] == ["value", "num_nulls"]
    assert parsed_select.args["from_"].this.name == select_cte.alias_or_name
    assert parsed_select.args.get("where") is not None

    after_limit = df.orderBy("num_nulls").limit(1).dropna(subset=["id"])
    parsed_limit = sqlglot.parse_one(
        after_limit.sql(pretty=False, optimize=False), read="spark"
    ).assert_is(exp.Select)
    assert len(parsed_limit.ctes) == 2
    limit_source_cte, limit_cte = parsed_limit.ctes
    assert limit_source_cte.this.args["from_"].this.name == "items"
    assert limit_cte.this.args["from_"].this.name == limit_source_cte.alias_or_name
    assert limit_cte.this.args.get("order") is not None
    assert limit_cte.this.args.get("limit") is not None
    assert parsed_limit.args["from_"].this.name == limit_cte.alias_or_name
    assert parsed_limit.args.get("where") is not None


def test_dropna_before_join_creates_cte_boundary(standalone_session: StandaloneSession):
    standalone_session.catalog.add_table("left_tbl", {"id": "int", "payload": "int"})
    standalone_session.catalog.add_table("right_tbl", {"id": "int", "right_payload": "int"})

    left = standalone_session.table("left_tbl")
    right = standalone_session.table("right_tbl")
    joined = left.dropna(subset=["payload"]).join(right, on="id", how="right")

    parsed = sqlglot.parse_one(joined.sql(pretty=False, optimize=False), read="spark").assert_is(
        exp.Select
    )
    assert parsed.args.get("where") is None
    assert len(parsed.args.get("joins") or []) == 1
    assert parsed.args["joins"][0].args.get("side") == "RIGHT"

    from_cte_name = parsed.args["from_"].this.name
    ctes_by_name = {cte.alias_or_name: cte for cte in parsed.ctes}
    assert from_cte_name in ctes_by_name
    left_filtered_cte = ctes_by_name[from_cte_name].this
    assert left_filtered_cte.args.get("where") is not None
    assert {col.name for col in left_filtered_cte.args["where"].find_all(exp.Column)} == {"payload"}


def test_dropna_does_not_mutate_input_dataframe(standalone_session: StandaloneSession):
    standalone_session.catalog.add_table("items", {"id": "int", "num_nulls": "int"})
    base = standalone_session.table("items")

    # Both WHERE (same op, no pre-CTE wrap) and SELECT (higher op) inputs must remain untouched.
    for source in (
        base.where(F.col("num_nulls") > 0),
        base.select("id", "num_nulls"),
    ):
        sql_before = source.sql(pretty=False, optimize=False)
        ctes_before = _cte_texts(source)
        last_op_before = source.last_op

        dropped_subset = source.dropna(subset=["id"])
        dropped_all = source.dropna()

        assert dropped_subset is not source
        assert dropped_all is not source
        assert source.sql(pretty=False, optimize=False) == sql_before
        assert _cte_texts(source) == ctes_before
        assert source.last_op == last_op_before
        assert dropped_subset.sql(pretty=False, optimize=False) != sql_before
        assert dropped_all.sql(pretty=False, optimize=False) != dropped_subset.sql(
            pretty=False, optimize=False
        )


def test_dropna_with_subset_skips_outer_select_column_walk(
    standalone_session: StandaloneSession,
    monkeypatch: pytest.MonkeyPatch,
):
    from sqlframe.base.dataframe import BaseDataFrame

    standalone_session.catalog.add_table("items", {"id": "int", "payload": "int"})
    # Start in WHERE state so @operation(Operation.WHERE) does not call _convert_leaf_to_cte().
    df = standalone_session.table("items").where(F.col("id") > 0)

    calls = 0
    original = BaseDataFrame._get_outer_select_columns.__func__

    def spy(cls, item):
        nonlocal calls
        calls += 1
        return original(cls, item)

    monkeypatch.setattr(BaseDataFrame, "_get_outer_select_columns", classmethod(spy))

    dropped = df.dropna(subset=["payload"])
    assert calls == 0
    parsed = sqlglot.parse_one(dropped.sql(pretty=False, optimize=False), read="spark").assert_is(
        exp.Select
    )
    null_checks = list(parsed.args["where"].find_all(exp.Is))
    assert len(null_checks) == 1
    assert {col.name for col in null_checks[0].find_all(exp.Column)} == {"payload"}


def test_dropna_without_subset_preserves_snowflake_quoted_identifier_after_session_switch():
    from sqlframe.base.session import _BaseSession

    snowflake_session = (
        StandaloneSession.builder.config("sqlframe.input.dialect", "snowflake")
        .config("sqlframe.output.dialect", "snowflake")
        .getOrCreate()
    )
    snowflake_session.catalog.add_table("items", {"id": "int", '"MixedCol"': "int"})
    df = snowflake_session.table("items").where(F.col("id") > 0)

    _BaseSession._instance = None
    spark_session = StandaloneSession()
    assert spark_session is not snowflake_session

    dropped = df.dropna()
    parsed = sqlglot.parse_one(
        dropped.sql(pretty=False, optimize=False), read="snowflake"
    ).assert_is(exp.Select)
    null_checks = list(parsed.args["where"].find_all(exp.Is))
    checked_columns = [
        col.sql(dialect="snowflake") for check in null_checks for col in check.find_all(exp.Column)
    ]
    assert checked_columns == ['"ID"', '"MixedCol"']
