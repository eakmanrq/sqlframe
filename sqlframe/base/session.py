# This code is based on code from Apache Spark under the license found in the LICENSE file located in the 'sqlframe' folder.

from __future__ import annotations

import contextlib
import datetime
import itertools
import logging
import sys
import typing as t
import uuid
from collections import defaultdict
from functools import cached_property

import sqlglot
from sqlglot import Dialect, exp
from sqlglot.dialects.dialect import DialectType, NormalizationStrategy
from sqlglot.expressions import parse_identifier
from sqlglot.helper import ensure_list, seq_get
from sqlglot.optimizer import RULES as OPTIMIZER_RULES
from sqlglot.optimizer import optimize
from sqlglot.optimizer.eliminate_subqueries import eliminate_subqueries
from sqlglot.optimizer.merge_subqueries import merge_subqueries
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers
from sqlglot.optimizer.pushdown_predicates import pushdown_predicates
from sqlglot.optimizer.qualify import qualify as qualify_func
from sqlglot.optimizer.qualify_columns import (
    quote_identifiers as quote_identifiers_func,
)
from sqlglot.optimizer.unnest_subqueries import unnest_subqueries
from sqlglot.schema import MappingSchema

from sqlframe.base.catalog import _BaseCatalog
from sqlframe.base.dataframe import BaseDataFrame
from sqlframe.base.normalize import normalize_dict
from sqlframe.base.readerwriter import _BaseDataFrameReader, _BaseDataFrameWriter
from sqlframe.base.sql_formatter import SQLArgs, SQLStringFormatter, bind_parameters
from sqlframe.base.table import _BaseTable
from sqlframe.base.transforms import (
    alias_pivoted_ctes,
    find_shadowed_outer_columns,
    has_outer_cte_shadowing,
    has_unclear_names,
    has_unknown_columns,
    has_volatile_calls,
    hide_columns_of_outer_tables,
    mark_spark_pivots,
    mark_stars_next_to_pivots,
    name_pivots,
    parse_preserving_bracket_offsets,
    preserve_positional_outputs,
    pushdown_unambiguous_predicates,
    remove_temporary_limits,
    rename_lambda_parameters,
    show_columns_of_outer_tables,
    sqlglot_version,
    truncates_casts,
    unnest_subqueries_without_pivots,
    use_spark_nulls_in_pivots,
    wrap_table_aliases,
)
from sqlframe.base.udf import _BaseUDFRegistration
from sqlframe.base.util import (
    get_column_mapping_from_schema_input,
    is_relativedelta_like,
    normalize_string,
    safe_parse_identifier,
    verify_pandas_installed,
)

if sys.version_info >= (3, 11):
    from typing import Self
else:
    from typing_extensions import Self

if t.TYPE_CHECKING:
    import pandas as pd
    from _typeshed.dbapi import DBAPIConnection, DBAPICursor

    from sqlframe.base._typing import ColumnLiterals, SchemaInput
    from sqlframe.base.column import Column
    from sqlframe.base.types import Row, StructType

    class DBAPIConnectionWithPandas(DBAPIConnection):
        def cursor(self) -> DBAPICursorWithPandas: ...

    class DBAPICursorWithPandas(DBAPICursor):
        def fetchdf(self) -> pd.DataFrame: ...

    CONN = t.TypeVar("CONN", bound=DBAPIConnectionWithPandas)
else:
    CONN = t.TypeVar("CONN")


logger = logging.getLogger(__name__)


CATALOG = t.TypeVar("CATALOG", bound=_BaseCatalog)
READER = t.TypeVar("READER", bound=_BaseDataFrameReader)
WRITER = t.TypeVar("WRITER", bound=_BaseDataFrameWriter)
DF = t.TypeVar("DF", bound=BaseDataFrame)
TABLE = t.TypeVar("TABLE", bound=_BaseTable)
UDF_REGISTRATION = t.TypeVar("UDF_REGISTRATION", bound=_BaseUDFRegistration)

_MISSING = "MISSING"


class _BaseSession(t.Generic[CATALOG, READER, WRITER, DF, TABLE, CONN, UDF_REGISTRATION]):
    _instance = None
    _reader: t.Type[READER]
    _writer: t.Type[WRITER]
    _catalog: t.Type[CATALOG]
    _df: t.Type[DF]
    _table: t.Type[TABLE]
    _udf_registration: t.Type[UDF_REGISTRATION]

    SANITIZE_COLUMN_NAMES = False
    DICT_AS_MAP = True

    def __init__(
        self,
        conn: t.Optional[CONN] = None,
        schema: t.Optional[MappingSchema] = None,
        *args,
        **kwargs,
    ):
        if not hasattr(self, "input_dialect"):
            self.input_dialect: Dialect = Dialect.get_or_raise(self.builder.DEFAULT_INPUT_DIALECT)
            self.output_dialect: Dialect = Dialect.get_or_raise(self.builder.DEFAULT_OUTPUT_DIALECT)
            self.execution_dialect: Dialect = Dialect.get_or_raise(
                self.builder.DEFAULT_EXECUTION_DIALECT
            )
            self.known_ids: t.Set[str] = set()
            self.known_branch_ids: t.Set[str] = set()
            self.known_sequence_ids: t.Set[str] = set()
            self.name_to_sequence_id_mapping: t.Dict[str, t.List[str]] = defaultdict(list)
            self.incrementing_id: int = 1
            self._last_loaded_file: t.Optional[str] = None
            self.temp_views: t.Dict[str, DF] = {}
        if not self._has_connection or conn:
            self._connection = conn
        if not hasattr(self, "_schema") or schema is not None:
            self._schema = schema

    # https://github.com/eakmanrq/sqlframe/issues/262
    @property
    def execution_dialect_name(self) -> str:
        return self.execution_dialect.__class__.__name__.lower()

    @property
    def read(self) -> READER:
        return self._reader(self)

    @cached_property
    def catalog(self) -> CATALOG:
        return self._catalog(self, self._schema)

    @property
    def _conn(self) -> CONN:
        if self._connection is None:
            raise ValueError("Connection not set")
        return self._connection

    @cached_property
    def _cur(self) -> DBAPICursorWithPandas:
        return self._conn.cursor()

    @property
    def default_time_format(self) -> str:
        return self.input_dialect.TIME_FORMAT.strip("'")

    def format_time(self, value: t.Optional[t.Union[Column, str]] = None) -> exp.Expression:
        from sqlframe.base.column import Column

        value = value or self.default_time_format
        if isinstance(value, Column):
            value = value.expression.this
        return self.input_dialect.format_time(f"'{value}'")  # type: ignore

    def format_strftime(self, value: t.Optional[t.Union[Column, str]] = None) -> exp.Expression:
        """Like `format_time`, but always a plain strftime string for engine functions that take one.

        SQLGlot 30.13+ maps zero-padded Spark tokens (e.g. MM) to internal markers like `%mstrict`,
        which only its generators know how to render.
        """
        time_format = self.format_time(value)
        strict_formats = getattr(sqlglot.dialects.dialect, "STRICT_TIME_FORMATS", {})
        if strict_formats and isinstance(time_format, exp.Literal) and time_format.is_string:
            format_str = time_format.this
            for strict_format, lax_format in strict_formats.items():
                format_str = format_str.replace(strict_format, lax_format)
            return exp.Literal.string(format_str)
        return time_format

    def format_execution_time(
        self, value: t.Optional[t.Union[Column, str]] = None
    ) -> exp.Expression:
        from sqlframe.base.column import Column

        if value is None:
            return exp.Literal.string(self.execution_dialect.TIME_FORMAT.strip("'"))

        if isinstance(value, Column):
            value = value.expression.this
        return exp.Literal.string(
            self.execution_dialect.generator()
            .format_time(
                exp.StrToTime(this=exp.Null(), format=self.input_dialect.format_time(f"'{value}'"))
            )
            .strip("'")  # type: ignore
        )

    def _sanitize_column_name(self, name: str) -> str:
        if self.SANITIZE_COLUMN_NAMES:
            return name.replace("(", "_").replace(")", "_")
        return name

    def table(self, tableName: str) -> TABLE:
        return self.read.table(tableName)

    def _create_df(self, *args, **kwargs) -> DF:
        return self._df(self, *args, **kwargs)

    def _create_table(self, *args, **kwargs) -> TABLE:
        return self._table(self, *args, **kwargs)

    def __new__(cls, *args, **kwargs):
        if _BaseSession._instance is None or (
            cls is not _BaseSession and type(_BaseSession._instance) is not cls
        ):
            _BaseSession._instance = super().__new__(cls)
        return _BaseSession._instance

    def __copy__(self) -> Self:
        # DataFrame.copy() copies its session. Going through __new__ would paste this session's state
        # onto whichever session is the singleton, so keep the same session and make it the active one.
        _BaseSession._instance = self
        return self

    @property
    def _has_connection(self) -> bool:
        return hasattr(self, "_connection") and bool(self._connection)

    @property
    def udf(self) -> UDF_REGISTRATION:
        return self._udf_registration(self)

    def getActiveSession(self) -> Self:
        return self

    def stop(self) -> None:
        if connection := getattr(self, "_connection", None):
            connection.close()
        _BaseSession._instance = None

    def range(
        self,
        start: int,
        end: t.Optional[int] = None,
        step: int = 1,
        numPartitions: t.Optional[int] = None,
    ):
        # Ensure end is provided by either args or kwargs
        if end is None:
            if start:
                end = start
                start = 0
            else:
                raise ValueError("range() requires an 'end' value")

        if numPartitions is not None:
            logger.warning("numPartitions is not supported")
        return self.createDataFrame([[x] for x in range(start, end, step)], schema={"id": "long"})

    def createDataFrame(
        self,
        data: t.Union[
            t.Sequence[
                t.Union[
                    t.Dict[str, ColumnLiterals],
                    t.List[ColumnLiterals],
                    t.Tuple[ColumnLiterals, ...],
                    ColumnLiterals,
                ],
            ],
            pd.DataFrame,
        ],
        schema: t.Optional[SchemaInput] = None,
        samplingRatio: t.Optional[float] = None,
        verifySchema: bool = False,
    ) -> DF:
        from sqlframe.base import functions as F
        from sqlframe.base.types import Row, StructType

        if samplingRatio is not None or verifySchema:
            raise NotImplementedError("Sampling Ratio and Verify Schema are not supported")
        if (
            schema is not None
            and not isinstance(schema, dict)
            and (
                not isinstance(schema, (StructType, str, list, tuple))
                or (isinstance(schema, (list, tuple)) and not isinstance(schema[0], str))
            )
        ):
            raise NotImplementedError("Only schema of either list or string of list supported")

        with contextlib.suppress(ImportError):
            from pandas import DataFrame as pd_DataFrame

            if isinstance(data, pd_DataFrame):
                data = data.to_dict("records")  # type: ignore

        column_mapping: t.Mapping[str, t.Optional[exp.DataType]]
        if schema is not None:
            column_mapping = get_column_mapping_from_schema_input(
                schema, dialect=self.input_dialect
            )

        elif data:
            if isinstance(data[0], Row):
                column_mapping = {col_name.strip(): None for col_name in data[0].__fields__}
            elif isinstance(data[0], dict):
                column_mapping = {col_name.strip(): None for col_name in data[0]}
            else:
                column_mapping = {f"_{i}": None for i in range(1, len(data[0]) + 1)}  # type: ignore[arg-type]
        else:
            column_mapping = {}

        empty_df = not data
        rows = [[None] * len(column_mapping)] if empty_df else list(data)

        def get_default_data_type(value: t.Any) -> t.Optional[str]:
            if isinstance(value, Row):
                row_types = []
                for row_name, row_dtype in zip(value.__fields__, value):
                    default_type = get_default_data_type(row_dtype)
                    if not default_type:
                        continue
                    row_types.append((row_name, default_type))
                return "struct<" + ", ".join(f"{k}: {v}" for (k, v) in row_types) + ">"
            elif isinstance(value, dict):
                if not self.DICT_AS_MAP:
                    struct_types = []
                    for k, v in value.items():
                        default_type = get_default_data_type(v)
                        if not default_type:
                            continue
                        struct_types.append((str(k), default_type))
                    if not struct_types:
                        return None
                    return "struct<" + ", ".join(f"{k}: {v}" for (k, v) in struct_types) + ">"
                sample_row = seq_get(list(value.items()), 0)
                if not sample_row:
                    return None
                key, value = sample_row
                default_key = get_default_data_type(key)
                default_value = get_default_data_type(value)
                if not default_key or not default_value:
                    return None
                return f"map<{default_key}, {default_value}>"
            elif isinstance(value, (list, set, tuple)):
                if not value:
                    return None
                default_type = get_default_data_type(next(iter(value)))
                if not default_type:
                    return None
                return f"array<{default_type}>"
            elif isinstance(value, bool):
                return "boolean"
            elif isinstance(value, bytes):
                return "binary"
            elif isinstance(value, int):
                return "bigint"
            elif isinstance(value, float):
                return "double"
            elif isinstance(value, datetime.datetime):
                if value.tzinfo:
                    # Spark defaults `timestamp` to be a timestamp with timezone
                    return "timestamp"
                return "timestampntz"
            elif isinstance(value, datetime.date):
                return "date"
            elif isinstance(value, str):
                return "string"
            return None

        updated_mapping: t.Dict[str, t.Optional[exp.DataType]] = {}
        sample_row = rows[0]
        for i, (name, dtype) in enumerate(column_mapping.items()):
            if dtype is not None:
                updated_mapping[name] = dtype
                continue
            if isinstance(sample_row, Row):
                sample_row = sample_row.asDict()
            if isinstance(sample_row, dict):
                default_data_type = get_default_data_type(sample_row[name])
                updated_mapping[name] = (
                    exp.DataType.build(default_data_type, dialect="spark")
                    if default_data_type
                    else None
                )
            else:
                default_data_type = get_default_data_type(sample_row[i])
                updated_mapping[name] = (
                    exp.DataType.build(default_data_type, dialect="spark")
                    if default_data_type
                    else None
                )
        column_mapping = updated_mapping

        def _dict_to_row(value: t.Any) -> t.Any:
            if isinstance(value, dict):
                return Row(**{k: _dict_to_row(v) for k, v in value.items()})
            if isinstance(value, (list, set)):
                return type(value)(_dict_to_row(v) for v in value)
            return value

        def _maybe_convert(value: t.Any) -> t.Any:
            return _dict_to_row(value) if not self.DICT_AS_MAP else value

        data_expressions = []
        for row in rows:
            if isinstance(row, (list, tuple, dict)):
                if not row:
                    data_expressions.append(exp.tuple_(exp.Null()))
                    continue
                if isinstance(row, Row):
                    row = row.asDict()
                if isinstance(row, dict):
                    row = [row.get(col_name) for col_name in column_mapping]
                data_expressions.append(
                    exp.tuple_(*[F.lit(_maybe_convert(x)).column_expression for x in row])
                )
            else:
                data_expressions.append(exp.tuple_(*[F.lit(_maybe_convert(row)).column_expression]))

        if column_mapping:
            sel_columns = [
                (
                    F.col(name).cast(data_type).alias(name).expression
                    if data_type is not None
                    else F.col(name).expression
                )
                for name, data_type in column_mapping.items()
            ]
        else:
            sel_columns = [F.lit(None).expression]

        select_kwargs = {
            "expressions": sel_columns,
            "from_": exp.From(
                this=exp.Values(
                    expressions=data_expressions,
                    alias=exp.TableAlias(
                        this=exp.to_identifier(self._auto_incrementing_name),
                        columns=[
                            parsed
                            if isinstance(
                                parsed := exp.parse_identifier(
                                    col_name, dialect=self.input_dialect
                                ),
                                exp.Identifier,
                            )
                            else exp.to_identifier(col_name, quoted=True)
                            for col_name in column_mapping
                        ],
                    ),
                ),
            ),
        }

        sel_expression = exp.Select(**select_kwargs)
        if empty_df:
            sel_expression = sel_expression.where(exp.false())
        df = self._create_df(sel_expression)
        df._update_display_name_mapping(
            df._ensure_and_normalize_cols(list(column_mapping.keys())), list(column_mapping.keys())
        )
        return df

    def sql(
        self,
        sqlQuery: t.Union[str, exp.Expr],
        dialect: t.Union[DialectType, SQLArgs] = None,
        qualify: bool = True,
        args: t.Optional[SQLArgs] = None,
        **kwargs: t.Any,
    ) -> DF:
        """Build a DataFrame from SQL with literal parameters and Python format fields.

        ``args`` binds named ``:name`` parameters from a dict or positional ``?``
        parameters from a list. It can also be passed as the second argument.
        Keyword format fields support DataFrames, Columns, and Python literals.
        Existing positional ``dialect`` and ``qualify`` arguments remain supported.
        """
        if isinstance(dialect, (dict, list)):
            if args is not None:
                raise TypeError("SQL args were provided twice")
            args = dict(dialect) if isinstance(dialect, dict) else list(dialect)
            dialect = None
        dialect = Dialect.get_or_raise(dialect or self.input_dialect)
        if kwargs:
            if not isinstance(sqlQuery, str):
                raise TypeError("SQL keyword formatting requires a string query")
            with SQLStringFormatter(self, dialect) as formatter:
                sqlQuery = formatter.format(sqlQuery, **kwargs)
                if args is not None:
                    sqlQuery = bind_parameters(sqlQuery, args, dialect)
                return self._sql(sqlQuery, dialect=dialect, qualify=qualify)
        if args is not None:
            sqlQuery = bind_parameters(sqlQuery, args, dialect)
        return self._sql(sqlQuery, dialect=dialect, qualify=qualify)

    def _sql(
        self,
        sqlQuery: t.Union[str, exp.Expr],
        dialect: DialectType = None,
        qualify: bool = True,
        truncates: t.Optional[bool] = None,
    ) -> DF:
        dialect = Dialect.get_or_raise(dialect or self.input_dialect)
        expression = parse_preserving_bracket_offsets(sqlQuery, dialect)
        original = expression
        positional = False

        has_nested_ctes = any(
            with_expression.parent is not expression
            for with_expression in expression.find_all(exp.With)
        )
        preserve_nested_ctes = dialect == self.input_dialect and has_nested_ctes
        preserve_bracket_offsets = (
            dialect.INDEX_OFFSET != 0 and expression.find(exp.Bracket) is not None
        )
        preserve_duckdb_qualify = (
            self._is_duckdb
            and isinstance(dialect, sqlglot.dialects.DuckDB)
            and expression.find(exp.Qualify) is not None
        )
        own_names: t.Dict[str, str] = {}
        if not preserve_nested_ctes and not preserve_bracket_offsets:
            if has_nested_ctes and self._is_duckdb:
                # The SQLGlot generator hoists nested CTEs, so they can't share a name
                expression = normalize_identifiers(expression.copy(), dialect=dialect)
                expression = self._create_df(exp.Select())._replace_cte_names_with_hashes(
                    normalize_identifiers(expression, dialect=self.input_dialect), {}
                )
                own_names = {
                    cte.alias: cte.args["own_name"] for cte in expression.find_all(exp.CTE)
                }
            elif isinstance(sqlQuery, str) and not preserve_duckdb_qualify:
                expression = sqlglot.parse_one(
                    normalize_string(sqlQuery, from_dialect=dialect, is_query=True), read=dialect
                )
        if (
            isinstance(expression, exp.Create)
            and expression.args.get("kind") == "TABLE"
            and self.execution_dialect_name == "duckdb"
            and any(
                file_format.name.lower() == "delta"
                for file_format in expression.find_all(exp.FileFormatProperty)
            )
        ):
            raise NotImplementedError(
                "DuckDB cannot CREATE or REPLACE Delta tables with USING delta. "
                "Delta table writes and registration are unsupported; for reads use "
                "session.read.format('delta').load(path), or run the DDL in a Delta-capable engine."
            )
        if isinstance(expression, exp.Create) and expression.expression is None:
            kind = expression.args.get("kind") or "object"
            raise NotImplementedError(
                f"CREATE {kind} without AS SELECT is not supported by Session.sql(); "
                "execute this DDL through the native engine connection."
            )
        if isinstance(expression, exp.Insert) and expression.expression is None:
            raise NotImplementedError(
                "INSERT without a query is not supported by Session.sql(); "
                "execute this DML through the native engine connection."
            )
        if preserve_nested_ctes:
            # The SQLGlot generator hoists nested CTEs, which changes their scope.
            expression = normalize_identifiers(expression.copy(), dialect=self.input_dialect)
        elif preserve_bracket_offsets or preserve_duckdb_qualify:
            # Retain bracket indices/source offsets and DuckDB QUALIFY clauses until DataFrame
            # SQL generation instead of round-tripping through Spark (which lowers QUALIFY to an
            # outer WHERE that reads SELECT aliases instead of input columns).
            if not own_names:
                expression = normalize_identifiers(expression.copy(), dialect=dialect)
                expression = normalize_identifiers(expression, dialect=self.input_dialect)
        else:
            expression = sqlglot.parse_one(
                normalize_string(
                    expression.sql(dialect=dialect),
                    from_dialect=dialect,
                    to_dialect=self.input_dialect,
                    is_query=True,
                ),
                dialect=self.input_dialect,
            )
            for cte in expression.find_all(exp.CTE):
                cte.set("own_name", own_names.get(cte.alias))
        if truncates is None:
            truncates = truncates_casts(dialect)
        if self._is_duckdb and truncates != truncates_casts(self.input_dialect):
            for cast in expression.find_all(exp.Cast):
                # SQLGlot ignores False when it compares expressions, but not 0
                cast.set("truncates", truncates or 0)
        if self._is_duckdb:
            views = {
                table.name: self.temp_views[table.name].expression.named_selects
                for table in expression.find_all(exp.Table)
                if table.name in self.temp_views
            }
            if isinstance(dialect, sqlglot.dialects.Hive):
                name_pivots(expression, views, self.catalog.get_columns, qualify)
                mark_spark_pivots(expression, truncate_int_casts=bool(truncates))
            if not isinstance(dialect, sqlglot.dialects.DuckDB):
                rename_lambda_parameters(expression, itertools.chain(*views.values()))
            if isinstance(dialect, sqlglot.dialects.Hive):
                if expression.find(exp.Pivot):
                    self._mark_pivot_lineage(expression)
                # Infer grouping casts from registered types only. Never
                # bind or execute a late source to discover its schema.
                for pivot in expression.find_all(exp.Pivot):
                    source = pivot.parent
                    if (
                        isinstance(source, exp.Table)
                        and pivot.find(exp.Cast, exp.Sum)
                        and source.name not in views
                        and not any(
                            cte.alias == source.name for cte in expression.find_all(exp.CTE)
                        )
                    ):
                        schema = self.catalog._schema
                        pivot.meta["spark_group_types"] = {
                            name.lower(): schema.get_column_type(source, name).this
                            for name in schema.column_names(source)
                        }
                positional = preserve_positional_outputs(
                    expression,
                    original,
                    lambda table: views.get(table.name) or self.catalog._schema.column_names(table),
                )
                # Column lists rename the output after sorting. Qualifying
                # the inner ORDER BY with those names loses its input.
                for cte in expression.find_all(exp.CTE):
                    if (
                        cte.alias_column_names
                        and cte.this.args.get("order")
                        and any(
                            p.meta.get("spark_numeric_values") for p in cte.this.find_all(exp.Pivot)
                        )
                    ):
                        expression.meta["spark_positional_list"] = True
                # Keep ambiguous references and positional lists intact for the engine.
                if expression.meta.get("spark_ambiguous") or expression.meta.get(
                    "spark_positional_list"
                ):
                    qualify = False
            mark_stars_next_to_pivots(expression)
        if qualify:
            if own_names:
                alias_pivoted_ctes(expression)
            schema = self._get_schema(expression)
            if self._is_duckdb:
                hide_columns_of_outer_tables(expression, schema)
            expression = qualify_func(
                expression,
                dialect=dialect,
                expand_stars=not positional,
                validate_qualify_columns=not positional,
                quote_identifiers=False,
                identify=False,
                schema=schema,
            )
            if self._is_duckdb:
                show_columns_of_outer_tables(expression)
        if self._is_duckdb:
            expression = self._resolve_ctes_and_temp_views(expression)
        elif self.temp_views:
            replacement_mapping = {}
            expression_ctes = {cte.alias_or_name: cte for cte in expression.ctes}  # type: ignore
            ctes_to_add = []
            for table in expression.find_all(exp.Table):
                if table.meta.get("spark_cte_binding") or not (
                    df := self.temp_views.get(table.name)
                ):
                    continue
                replacement_mapping[table] = df.expression.ctes[-1].alias_or_name
                for cte in df.expression.ctes:
                    if cte.alias_or_name not in expression_ctes:
                        ctes_to_add.append(cte)
                        expression_ctes[cte.alias_or_name] = cte
            if ctes_to_add:
                expression.set("with_", exp.With(expressions=ctes_to_add + expression.ctes))  # type: ignore

            def replace_temp_view_name_with_cte(node: exp.Expression) -> exp.Expression:
                if isinstance(node, exp.Table):
                    if not node.meta.get("spark_cte_binding") and node in replacement_mapping:
                        node.set("this", exp.to_identifier(replacement_mapping[node]))
                return node

            if replacement_mapping:
                expression = expression.transform(replace_temp_view_name_with_cte)

        if isinstance(expression, exp.Select):
            df = self._create_df(expression)
            df = df._convert_leaf_to_cte()
            # Selecting two equal display names by name from the new
            # leaf would read the first field twice. Carry both by position.
            if positional and not expression.is_star:
                names = [item.alias_or_name.lower() for item in expression.selects]
                if len(names) != len(set(names)) and all(names):
                    df.expression.set("expressions", [exp.Star()])
        elif isinstance(expression, (exp.Create, exp.Insert)):
            select_expression = expression.expression.copy()
            if isinstance(expression, exp.Insert):
                if insert_with := expression.args.get("with_"):
                    if select_with := select_expression.args.get("with_"):
                        select_with.set(
                            "expressions",
                            list(insert_with.expressions) + list(select_with.expressions),
                        )
                    else:
                        select_expression.set("with_", insert_with)
                    expression.set("with_", None)
            del expression.args["expression"]
            df = self._create_df(select_expression, output_expression_container=expression)
            df = df._convert_leaf_to_cte()
        else:
            raise ValueError(
                "Unknown expression type provided in the SQL. Please create an issue with the SQL."
            )
        if self._is_duckdb:
            # `df` selects `*, w` from a query such as `SELECT *, 1 AS w`, which would repeat `w`
            for column in df.expression.expressions:
                if column.is_star:
                    column.set("has_all_columns", True)
        return df

    def _get_schema(self, expression: exp.Expr) -> MappingSchema:
        """
        Get the known columns of the tables, for SQLGlot to use in a query.

        SQLGlot would also use the columns of a temporary view `t` for the table `db.t`. If the
        query reads such a table, this looks up the columns of all tables that aren't known.
        """
        known = self.catalog._schema
        tables = list(expression.find_all(exp.Table)) if self._is_duckdb else []
        if known.depth() != 1 or not any(t.db and t.name in self.temp_views for t in tables):
            return known
        names = {*known.mapping, *(cte.alias for cte in expression.find_all(exp.CTE))}
        others = [t for t in tables if t.name and (t.db or t.name not in names)]

        def is_field(column: exp.Column) -> bool:
            # SQLGlot takes `a.b.c` for a column of a known table `b`, even if `b` is a column of
            # `a`. It leaves that to DuckDB if it doesn't know the columns of the table.
            same_name = [t for t in others if t.alias_or_name == column.table]
            return bool(column.db and same_name) and not any(
                not t.alias and t.db == column.db and column.catalog in ("", t.catalog)
                for t in same_name
            )

        lookups = []
        # The first name tells SQLGlot how many parts a full name has
        for catalog, db, name in sorted({(t.catalog, t.db, t.name) for t in others}, reverse=True):
            table = exp.table_(name, db=db or None, catalog=catalog or None)
            lookups.append((table, self.catalog.get_columns(table)))
            if db and not catalog:
                # Keeps databases and views with the same name apart
                table.set("catalog", exp.to_identifier(""))
        # SQLGlot could take a column of an unknown table for one of the other tables
        is_known = all(types for _, types in lookups) and not any(
            is_field(column) for column in expression.find_all(exp.Column)
        )
        schema = MappingSchema(dialect=known.dialect, normalize=False)
        for table, types in lookups:
            schema.add_table(
                table,
                types if is_known else {},
                dialect=self.input_dialect,
                normalize=True,
                match_depth=bool(table.db),
            )
        for name, types in known.mapping.items():
            schema.add_table(exp.table_(name), types, match_depth=False)
        return schema

    def _resolve_ctes_and_temp_views(self, expression: exp.Expr) -> exp.Expr:
        """
        Name the CTEs of a query after their content and add those of the temporary views it reads.

        With the names from the SQL, different CTEs could be mixed up when views or DataFrames are
        combined.
        """
        views = {
            table.name: self.temp_views[table.name].expression.ctes
            for table in expression.find_all(exp.Table)
            if table.name in self.temp_views
        }
        if not views and not expression.find(exp.With):
            return expression
        expression = self._create_df(exp.Select())._replace_cte_names_with_hashes(
            expression, {name: ctes[-1] for name, ctes in views.items()}
        )
        tables = {table.name for table in expression.find_all(exp.Table)}
        # A CTE of the query can hide a view
        view_ctes = [
            cte for ctes in views.values() if ctes[-1].alias_or_name in tables for cte in ctes
        ]
        if view_ctes:
            unique_ctes: t.Dict[str, exp.CTE] = {}
            for cte in view_ctes + expression.ctes:
                unique_ctes.setdefault(cte.alias_or_name, cte)
            expression.set("with_", exp.With(expressions=list(unique_ctes.values())))
        return expression

    @property
    def _auto_incrementing_name(self) -> str:
        name = f"a{self.incrementing_id}"
        self.incrementing_id += 1
        return name

    @property
    def _random_branch_id(self) -> str:
        id = self._random_id
        self.known_branch_ids.add(id)
        return id

    @property
    def _random_sequence_id(self):
        id = self._random_id
        self.known_sequence_ids.add(id)
        return id

    @property
    def _random_id(self) -> str:
        id = "r" + uuid.uuid4().hex
        normalized_id = self._normalize_string(id)
        self.known_ids.add(normalized_id)
        return normalized_id

    @property
    def _join_hint_names(self) -> t.Set[str]:
        return {"BROADCAST", "MERGE", "SHUFFLE_HASH", "SHUFFLE_REPLICATE_NL"}

    def _normalize_string(self, value: str) -> str:
        expression = parse_identifier(value, dialect=self.input_dialect)
        normalize_identifiers(expression, dialect=self.input_dialect)
        return expression.sql(dialect=self.input_dialect)

    def _add_alias_to_mapping(self, name: str, sequence_id: str):
        self.name_to_sequence_id_mapping[self._normalize_string(name)].append(sequence_id)

    def _collect(
        self,
        expressions: t.Union[str, exp.Expr, t.List[str], t.List[exp.Expr]],
        *,
        quote_identifiers: bool = True,
        skip_normalization: bool = False,
        skip_rows: bool = False,
    ) -> t.List[Row]:
        preserve_sum = False
        for expression in ensure_list(expressions):
            preserve_sum = (
                self._is_duckdb
                and isinstance(expression, exp.Expr)
                and any(
                    p.args.get("spark_pivot") and p.find(exp.Sum) is not None
                    for p in expression.find_all(exp.Pivot)
                )
            )
            if isinstance(expression, exp.Expression):
                sql = (
                    expression.sql(dialect=self.execution_dialect)
                    if skip_normalization
                    else self._to_sql(expression, quote_identifiers=quote_identifiers)
                )
            else:
                assert isinstance(expression, str)
                sql = expression
            self._execute(sql)
        if skip_rows:
            return []
        result = self._cur.fetchall()
        if not self._cur.description:
            return []
        result = self._prepare_result_rows(result, self._cur.description)
        case_sensitive_cols = []
        for col in self._cur.description:
            col_id = safe_parse_identifier(col[0], dialect=self.execution_dialect)
            col_id._meta = {"case_sensitive": True, **(col_id._meta or {})}
            case_sensitive_cols.append(col_id)
        columns = [
            normalize_string(
                x, from_dialect="execution", to_dialect="output", to_string_literal=True
            )
            for x in case_sensitive_cols
        ]
        if preserve_sum:
            # The generic row factory normalizes Decimal to float. A Spark
            # decimal sum may carry more significant digits than a double.
            from sqlframe.base.types import Row

            rows = []
            for values in result:
                converted = Row(*(self._to_value(value) for value in values))
                converted.__fields__ = columns
                rows.append(converted)
            return rows
        return [self._to_row(columns, row) for row in result]

    def _prepare_result_rows(
        self, rows: t.Sequence[t.Sequence[t.Any]], description: t.Sequence
    ) -> t.Sequence[t.Sequence[t.Any]]:
        return rows

    def _fetchdf(
        self,
        expressions: t.Union[exp.Expr, t.List[exp.Expr]],
        *,
        quote_identifiers: bool = True,
    ) -> pd.DataFrame:
        verify_pandas_installed()
        from pandas.io.sql import read_sql_query

        all_expressions = [None] + ensure_list(expressions)
        for an_expression in all_expressions[:-1]:
            if an_expression:
                self._execute(self._to_sql(an_expression, quote_identifiers=quote_identifiers))
        assert all_expressions[-1] is not None
        return read_sql_query(
            self._to_sql(all_expressions[-1], quote_identifiers=quote_identifiers),
            self._conn,
        )

    def _mark_pivot_lineage(self, expression: exp.Expr) -> None:
        """Keep input restrictions and range provenance across qualification.

        A filtered local relation can disappear before comparison folding.
        A range is different, even when its output is statically empty.
        Resolve CTEs in the scope containing each reference, before flattening.
        """
        from sqlglot.optimizer.scope import traverse_scope
        from sqlglot.optimizer.simplify import simplify

        # Only cast comparisons use these bounds. Leave ordinary pivot
        # resolution to the normal CTE and temporary view handling.
        if not any(p.find(exp.Cast) for p in expression.find_all(exp.Pivot)):
            return
        scopes = {id(scope.expression): scope for scope in traverse_scope(expression)}
        if self.temp_views:
            # A SQL CTE shadows a same-name session view only in its scope.
            for scope in scopes.values():
                for table in scope.tables:
                    if (
                        not table.db
                        and table.name in scope.cte_sources
                        and table.name in self.temp_views
                    ):
                        table.meta["spark_cte_binding"] = True
        for pivot in expression.find_all(exp.Pivot):
            source = pivot.parent
            visited: t.Set[int] = set()
            restricted = False
            in_view = False
            fields: t.Set[str] = set()
            open_fields = True
            stages: t.List[t.Tuple[bool, int, t.Optional[int]]] = []

            def mark_bound(rows: int) -> None:
                # Walk from producer to consumer. In Spark a LIMIT supplies
                # its own maximum, even if the input has a tighter bound.
                for eliminated, offset, cap in reversed(stages):
                    rows = 0 if eliminated else max(0, rows - offset)
                    if cap is not None:
                        rows = cap
                used = {col.name.lower() for col in pivot.find_all(exp.Column)}
                # A global aggregate still produces a row on empty input.
                if not rows and fields - used:
                    pivot.meta["spark_empty_range"] = True

            while source is not None and id(source) not in visited:
                visited.add(id(source))
                if isinstance(source, exp.Table):
                    fn = source.this
                    if isinstance(fn, exp.ReadParquet):
                        # File scans do not carry VALUES-style pruning facts.
                        restricted = False
                        break
                    if isinstance(fn, exp.Anonymous) and fn.name.lower() == "range":
                        args = fn.expressions
                        if 1 <= len(args) <= 4 and all(x.is_int for x in args[:3]):
                            numbers = [int(x.sql()) for x in args[:3]]
                            start, end = (0, numbers[0]) if len(numbers) == 1 else numbers[:2]
                            step = numbers[2] if len(numbers) == 3 else 1
                            if step:
                                mark_bound(max(0, -((start - end) // step)))
                        restricted = False
                        break
                    owner = scopes.get(id(source.find_ancestor(exp.Select)))
                    cte = owner.cte_sources.get(source.name) if owner and not source.db else None
                    if cte:
                        select = cte.expression
                    elif not in_view and not source.db and source.name in self.temp_views:
                        # A retained plan is already closed over the views it
                        # used. Never resolve its sources against later views.
                        in_view = True
                        select = self.temp_views[source.name].expression
                        scopes.update((id(s.expression), s) for s in traverse_scope(select))
                    else:
                        break
                elif isinstance(source, exp.Subquery):
                    select = source.this
                else:
                    break
                if not isinstance(select, exp.Select):
                    break
                if any(
                    select.args.get(k) for k in ("joins", "group", "having", "qualify", "distinct")
                ) or any(item.find(exp.AggFunc, exp.Window) for item in select.expressions):
                    break
                if open_fields:
                    fields.update(
                        item.alias_or_name.lower()
                        for item in select.expressions
                        if not item.is_star and item.alias_or_name
                    )
                    open_fields = select.is_star
                where = select.args.get("where")
                condition = simplify(where.this.copy()) if where else exp.true()
                limit, offset = select.args.get("limit"), select.args.get("offset")
                cap = int(limit.expression.sql()) if limit and limit.expression.is_int else None
                skip = int(offset.expression.sql()) if offset and offset.expression.is_int else 0
                # Spark uses a literal FALSE as a cardinality bound before
                # folding constant comparisons. A final LIMIT 0 can prune
                # validation in the latter case only.
                eliminated = bool(where and where.this.unnest() == exp.false())
                if not eliminated and condition == exp.false():
                    pivot.meta["spark_folded_filter"] = True
                stages.append((eliminated, skip, cap))
                origin = select.args.get("from_")
                if not origin:
                    restricted = False
                    mark_bound(1)
                    break
                if condition != exp.true() or cap == 0:
                    restricted = True
                source = origin.this
            if restricted:
                pivot.meta["spark_restricted_input"] = True

    def _to_sql(
        self,
        sql: t.Union[str, exp.Expr],
        *,
        dialect: DialectType = None,
        quote_identifiers: bool = True,
        pretty: bool = False,
        **kwargs,
    ) -> str:
        return normalize_string(
            sql,
            from_dialect=self.input_dialect,
            to_dialect=dialect or self.execution_dialect,
            is_query=True,
            quote_identifiers=quote_identifiers,
            pretty=pretty,
        )

    def _get_pivot_aggregate_types(
        self, expression: exp.Expr, pivot: exp.Pivot
    ) -> t.Optional[t.List[t.Optional[exp.DataType]]]:
        return None

    def _optimize(
        self,
        expression: exp.Expr,
        dialect: t.Optional[Dialect] = None,
        quote_identifiers: bool = True,
    ) -> exp.Expr:
        dialect = dialect or self.input_dialect
        normalize_identifiers(expression, dialect=dialect)
        rules: t.List[t.Any] = list(OPTIMIZER_RULES)
        if self._is_duckdb:
            # Extraction can combine equal inner WITH definitions as
            # well as derived tables. Keep independent volatile calls
            # separate before the final naming pass.
            if any(
                has_volatile_calls(derived)
                for cte in expression.find_all(exp.CTE)
                if cte.args.get("own_name")
                for derived in cte.this.find_all(exp.Subquery, exp.CTE)
            ):
                rules.remove(eliminate_subqueries)
            rules[rules.index(pushdown_predicates)] = pushdown_unambiguous_predicates
            position = rules.index(merge_subqueries)
            rules.insert(position + 1, remove_temporary_limits)
            rules.insert(position, wrap_table_aliases)
            if sqlglot_version() < (30, 22):
                position = rules.index(qualify_func)
                rules.insert(position + 1, show_columns_of_outer_tables)
                rules.insert(
                    position,
                    lambda expr, schema: hide_columns_of_outer_tables(
                        expr, schema, hide_shadowed_outer=False
                    ),
                )
            if expression.find(exp.Pivot):
                use_spark_nulls_in_pivots(
                    expression, self._get_pivot_aggregate_types, rewrite=False
                )
                alias_pivoted_ctes(expression)
                rules[rules.index(unnest_subqueries)] = unnest_subqueries_without_pivots
        if quote_identifiers:
            quote_identifiers_func(expression, dialect=dialect)
        else:
            rules = [rule for rule in rules if rule is not quote_identifiers_func]
        schema = self._get_schema(expression)
        if self._is_duckdb and has_unclear_names(expression, schema):
            return expression
        has_shadowed_outer = self._is_duckdb and any(
            True for _ in find_shadowed_outer_columns(expression, schema)
        )
        optimized = optimize(
            expression,
            dialect=dialect,
            schema=schema,
            infer_schema=True,
            quote_identifiers=quote_identifiers,
            rules=rules,
        )
        if self._is_duckdb and (
            has_unknown_columns(optimized)
            or (
                has_shadowed_outer
                and (
                    has_outer_cte_shadowing(optimized, schema)
                    or has_unclear_names(optimized, schema)
                )
            )
        ):
            # This query only works without the optimizer
            return expression
        return optimized

    def _execute(self, sql: str) -> None:
        self._cur.execute(sql)

    @classmethod
    def _try_get_map(cls, value: t.Any) -> t.Optional[t.Dict[t.Any, t.Any]]:
        return None if not isinstance(value, dict) else value

    @classmethod
    def _to_value(cls, value: t.Any) -> t.Any:
        if (map_value := cls._try_get_map(value)) is not None:
            return {
                normalize_string(k, from_dialect="execution", to_dialect="output")
                if isinstance(k, str)
                else k: cls._to_value(v)
                for k, v in map_value.items()
            }
        elif isinstance(value, dict):
            return cls._to_row(list(value.keys()), list(value.values()))
        elif isinstance(value, (list, set, tuple)) and value:
            return [cls._to_value(x) for x in value]
        elif isinstance(value, datetime.datetime):
            return value.replace(tzinfo=None)
        elif is_relativedelta_like(value):
            return datetime.timedelta(
                days=value.days, hours=value.hours, minutes=value.minutes, seconds=value.seconds
            )

        return value

    @classmethod
    def _to_row(cls, columns: t.List[str], values: t.Iterable[t.Any]) -> Row:
        from sqlframe.base.types import Row, _create_row

        converted_values = []
        for value in values:
            converted_values.append(cls._to_value(value))
        return _create_row(columns, converted_values)

    @property
    def _is_bigquery(self) -> bool:
        return False

    @property
    def _is_databricks(self) -> bool:
        return False

    @property
    def _is_duckdb(self) -> bool:
        return False

    @property
    def _is_postgres(self) -> bool:
        return False

    @property
    def _is_redshift(self) -> bool:
        return False

    @property
    def _is_snowflake(self) -> bool:
        return False

    @property
    def _is_spark(self) -> bool:
        return False

    @property
    def _is_standalone(self) -> bool:
        return False

    class Builder:
        SQLFRAME_INPUT_DIALECT_KEY = "sqlframe.input.dialect"
        SQLFRAME_OUTPUT_DIALECT_KEY = "sqlframe.output.dialect"
        SQLFRAME_EXECUTION_DIALECT_KEY = "sqlframe.execution.dialect"
        SQLFRAME_CONN_KEY = "sqlframe.conn"
        SQLFRAME_SCHEMA_KEY = "sqlframe.schema"
        DEFAULT_INPUT_DIALECT = "spark"
        DEFAULT_OUTPUT_DIALECT = "spark"
        DEFAULT_EXECUTION_DIALECT = "spark"

        def __init__(self):
            self.input_dialect = self.DEFAULT_INPUT_DIALECT
            self.output_dialect = self.DEFAULT_OUTPUT_DIALECT
            self.execution_dialect = self.DEFAULT_EXECUTION_DIALECT
            self._conn = None
            self._session_kwargs = {}

        def __getattr__(self, item) -> Self:
            # When a @property raises AttributeError, Python falls through to __getattr__.
            # If the attribute is defined on the class as a property, the error came from
            # the property getter, not from a missing attribute. Re-invoke it to surface
            # the real error instead of silently returning self.
            for cls in type(self).__mro__:
                if item in cls.__dict__:
                    desc = cls.__dict__[item]
                    if isinstance(desc, (property, cached_property)):
                        try:
                            return (
                                desc.fget(self) if isinstance(desc, property) else desc.func(self)
                            )
                        except AttributeError as e:
                            raise RuntimeError(f"Error accessing attribute {item!r}: {e!r}") from e
                    raise AttributeError(item)
            return self

        def __call__(self, *args, **kwargs):
            return self

        @property
        def session(self) -> _BaseSession:
            return _BaseSession(**self._session_kwargs)

        def getOrCreate(self) -> _BaseSession:
            from sqlframe import ACTIVATE_CONFIG

            for k, v in ACTIVATE_CONFIG.items():
                self._set_config(k, v)
            self._set_session_properties()
            return self.session

        def _set_config(
            self,
            key: t.Optional[str] = None,
            value: t.Optional[t.Any] = None,
            *,
            map: t.Optional[t.Dict[str, t.Any]] = None,
        ) -> None:
            if value is not None:
                if key == self.SQLFRAME_INPUT_DIALECT_KEY:
                    self.input_dialect = value
                elif key == self.SQLFRAME_OUTPUT_DIALECT_KEY:
                    self.output_dialect = value
                elif key == self.SQLFRAME_EXECUTION_DIALECT_KEY:
                    self.execution_dialect = value
                elif key == self.SQLFRAME_CONN_KEY:
                    self._session_kwargs["conn"] = value
                elif key == self.SQLFRAME_SCHEMA_KEY:
                    self._session_kwargs["schema"] = value
                else:
                    self._session_kwargs[key] = value
            if map:
                if self.SQLFRAME_INPUT_DIALECT_KEY in map:
                    self.input_dialect = map[self.SQLFRAME_INPUT_DIALECT_KEY]
                if self.SQLFRAME_OUTPUT_DIALECT_KEY in map:
                    self.output_dialect = map[self.SQLFRAME_OUTPUT_DIALECT_KEY]
                if self.SQLFRAME_EXECUTION_DIALECT_KEY in map:
                    self.execution_dialect = map[self.SQLFRAME_EXECUTION_DIALECT_KEY]
                if self.SQLFRAME_CONN_KEY in map:
                    self._session_kwargs["conn"] = map[self.SQLFRAME_CONN_KEY]
                if self.SQLFRAME_SCHEMA_KEY in map:
                    self._session_kwargs["schema"] = map[self.SQLFRAME_SCHEMA_KEY]

        def config(
            self,
            key: t.Optional[str] = None,
            value: t.Optional[t.Any] = None,
            conf: t.Optional[t.Any] = None,
            *,
            map: t.Optional[t.Dict[str, t.Any]] = None,
        ) -> Self:
            self._set_config(key, value, map=map)
            return self

        def _set_session_properties(self) -> None:
            self.session.input_dialect = Dialect.get_or_raise(self.input_dialect)
            self.session.output_dialect = Dialect.get_or_raise(self.output_dialect)
            self.session.execution_dialect = Dialect.get_or_raise(self.execution_dialect)
            if hasattr(self.session, "_connection") and not self.session._connection:
                self.session._connection = self._conn

    builder = Builder()
