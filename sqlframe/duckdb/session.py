from __future__ import annotations

import re
import typing as t
from functools import cached_property

from sqlglot import Dialect, exp, parse_one
from sqlglot.dialects import DuckDB, Spark
from sqlglot.errors import OptimizeError, SqlglotError
from sqlglot.optimizer.annotate_types import annotate_types
from sqlglot.optimizer.qualify import qualify as qualify_func

from sqlframe.base.session import _BaseSession
from sqlframe.base.transforms import (
    _filtered_pivot_barriers,
    _is_safe_try_cast,
    _pivot_literal,
    _restore_positional_names,
    fold_pivot_in_constants,
    lower_pivot_filters_for_legacy_duckdb,
    lower_spark_pivot_first_ignore_nulls,
    normalize_decimal_pivot_keys,
    pivot_aggregates_query,
    truncates_casts,
    use_spark_nulls_in_pivots,
)
from sqlframe.base.util import soundex
from sqlframe.duckdb.casts import truncate_integer_casts
from sqlframe.duckdb.catalog import DuckDBCatalog
from sqlframe.duckdb.dataframe import DuckDBDataFrame
from sqlframe.duckdb.readwriter import DuckDBDataFrameReader, DuckDBDataFrameWriter
from sqlframe.duckdb.table import DuckDBTable
from sqlframe.duckdb.udf import DuckDBUDFRegistration

if t.TYPE_CHECKING:
    from duckdb import DuckDBPyConnection

else:
    DuckDBPyConnection = t.Any


def _array_sql(generator: DuckDB.Generator, array: exp.Array) -> str:
    if array.expressions and isinstance(array.expressions[0], exp.Comprehension):
        # SQLGlot 30.2 writes ARRAY(...) instead of [...] if there is a subquery in it
        return f"[{generator.expressions(array, flat=True)}]"
    return DuckDB.Generator.TRANSFORMS[exp.Array](generator, array)


class _DuckDBV2(DuckDB):
    class Generator(DuckDB.Generator):
        TRANSFORMS = {**DuckDB.Generator.TRANSFORMS, exp.Array: _array_sql}

        def lambda_sql(self, expression: exp.Lambda, *args, **kwargs) -> str:
            expression = expression.copy()
            expression.set("colon", True)
            return super().lambda_sql(expression, *args, **kwargs)


_SPARK_TIMEZONE_KEY = "spark.sql.session.timeZone"
_DUCKDB_PIVOT_FILTER_FIXED = (2, 0, 1)


def _duckdb_version_tuple(target_dialect: Dialect) -> t.Tuple[int, int, int]:
    import duckdb

    if target_dialect.version < (1000,):
        parts = [int(p) for p in target_dialect.version[:3]]
    else:
        parts = [int(p) for p in re.findall(r"\d+", duckdb.__version__)[:3]]
    while len(parts) < 3:
        parts.append(0)
    return (parts[0], parts[1], parts[2])


class _DuckDBRuntimeConfig:
    """The Spark session timezone backed by DuckDB's connection setting."""

    def __init__(self, session: DuckDBSession):
        self._session = session

    def get(self, key: str) -> str:
        if key != _SPARK_TIMEZONE_KEY:
            raise NotImplementedError(f"Unsupported Spark session config: {key}")
        return self._session._conn.execute("SELECT current_setting('TimeZone')").fetchall()[0][0]

    def set(self, key: str, value: str) -> None:
        if key != _SPARK_TIMEZONE_KEY:
            raise NotImplementedError(f"Unsupported Spark session config: {key}")
        self._session._conn.execute("SET SESSION TimeZone = ?", [value])


class DuckDBSession(
    _BaseSession[
        DuckDBCatalog,
        DuckDBDataFrameReader,
        DuckDBDataFrameWriter,
        DuckDBDataFrame,
        DuckDBTable,
        DuckDBPyConnection,  # type: ignore[type-var]
        DuckDBUDFRegistration,
    ]
):
    _catalog = DuckDBCatalog
    _reader = DuckDBDataFrameReader
    _writer = DuckDBDataFrameWriter
    _df = DuckDBDataFrame
    _table = DuckDBTable
    _udf_registration = DuckDBUDFRegistration

    def __init__(
        self,
        conn: t.Optional[DuckDBPyConnection] = None,
        *args,
        eager_validation: t.Optional[bool] = None,
        **kwargs,
    ):
        import duckdb
        from duckdb import InvalidInputException

        if eager_validation is not None and not isinstance(eager_validation, bool):
            raise ValueError("sqlframe.eager_validation must be a boolean")
        if eager_validation is not None or not hasattr(self, "eager_validation"):
            self.eager_validation = bool(eager_validation)

        try:  # Available from duckdb 1.4.1
            from duckdb.sqltypes import VARCHAR
        except ImportError:
            from duckdb.typing import VARCHAR

        if not hasattr(self, "_conn"):
            conn = conn or duckdb.connect()
            try:
                self._udf_conn = conn.cursor()
                self._udf_conn.create_function("SOUNDEX", lambda x: soundex(x), return_type=VARCHAR)
            except (ImportError, InvalidInputException):
                pass

            super().__init__(conn, *args, **kwargs)
            self._last_result = None

    @cached_property
    def _cur(self) -> DuckDBPyConnection:
        return self._conn

    @cached_property
    def conf(self) -> _DuckDBRuntimeConfig:
        return _DuckDBRuntimeConfig(self)

    @classmethod
    def _try_get_map(cls, value: t.Any) -> t.Optional[t.Dict[t.Any, t.Any]]:
        if value and isinstance(value, dict):
            # If a key is not a string then it must not represent a column and therefore must be a map
            if any(not isinstance(k, str) for k in value):
                return value
        return None

    def _execute(self, sql: str) -> None:
        self._last_result = self._cur.execute(sql)

    def _duckdb_dialect(self) -> t.Tuple[Dialect, bool]:
        import duckdb

        duckdb_v2 = tuple(map(int, duckdb.__version__.split(".")[:2])) >= (2, 0)
        return (_DuckDBV2 if duckdb_v2 else DuckDB)(version=duckdb.__version__), duckdb_v2

    def _get_pivot_aggregate_types(
        self, expression: exp.Expr, pivot: exp.Pivot
    ) -> t.Optional[t.List[t.Optional[exp.DataType]]]:
        probe = pivot_aggregates_query(pivot)
        if probe is None:
            return None
        try:
            qualified = qualify_func(
                probe.copy(),
                dialect="spark",
                quote_identifiers=False,
                identify=False,
                validate_qualify_columns=False,
                schema=self.catalog._schema,
            )
            annotated = annotate_types(qualified, dialect="spark", schema=self.catalog._schema)
        except SqlglotError:
            try:
                annotated = annotate_types(
                    probe.copy(), dialect="spark", schema=self.catalog._schema
                )
            except SqlglotError:
                return None
        if len(annotated.selects) != len(pivot.expressions):
            return None
        types = [sel.type for sel in annotated.selects]
        if any(dt is None or dt.is_type(exp.DataType.Type.UNKNOWN) for dt in types):
            try:
                without_schema = annotate_types(qualified.copy(), dialect="spark")
            except SqlglotError:
                without_schema = None
            if without_schema is not None and len(without_schema.selects) == len(types):
                types = [
                    alt.type
                    if (dt is None or dt.is_type(exp.DataType.Type.UNKNOWN))
                    and alt.type is not None
                    and not alt.type.is_type(exp.DataType.Type.UNKNOWN)
                    else dt
                    for dt, alt in zip(types, without_schema.selects)
                ]
        return types

    def _optimize(
        self,
        expression: exp.Expr,
        dialect: t.Optional[Dialect] = None,
        quote_identifiers: bool = True,
    ) -> exp.Expr:
        # SQLGlot can drop a CTE reference list on merge or expand a
        # duplicate-name star into two copies of its first column.
        if any(s.meta.get("spark_positional") for s in expression.find_all(exp.Select)):
            return expression
        pivots = list(expression.find_all(exp.Pivot))
        numeric = [p for p in pivots if p.meta.get("spark_numeric_values")]
        strict = [
            p
            for p in pivots
            if p.args.get("spark_pivot")
            and any(
                not _is_safe_try_cast(cast) and cast.find(exp.AggFunc) is not None
                for agg in p.expressions
                for cast in agg.find_all(exp.Cast)
            )
        ]
        # SQLGlot may also lose a qualified aggregate input on an integer-only
        # pivot. Give cast aggregates the same resolution fallback as numeric labels.
        if not numeric and not strict:
            return super()._optimize(expression, dialect, quote_identifiers)
        # Preserve a correlated reader's grouping constraint. Decorrelation
        # can obscure which rows its sibling needs before the strict cast.
        if _filtered_pivot_barriers(expression) or (
            strict
            and expression.find(exp.Exists)
            and any(cte.find(exp.Pivot) for cte in expression.find_all(exp.CTE))
        ):
            return expression
        # A simplified fractional literal can lose its explicit floating
        # type, changing both SUM's accumulator and the exported schema.
        if any(
            cast.to.is_type(exp.DataType.Type.FLOAT, exp.DataType.Type.DOUBLE)
            and cast.this.is_number
            for pivot in numeric
            for agg in pivot.find_all(exp.Sum)
            for cast in agg.find_all(exp.Cast)
        ):
            return expression
        if strict:
            # Folding the input predicate to FALSE changes which
            # comparisons Spark validates before a final LIMIT 0.
            if any(p.meta.get("spark_folded_filter") for p in strict):
                return expression
            # Folding a contradictory predicate can erase an invalid
            # integral comparison before Spark's constant validation.
            if any(
                where.find(exp.And, exp.Or)
                and any(literal.is_string for literal in where.find_all(exp.Literal))
                for where in expression.find_all(exp.Where)
            ):
                return expression
            # Distributing OR over AND can create a new, independent grouping
            # filter. That changes which casts Spark evaluates before the WHERE.
            if any(
                term.find(exp.And) is not None
                for where in expression.find_all(exp.Where)
                for term in where.find_all(exp.Or)
            ):
                return expression
        # Star expansion can drop invalid list entries before either binder sees them.
        if any(p.meta.get("spark_arity_mismatch") for p in numeric):
            return expression
        # Star expansion normalizes generated scientific names to lower case.
        if any(
            p.meta.get("spark_scientific_name") or p.meta.get("spark_positional") for p in numeric
        ):
            return expression
        # Merging an unresolved star or a renamed CTE reference can
        # discard its column list while the reader still uses those names.
        renamed = {
            t.name for t in expression.find_all(exp.Table) if t.alias_column_names and not t.db
        }
        for source in expression.find_all(exp.CTE, exp.Subquery):
            if (
                isinstance(source, exp.CTE)
                and source.alias in renamed
                and source.this.find(exp.Pivot)
            ):
                return expression
            if (
                source.alias_column_names
                and source.this.is_star
                and any(
                    p.meta.get("spark_numeric_values") and not p.meta.get("spark_group_types")
                    for p in source.this.find_all(exp.Pivot)
                )
            ):
                return expression
        candidate = expression.copy()
        # Decorrelation can produce GROUP BY <integer> on a single literal,
        # which is interpreted as a column ordinal on both target engines.
        for test in candidate.find_all(exp.In):
            query = test.args.get("query")
            if query is not None and (literal := _pivot_literal(query)) is not None:
                test.set("query", None)
                test.set("expressions", [literal])
        try:
            result = super()._optimize(candidate, dialect, quote_identifiers)
        except OptimizeError:
            # A late-bound table can leave the optimizer unable to resolve the key.
            # Leave name resolution (including ambiguous references) to the engine.
            return expression
        optimized = [p for p in result.find_all(exp.Pivot) if p.meta.get("spark_numeric_values")]
        if len(optimized) != len(numeric):
            # Constant false predicates must not erase type validation.
            return expression
        for pivot in optimized:
            # Merging a pivot subquery directly into a JOIN can make the
            # unqualified key ambiguous with a column from the left input.
            if pivot.parent is not None and isinstance(pivot.parent.parent, exp.Join):
                return expression
            # A pivot alias introduces a subquery when rendered. Older
            # optimizers can leave outer columns qualified by its hidden
            # input name after merging a SELECT * wrapper.
            owner = pivot.find_ancestor(exp.Select)
            source = pivot.parent.alias_or_name if pivot.parent else ""
            if (
                pivot.alias
                and source
                and source != pivot.alias
                and owner is not None
                and not owner.args.get("joins")
                and any(
                    col.table == source and col.find_ancestor(exp.Pivot, exp.Select) is owner
                    for col in owner.find_all(exp.Column)
                )
            ):
                return expression
            pivot.fields[0].set(
                "expressions", [v.copy() for v in pivot.meta["spark_numeric_values"]]
            )
        return result

    def _to_sql(self, sql: t.Union[str, exp.Expr], **kwargs) -> str:
        if isinstance(sql, exp.Expr):
            # Pivot lowering already restores names on its private DuckDB copy.
            if (
                any(s.meta.get("spark_positional") for s in sql.find_all(exp.Select))
                and not sql.find(exp.Pivot)
                and isinstance(
                    Dialect.get_or_raise(kwargs.get("dialect") or self.execution_dialect), DuckDB
                )
            ):
                sql = sql.copy()
                _restore_positional_names(sql)
            # Qualification expands stars using the original names, but loses
            # the case-sensitive marker when it creates aliases and references.
            generated = {
                col.name.lower(): col.name
                for pivot in sql.find_all(exp.Pivot)
                if pivot.meta.get("spark_scientific_name")
                for col in pivot.args.get("columns") or []
                if "E" in col.name
            }
            display = {
                key: name
                for pivot in sql.find_all(exp.Pivot)
                for key, name in pivot.meta.get("spark_display_names", {}).items()
            }
            generated.update(display)
            if generated:
                projected = {a.alias for a in sql.find_all(exp.Alias)}
                sql = sql.copy()
                for identifier in sql.find_all(exp.Identifier):
                    name = generated.get(identifier.name.lower())
                    if name and (
                        identifier.name == name
                        or (
                            identifier.name.lower() in display
                            and not isinstance(identifier.parent, exp.PivotAlias)
                        )
                        or (
                            isinstance(identifier.parent, exp.Column)
                            and name in projected
                            and identifier.name not in projected
                        )
                    ):
                        identifier.set("this", name)
                        identifier.meta["case_sensitive"] = True
        # The stored reader is a DuckDB table function. For Spark SQL,
        # a single literal Parquet source is a qualified file relation.
        # Keep options, lists of paths and dynamic readers intact.
        if (
            isinstance(sql, exp.Expr)
            and isinstance(kwargs.get("dialect"), Spark)
            and sql.find(exp.ReadParquet)
            and any(p.args.get("spark_pivot") for p in sql.find_all(exp.Pivot))
        ):
            sql = sql.copy()
            for reader in sql.find_all(exp.ReadParquet):
                table = reader.parent
                if (
                    not isinstance(table, exp.Table)
                    or table.this is not reader
                    or len(reader.expressions) != 1
                ):
                    continue
                paths = reader.expressions[0]
                if (
                    isinstance(paths, exp.Array)
                    and len(paths.expressions) == 1
                    and paths.expressions[0].is_string
                ):
                    path = exp.to_identifier(paths.expressions[0].this, quoted=True)
                    path.meta["case_sensitive"] = True
                    table.set("db", exp.to_identifier("parquet"))
                    table.set("this", path)
        dialect, duckdb_v2 = self._duckdb_dialect()
        target = kwargs.setdefault("dialect", dialect)
        target_dialect = Dialect.get_or_raise(target)
        if isinstance(sql, exp.Expr) and isinstance(target_dialect, DuckDB):
            by_default = truncates_casts(self.input_dialect)
            if sql.find(exp.Pivot):
                sql = sql.copy()
                fold_pivot_in_constants(sql, truncate_int_casts=by_default)
                use_spark_nulls_in_pivots(sql, self._get_pivot_aggregate_types)
            sql = truncate_integer_casts(sql, by_default)
            if sql.find(exp.Pivot):
                sql = sql.copy()
                is_legacy_filter = (
                    _duckdb_version_tuple(target_dialect) < _DUCKDB_PIVOT_FILTER_FIXED
                )
                lower_spark_pivot_first_ignore_nulls(sql, legacy_filter=is_legacy_filter)
                if is_legacy_filter:
                    lower_pivot_filters_for_legacy_duckdb(sql)
                normalize_decimal_pivot_keys(sql)
        generated_sql = super()._to_sql(sql, **kwargs)
        if duckdb_v2 and " -> " in generated_sql:
            # Older SQLGlot generators insert some lambdas after lambda_sql has run.
            parsed = parse_one(generated_sql, dialect="duckdb")
            if parsed.find(exp.Lambda):
                return parsed.sql(dialect=dialect)
        return generated_sql

    @property
    def _is_duckdb(self) -> bool:
        return True

    class Builder(_BaseSession.Builder):
        DEFAULT_EXECUTION_DIALECT = "duckdb"
        EAGER_VALIDATION_KEY = "sqlframe.eager_validation"

        def _set_eager_validation(self, value: t.Any) -> None:
            if not isinstance(value, bool):
                raise ValueError("sqlframe.eager_validation must be a boolean")
            self._session_kwargs["eager_validation"] = value
            if "session" in self.__dict__:
                self.session.eager_validation = value

        def __init__(self):
            super().__init__()
            self._time_zone: t.Optional[str] = None

        def _set_config(
            self,
            key: t.Optional[str] = None,
            value: t.Optional[t.Any] = None,
            *,
            map: t.Optional[t.Dict[str, t.Any]] = None,
        ) -> None:
            if key == self.EAGER_VALIDATION_KEY:
                self._set_eager_validation(value)
                key, value = None, None
            if map and self.EAGER_VALIDATION_KEY in map:
                self._set_eager_validation(map[self.EAGER_VALIDATION_KEY])
                map = {k: v for k, v in map.items() if k != self.EAGER_VALIDATION_KEY}
            if key == _SPARK_TIMEZONE_KEY:
                if value is not None:
                    self._time_zone = value
                key = value = None
            if map and _SPARK_TIMEZONE_KEY in map:
                self._time_zone = map[_SPARK_TIMEZONE_KEY]
            super()._set_config(key, value, map=map)

        @cached_property
        def session(self) -> DuckDBSession:
            return DuckDBSession(**self._session_kwargs)

        def getOrCreate(self) -> DuckDBSession:
            session = t.cast(DuckDBSession, super().getOrCreate())
            if self._time_zone is not None:
                session.conf.set(_SPARK_TIMEZONE_KEY, self._time_zone)
            return session

    builder = Builder()
