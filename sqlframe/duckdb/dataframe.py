from __future__ import annotations

import logging
import sys
import typing as t
import uuid

from sqlglot import exp

from sqlframe.base.dataframe import (
    BaseDataFrame,
    _BaseDataFrameNaFunctions,
    _BaseDataFrameStatFunctions,
)
from sqlframe.base.exceptions import UnsupportedOperationError
from sqlframe.base.mixins.dataframe_mixins import (
    NoCachePersistSupportMixin,
    TypedColumnsFromTempViewMixin,
)
from sqlframe.duckdb.group import DuckDBGroupedData

if sys.version_info >= (3, 11):
    from typing import Self
else:
    from typing_extensions import Self

if t.TYPE_CHECKING:
    from pyarrow import RecordBatchReader
    from pyarrow import Table as ArrowTable

    from sqlframe.base._typing import ColumnOrName
    from sqlframe.duckdb.group import DuckDBGroupedData  # noqa
    from sqlframe.duckdb.readwriter import DuckDBDataFrameWriter  # noqa
    from sqlframe.duckdb.session import DuckDBSession  # noqa

logger = logging.getLogger(__name__)

_GENERATOR_TYPES = (exp.Explode, exp.Posexplode)


def _find_nodes(
    expression: exp.Expr, types: t.Any, prune: t.Any = exp.Query
) -> t.Iterator[exp.Expr]:
    """Yield `types` nodes of `expression` without descending into `prune` nodes."""
    for node in expression.walk(prune=lambda node: isinstance(node, prune)):
        if isinstance(node, types):
            yield node


def _contains(expression: exp.Expr, types: t.Any, prune: t.Any = exp.Query) -> bool:
    return next(_find_nodes(expression, types, prune), None) is not None


def _input_refs(
    expression: exp.Expr, bound: t.FrozenSet[str] = frozenset()
) -> t.Iterator[exp.Column]:
    """Yield column references to the select's input, skipping lambda parameters."""
    if isinstance(expression, exp.Query):
        # Input columns are renamed while staging, which would break references from subqueries.
        raise UnsupportedOperationError(
            "SQLFrame's DuckDB implementation does not support subqueries in a select that "
            "combines explode/posexplode with a window function or another generator. "
            "Project the subquery in a separate select first."
        )
    if isinstance(expression, exp.Lambda):
        bound = bound | {parameter.name for parameter in expression.expressions}
    if isinstance(expression, exp.Column):
        if expression.parts[0].name not in bound:
            yield expression
        return
    for child in expression.iter_expressions():
        yield from _input_refs(child, bound)


def _temporary_name() -> str:
    return f"__sqlframe_{uuid.uuid4().hex}"


class DuckDBDataFrameNaFunctions(_BaseDataFrameNaFunctions["DuckDBDataFrame"]):
    pass


class DuckDBDataFrameStatFunctions(_BaseDataFrameStatFunctions["DuckDBDataFrame"]):
    pass


class DuckDBDataFrame(
    NoCachePersistSupportMixin,
    TypedColumnsFromTempViewMixin,
    BaseDataFrame[
        "DuckDBSession",
        "DuckDBDataFrameWriter",
        "DuckDBDataFrameNaFunctions",
        "DuckDBDataFrameStatFunctions",
        "DuckDBGroupedData",
    ],
):
    _na = DuckDBDataFrameNaFunctions
    _stat = DuckDBDataFrameStatFunctions
    _group_data = DuckDBGroupedData

    def _rewrite_select(self, cols: t.Sequence[ColumnOrName], **kwargs) -> t.Optional[Self]:
        """Stage generators and window functions in Spark evaluation order.

        DuckDB evaluates window functions before UNNEST expands the rows, and zips multiple
        UNNESTs of one projection. Spark evaluates outer windows over the expanded rows and
        expands each generator separately (cartesian product). Each generator is therefore
        expanded in its own CTE, with its argument evaluated at that expansion stage. Windows
        inside generator arguments are evaluated on the original input; outer windows and
        scalar projections see the expanded rows. Aggregate projections are left to DuckDB:
        like Spark, it evaluates windows after the aggregation and before UNNEST. Shapes whose
        bindings cannot be preserved are rejected. Returns None if no staging is needed.
        """
        from sqlframe.base.column import Column

        expressions = [Column.ensure_col(col).expression for col in cols]
        generator_count = 0
        for expression in expressions:
            if not _contains(expression, _GENERATOR_TYPES):
                continue
            generator = (
                expression.this if isinstance(expression, exp.Aliases) else expression.unalias()
            )
            # Spark rejects nested generators as well.
            if not isinstance(generator, _GENERATOR_TYPES) or _contains(
                generator.this, _GENERATOR_TYPES
            ):
                raise UnsupportedOperationError(
                    "SQLFrame's DuckDB implementation does not support a nested generator. "
                    "Project each explode/posexplode directly in a separate select."
                )
            generator_count += 1
        if not generator_count:
            return None
        if any(_contains(e, exp.AggFunc, prune=(exp.Query, exp.Window)) for e in expressions):
            # Spark allows only one generator per aggregate select as well.
            if generator_count > 1:
                raise UnsupportedOperationError(
                    "SQLFrame's DuckDB implementation does not support multiple generators in an "
                    "aggregate select. Aggregate in a separate select first."
                )
            return None
        has_outer_window = any(
            _contains(e, exp.Window) for e in expressions if not _contains(e, _GENERATOR_TYPES)
        )
        if generator_count == 1 and not has_outer_window:
            return None

        # Expand stars against the original input, before introducing any helper columns.
        columns = self._ensure_and_normalize_cols(cols)
        if "skip_update_display_name_mapping" not in kwargs:
            self._update_display_name_mapping_for_select(cols)
        input_names = {
            col.expression.alias_or_name
            for col in self._ensure_and_normalize_cols([Column(exp.Star())])
        }
        scalar_aliases = {
            col.expression.alias_or_name
            for col in columns
            if isinstance(col.expression, exp.Alias)
            and not _contains(col.expression, _GENERATOR_TYPES)
        } - input_names

        def generator_parts(col: Column) -> t.Tuple[t.List[str], exp.Expr]:
            if isinstance(col.expression, exp.Aliases):
                return [alias.name for alias in col.expression.aliases], col.expression.this
            return [col.expression.alias_or_name], col.expression.unalias()

        generator_aliases = {
            name
            for col in columns
            if _contains(col.expression, _GENERATOR_TYPES)
            for name in generator_parts(col)[0]
        }
        same_select_aliases = scalar_aliases | (generator_aliases - input_names)

        base_columns: t.List[Column] = []  # Evaluated on the unexpanded input
        generator_columns: t.List[Column] = []  # One expansion stage each
        outer_columns: t.List[Column] = []  # Evaluated on the expanded rows
        staged_names: t.Set[str] = set()
        generated_columns: t.Dict[str, str] = {}
        ambiguous_names: t.Set[str] = set()

        def stage(expression: exp.Expr) -> str:
            name = _temporary_name()
            staged_names.add(name)
            base_columns.append(Column(expression).alias(name))
            return name

        for col in columns:
            if not _contains(col.expression, _GENERATOR_TYPES):
                outer_columns.append(col.copy())
                continue
            names, generator = generator_parts(col)
            if any(
                not ref.table and ref.name in same_select_aliases for ref in _input_refs(generator)
            ):
                raise UnsupportedOperationError(
                    "SQLFrame's DuckDB implementation does not support a generator referencing "
                    "a same-select alias alongside a window function or another generator. "
                    "Add the referenced column in a separate select first."
                )
            generator = generator.copy()
            # Only windows run on the unexpanded input. The rest of the argument stays in the
            # generator's stage, so volatile expressions run once per row of that stage.
            for window in list(
                _find_nodes(generator.this, exp.Window, prune=(exp.Query, exp.Window))
            ):
                window.replace(exp.column(stage(window.copy())))
            temp_names = [_temporary_name() for _ in names]
            staged_names.update(temp_names)
            generator_columns.append(Column(generator).alias(*temp_names))
            for name, temp_name in zip(names, temp_names):
                if name in generated_columns:
                    ambiguous_names.add(name)
                generated_columns[name] = temp_name
                outer_columns.append(Column(exp.column(temp_name)).alias(name))

        # Transport input references individually: a star would lose the identities of equally
        # named columns from different join inputs at the CTE boundary.
        transported: t.Dict[exp.Column, str] = {}

        def transport(ref: exp.Column) -> exp.Column:
            if ref not in transported:
                transported[ref.copy()] = stage(ref.copy())
            return exp.column(transported[ref])

        for col in generator_columns:
            for ref in list(_input_refs(col.expression)):
                if ref.name not in staged_names:
                    ref.replace(transport(ref))

        for col in outer_columns:
            # Pin the output name before the referenced input column is renamed.
            if isinstance(col.expression, (exp.Column, exp.Cast)) and col.expression.alias_or_name:
                col.expression = exp.alias_(col.expression, col.expression.alias_or_name)
            for ref in list(_input_refs(col.expression)):
                if ref.name in staged_names or (not ref.table and ref.name in scalar_aliases):
                    continue
                if not ref.table and ref.name in generated_columns and ref.name not in input_names:
                    if ref.name in ambiguous_names:
                        raise UnsupportedOperationError(
                            f"Reference '{ref.name}' is ambiguous: multiple generators in this "
                            "select produce a column with that name."
                        )
                    ref.replace(exp.column(generated_columns[ref.name]))
                else:
                    ref.replace(transport(ref))

        if not base_columns:
            # Constant-only generators still need one carrier row per original input row.
            stage(exp.Literal.number(1))
        # The outer select already tracks the user operation. Internal selects bypass the
        # decorator because CTE boundaries are placed explicitly by this rewrite.
        df = self.select.__wrapped__(  # type: ignore
            self, *base_columns, skip_update_display_name_mapping=True
        )._convert_leaf_to_cte()
        # One UNNEST per projection: DuckDB zips UNNESTs that share a projection.
        for col in generator_columns:
            df = df.select.__wrapped__(
                df, "*", col, skip_update_display_name_mapping=True
            )._convert_leaf_to_cte()
        kwargs["skip_update_display_name_mapping"] = True
        return df.select.__wrapped__(df, *outer_columns, **kwargs)

    def _validate_plan(self) -> None:
        if not self.session.eager_validation:
            return

        import duckdb
        from sqlglot import exp

        expressions = self._get_expressions(optimize=False)
        if len(expressions) != 1 or not isinstance(expressions[0], exp.Select):
            return
        sql = "EXPLAIN " + self.session._to_sql(expressions[0])
        # Older DuckDB releases discard unfinished results on a new statement.
        # Use a separate cursor there; newer releases report a busy connection.
        resource_in_use = getattr(duckdb, "ResourceInUseException", None)
        if resource_in_use:
            try:
                self.session._conn.sql(sql)
                return
            except resource_in_use:
                pass

        cursor = self.session._conn.cursor()
        try:
            cursor.sql(sql)
        except duckdb.CatalogException:
            # Cursors cannot see connection-local temporary tables. Defer the
            # catalog check until the query can run on the original connection.
            pass
        finally:
            cursor.close()

    def explain(
        self, extended: t.Optional[t.Union[bool, str]] = None, mode: t.Optional[str] = None
    ) -> None:
        results = self._get_explain_plan_rows()
        print(results[0][1])

    @t.overload
    def toArrow(self) -> ArrowTable: ...

    @t.overload
    def toArrow(self, batch_size: int) -> RecordBatchReader: ...

    def toArrow(self, batch_size: t.Optional[int] = None) -> t.Union[ArrowTable, RecordBatchReader]:
        if hasattr(self.session._cur, "fetch_arrow_table"):
            self._collect(skip_rows=True)
            assert self.session._last_result is not None
            if not batch_size:
                return getattr(self.session._last_result, "fetch_arrow_table")()
            return getattr(self.session._last_result, "fetch_record_batch")(batch_size)

        expressions = self._get_expressions(optimize=False)
        for expression in expressions[:-1]:
            self.session._execute(self.session._to_sql(expression))
        relation = self.session._cur.sql(self.session._to_sql(expressions[-1]))
        if not batch_size:
            return relation.to_arrow_table()
        return relation.to_arrow_reader(batch_size)
