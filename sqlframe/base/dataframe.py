# This code is based on code from Apache Spark under the license found in the LICENSE file located in the 'sqlframe' folder.

from __future__ import annotations

import enum
import functools
import inspect
import itertools
import json
import logging
import sys
import typing as t
import uuid
import zlib
from copy import copy
from dataclasses import dataclass
from uuid import uuid4

import sqlglot
from prettytable import PrettyTable
from sqlglot import Dialect, maybe_parse
from sqlglot import expressions as exp
from sqlglot import lineage as sqlglot_lineage
from sqlglot.helper import ensure_list, find_new_name, flatten, seq_get
from sqlglot.optimizer.pushdown_projections import pushdown_projections
from sqlglot.optimizer.qualify import qualify

from sqlframe.base.catalog import Column as CatalogColumn
from sqlframe.base.operations import Operation, operation
from sqlframe.base.transforms import (
    ContainerTypeAnnotator,
    find_lambda_names,
    has_volatile_calls,
    parenthesize_bitwise_not,
    replace_id_value,
)
from sqlframe.base.util import (
    build_drop,
    get_func_from_session,
    get_tables_from_expression_with_join,
    normalize_string,
    partition_to,
    quote_preserving_alias_or_name,
    sqlglot_to_spark,
    verify_openai_installed,
)

if sys.version_info >= (3, 11):
    from typing import Self
else:
    from typing_extensions import Self

if t.TYPE_CHECKING:
    import pandas as pd
    from pyarrow import RecordBatchReader
    from pyarrow import Table as ArrowTable
    from sqlglot.dialects.dialect import DialectType

    from sqlframe.base._typing import (
        ColumnOrLiteral,
        ColumnOrName,
        OutputExpressionContainer,
        PrimitiveType,
        StorageLevel,
    )
    from sqlframe.base.column import Column
    from sqlframe.base.group import _BaseGroupedData
    from sqlframe.base.session import WRITER, _BaseSession
    from sqlframe.base.types import Row, StructType

    SESSION = t.TypeVar("SESSION", bound=_BaseSession)
    GROUP_DATA = t.TypeVar("GROUP_DATA", bound=_BaseGroupedData)
else:
    WRITER = t.TypeVar("WRITER")
    SESSION = t.TypeVar("SESSION")
    GROUP_DATA = t.TypeVar("GROUP_DATA")

logger = logging.getLogger(__name__)

JOIN_HINTS = {
    "BROADCAST",
    "BROADCASTJOIN",
    "MAPJOIN",
    "MERGE",
    "SHUFFLEMERGE",
    "MERGEJOIN",
    "SHUFFLE_HASH",
    "SHUFFLE_REPLICATE_NL",
}

JOIN_TYPE_MAPPING = {
    "outer": "full_outer",
    "full": "full_outer",
    "fullouter": "full_outer",
    "left": "left_outer",
    "leftouter": "left_outer",
    "right": "right_outer",
    "rightouter": "right_outer",
    "semi": "left_semi",
    "leftsemi": "left_semi",
    "anti": "left_anti",
    "leftanti": "left_anti",
}

DF = t.TypeVar("DF", bound="BaseDataFrame")
EXPRESSION = t.TypeVar("EXPRESSION", bound=exp.Expression)


def _copy_leaving_out(node: EXPRESSION, arg_key: str) -> EXPRESSION:
    # Deep copy a shell that holds the same args minus `arg_key`. Assigning `args` directly,
    # instead of through the constructor, leaves the parents of `node`'s children unchanged.
    shell = node.__class__()
    shell.args = {key: value for key, value in node.args.items() if key != arg_key}
    shell.comments = node.comments
    shell._type = node._type
    shell._meta = node._meta
    return shell.copy()


def _copy_without_ctes(expression: EXPRESSION) -> EXPRESSION:
    """Deep copy of `expression` without its WITH clause, made without copying the clause."""
    return _copy_leaving_out(expression, "with_")


def _copy_sharing_ctes(expression: EXPRESSION) -> EXPRESSION:
    """Deep copy of `expression` whose WITH clause holds the original's CTE objects.

    A CTE is not changed after it is added to a DataFrame, so DataFrames derived from each other
    can share it. Copying every CTE on each operation makes building a chain of N operations
    quadratic in N. Only the WITH node and its list are new here: code that changes one of
    these CTEs in place must copy it first.
    """
    with_expression = expression.args.get("with_")
    if not isinstance(with_expression, exp.With):
        return expression.copy()
    shared_with = _copy_leaving_out(with_expression, "expressions")
    shared_with.args = {
        key: list(with_expression.expressions) if key == "expressions" else shared_with.args[key]
        for key in with_expression.args
    }
    copied = _copy_without_ctes(expression)
    copied.args = {
        key: shared_with if key == "with_" else copied.args[key] for key in expression.args
    }
    shared_with.parent = copied
    shared_with.arg_key = "with_"
    return copied


class OpenAIMode(enum.Enum):
    CTE_ONLY = "cte_only"
    FULL = "full"

    @property
    def is_cte_only(self) -> bool:
        return self == OpenAIMode.CTE_ONLY

    @property
    def is_full(self) -> bool:
        return self == OpenAIMode.FULL


@dataclass
class OpenAIConfig:
    mode: OpenAIMode = OpenAIMode.CTE_ONLY
    model: str = "gpt-6-luna"
    prompt_override: t.Optional[str] = None

    @classmethod
    def from_dict(cls, config: t.Dict[str, t.Any]) -> OpenAIConfig:
        config = config.copy()
        if "mode" in config:
            config["mode"] = OpenAIMode(config["mode"].lower())
        return cls(**config)

    def get_prompt(self, dialect: Dialect) -> str:
        if self.prompt_override:
            return self.prompt_override
        if self.mode.is_cte_only:
            return f"You are a backend tool that creates unique CTE alias names match what a human would write and in snake case. You respond without code blocks and only a json payload with the key being the CTE name that is being replaced and the value being the new CTE human readable name."
        return f"""
        You are a backend tool that converts correct {dialect} SQL to simplified and more human readable version.
        You respond without code block with rewritten {dialect} SQL.
        You don't change any column names in the final select because the user expects those to remain the same.
        You make unique CTE alias names match what a human would write and in snake case.
        You improve formatting with spacing and line-breaks.
        You remove redundant parenthesis and aliases.
        When remove extra quotes, make sure to keep quotes around words that could be reserved words"""


class _BaseDataFrameNaFunctions(t.Generic[DF]):
    def __init__(self, df: DF):
        self.df = df

    def drop(
        self,
        how: str = "any",
        thresh: t.Optional[int] = None,
        subset: t.Optional[t.Union[str, t.Tuple[str, ...], t.List[str]]] = None,
    ) -> DF:
        return self.df.dropna(how=how, thresh=thresh, subset=subset)

    @t.overload
    def fill(self, value: PrimitiveType, subset: t.Optional[t.List[str]] = ...) -> DF: ...

    @t.overload
    def fill(self, value: t.Dict[str, PrimitiveType]) -> DF: ...

    def fill(
        self,
        value: t.Union[PrimitiveType, t.Dict[str, PrimitiveType]],
        subset: t.Optional[t.Union[str, t.Tuple[str, ...], t.List[str]]] = None,
    ) -> DF:
        return self.df.fillna(value=value, subset=subset)

    def replace(
        self,
        to_replace: t.Union[bool, int, float, str, t.List, t.Dict],
        value: t.Optional[t.Union[bool, int, float, str, t.List]] = None,
        subset: t.Optional[t.Union[str, t.List[str]]] = None,
    ) -> DF:
        return self.df.replace(to_replace=to_replace, value=value, subset=subset)


NA = t.TypeVar("NA", bound=_BaseDataFrameNaFunctions)


class _BaseDataFrameStatFunctions(t.Generic[DF]):
    def __init__(self, df: DF):
        self.df = df

    @t.overload
    def approxQuantile(
        self,
        col: str,
        probabilities: t.Union[t.List[float], t.Tuple[float]],
        relativeError: float,
    ) -> t.List[float]: ...

    @t.overload
    def approxQuantile(
        self,
        col: t.Union[t.List[str], t.Tuple[str]],
        probabilities: t.Union[t.List[float], t.Tuple[float]],
        relativeError: float,
    ) -> t.List[t.List[float]]: ...

    def approxQuantile(
        self,
        col: t.Union[str, t.List[str], t.Tuple[str]],
        probabilities: t.Union[t.List[float], t.Tuple[float]],
        relativeError: float,
    ) -> t.Union[t.List[float], t.List[t.List[float]]]:
        return self.df.approxQuantile(col, probabilities, relativeError)

    def corr(self, col1: str, col2: str, method: str = "pearson") -> float:
        return self.df.corr(col1, col2, method)

    def cov(self, col1: str, col2: str) -> float:
        return self.df.cov(col1, col2)


STAT = t.TypeVar("STAT", bound=_BaseDataFrameStatFunctions)


class BaseDataFrame(t.Generic[SESSION, WRITER, NA, STAT, GROUP_DATA]):
    _na: t.Type[NA]
    _stat: t.Type[STAT]
    _group_data: t.Type[GROUP_DATA]
    _EXPLAIN_PREFIX = "EXPLAIN"

    def __init__(
        self,
        session: SESSION,
        expression: exp.Select,
        branch_id: t.Optional[str] = None,
        sequence_id: t.Optional[str] = None,
        join_on_uuid: t.Optional[str] = None,
        known_uuids: t.Optional[t.Set[str]] = None,
        last_op: Operation = Operation.INIT,
        pending_hints: t.Optional[t.List[exp.Expression]] = None,
        output_expression_container: t.Optional[OutputExpressionContainer] = None,
        display_name_mapping: t.Optional[t.Dict[str, str]] = None,
        **kwargs,
    ):
        self.session = session
        self.expression: exp.Select = expression
        self.branch_id = branch_id or self.session._random_branch_id
        self.sequence_id = sequence_id or self.session._random_sequence_id
        self.join_on_uuid = join_on_uuid or str(uuid4())
        self.known_uuids = known_uuids or set()
        self.known_uuids.add(self.join_on_uuid)
        self.last_op = last_op
        self.pending_hints = pending_hints or []
        self.output_expression_container = output_expression_container or exp.Select()
        self.temp_views: t.List[exp.Select] = []
        self.display_name_mapping = display_name_mapping or {}

    def __getattr__(self, column_name: str) -> Column:
        return self[column_name]

    def __getitem__(self, column_name: str) -> Column:
        from sqlframe.base.util import get_func_from_session

        col_func = get_func_from_session("col", self.session)

        column_name = f"{self.branch_id}.{column_name}"
        col = col_func(column_name)
        col.expression.meta["join_on_uuid"] = self.join_on_uuid
        return col

    def __copy__(self):
        return self.copy()

    def _validate_plan(self) -> None:
        """Let engines validate a newly constructed DataFrame without executing it."""

    def _display_(self) -> str:
        return self.__repr__()

    @property
    def _typed_columns(self) -> t.List[CatalogColumn]:
        raise NotImplementedError

    @property
    def _schema_dialect(self) -> DialectType:
        return self.session.output_dialect

    @property
    def write(self) -> WRITER:
        return self.session._writer(self)

    @property
    def latest_cte_name(self) -> str:
        if not self.expression.ctes:
            from_exp = self.expression.args["from_"]
            if from_exp.alias_or_name:
                return from_exp.alias_or_name
            table_alias = from_exp.find(exp.TableAlias)
            if not table_alias:
                raise RuntimeError(
                    f"Could not find an alias name for this expression: {self.expression}"
                )
            return table_alias.alias_or_name
        return self.expression.ctes[-1].alias

    @property
    def pending_join_hints(self):
        return [hint for hint in self.pending_hints if isinstance(hint, exp.JoinHint)]

    @property
    def pending_partition_hints(self):
        return [hint for hint in self.pending_hints if isinstance(hint, exp.Anonymous)]

    @property
    def columns(self) -> t.List[str]:
        expression_display_names = _copy_without_ctes(self.expression)
        self._set_display_names(expression_display_names)
        return expression_display_names.named_selects

    @property
    def _columns(self) -> t.List[str]:
        return self.expression.named_selects

    @property
    def na(self) -> NA:
        return self._na(self)

    @property
    def stat(self) -> STAT:
        return self._stat(self)

    @property
    def schema(self) -> StructType:
        """Returns the schema of this :class:`DataFrame` as a :class:`pyspark.sql.types.StructType`.

        .. versionadded:: 1.3.0

        .. versionchanged:: 3.4.0
            Supports Spark Connect.

        Returns
        -------
        :class:`StructType`

        Examples
        --------
        >>> df = spark.createDataFrame(
        ...     [(14, "Tom"), (23, "Alice"), (16, "Bob")], ["age", "name"])

        Retrieve the schema of the current DataFrame.

        >>> df.schema
        StructType([StructField('age', LongType(), True),
                    StructField('name', StringType(), True)])
        """
        from sqlframe.base import types

        try:
            return types.StructType(
                [
                    types.StructField(
                        self.display_name_mapping.get(c.name, c.name),
                        sqlglot_to_spark(
                            exp.DataType.build(c.dataType, dialect=self._schema_dialect)
                        ),
                    )
                    for c in self._typed_columns
                ]
            )
        except NotImplementedError as e:
            raise NotImplementedError(
                "This engine does not support schema inference likely since it does not have an active connection."
            ) from e

    @property
    def sparkSession(self) -> SESSION:
        return self.session

    def _replace_cte_names_with_hashes(
        self, expression: exp.Expr, views: t.Optional[t.Dict[str, exp.CTE]] = None
    ):
        """
        Name CTEs after their content.

        For SQL that is being imported, `views` has the CTE to read each temporary view from. The
        CTEs of such SQL keep their own name as `own_name`.
        """
        view_names = {name: cte.args["alias"].this for name, cte in (views or {}).items()}
        view_columns = {name: cte.this.named_selects for name, cte in (views or {}).items()}
        tables = expression.find_all(exp.Table, exp.Subquery, exp.UDTF) if views else []
        aliases = {table.alias_or_name for table in tables if table.alias or table.args.get("db")}
        if views:
            aliases.update(find_lambda_names(expression))

        # Dialect conversion can lift nested definitions into one WITH,
        # both during import and when exporting Spark SQL. Deduplicate
        # within each scope, but allocate names across the statement.
        assigned = {identifier.name for identifier in view_names.values()}

        def hash_cte(cte: exp.CTE) -> str:
            # The import pass assigned a distinct alias to each definition.
            # Keep that identity when identical SQL can produce different
            # values. Multiple references to one CTE still share its alias.
            if cte.args.get("own_name") and has_volatile_calls(cte.this):
                return self._create_hash_from_expression(cte)
            columns = cte.args["alias"].args.get("columns") or []
            if columns:
                return self._create_hash_from_expression(
                    exp.Tuple(
                        expressions=[
                            cte.this.copy(),
                            exp.Tuple(expressions=[c.copy() for c in columns]),
                        ]
                    )
                )
            return self._create_hash_from_expression(cte.this)

        def rename(
            node: exp.Expr,
            visible_ctes: t.Dict[str, exp.Identifier],
            qualifiers: t.Dict[str, t.Optional[exp.Identifier]],
            known_columns: t.Dict[str, t.Set[str]],
        ) -> None:
            if isinstance(node, (exp.Query, exp.DDL)):
                visible_ctes = visible_ctes.copy()
                known_columns = known_columns.copy()
                with_expression = node.args.get("with_")
                if with_expression:
                    seen_hashes: t.Dict[str, exp.Identifier] = {}
                    unique_ctes = []
                    for cte in with_expression.expressions:
                        old_name = cte.alias_or_name
                        if not with_expression.args.get("recursive"):
                            rename(cte.this, visible_ctes, qualifiers, known_columns)
                        if views is None:
                            cte_hash = hash_cte(cte)
                        else:
                            cte.set("own_name", cte.args.get("own_name") or old_name)
                            content = [cte.copy()]
                            if with_expression.args.get("recursive"):
                                # It still has the old names, so add what they stand for
                                content += [name.copy() for name in visible_ctes.values()]
                            cte_hash = self._create_hash_from_expression(
                                exp.Tuple(expressions=content)
                            )
                        hashed_name = seen_hashes.get(cte_hash)
                        if hashed_name is None:
                            old_identifier = cte.args["alias"].this
                            name = cte_hash
                            if self.session._is_duckdb:
                                name = find_new_name(assigned, name)
                                assigned.add(name)
                            hashed_name = exp.to_identifier(
                                name, quoted=old_identifier.args["quoted"]
                            )
                            seen_hashes[cte_hash] = hashed_name
                            cte.args["alias"].set("this", hashed_name.copy())
                            unique_ctes.append(cte)
                        visible_ctes[old_name] = hashed_name
                        if isinstance(cte.this, exp.Query):
                            known_columns[old_name] = set(
                                cte.alias_column_names or cte.this.named_selects
                            )
                        if with_expression.args.get("recursive"):
                            rename(cte.this, visible_ctes, qualifiers, known_columns)
                    with_expression.set("expressions", unique_ctes)

                if isinstance(node, exp.Select):
                    # Imported SQL: the name of an outer view can also be a column of an inner table
                    qualifiers = {
                        name: new_name
                        for name, new_name in qualifiers.items()
                        if views is None or new_name is None
                    }
                    sources = [node.args.get("from_"), *(node.args.get("joins") or [])]
                    pending_views: t.Dict[str, t.Tuple[exp.Table, exp.Identifier]] = {}
                    for source in sources:
                        if source is None:
                            continue
                        table = source.this
                        if isinstance(table, exp.Table):
                            old_name = table.name
                            alias = table.alias
                            if not alias and not table.db and not table.catalog:
                                hashed_name = visible_ctes.get(old_name)
                                is_view = hashed_name is view_names.get(old_name)
                                pivots = table.args.get("pivots") or []
                                if views is None or hashed_name is None:
                                    pass
                                elif not is_view or old_name in aliases:
                                    named = pivots and pivots[-1].unpivot and pivots[-1].alias
                                    columns = pivots[-1].find_all(exp.Column) if named else []
                                    # Columns and hints can still use this name. SQLGlot can't
                                    # optimize an UNPIVOT if both it and its table have an alias
                                    if not named or any(column.table for column in columns):
                                        table.set("alias", exp.TableAlias(this=table.this.copy()))
                                    hashed_name = None
                                elif pivots and pivots[-1].alias == old_name:
                                    for pivot in pivots:
                                        rename(
                                            pivot,
                                            visible_ctes,
                                            {old_name: hashed_name},
                                            known_columns,
                                        )
                                    hashed_name = None
                                elif is_view and not pivots:
                                    pending_views[old_name] = (table, hashed_name)
                                qualifiers[old_name] = hashed_name
                            else:
                                qualifiers[alias or old_name] = None
                        elif table.alias:
                            qualifiers[table.alias] = None

                    if pending_views:
                        has_pivot = node.find(exp.Pivot) is not None
                        schema_tables: t.Dict[t.Tuple[str, str], exp.Table] = {
                            (table.db, table.name): table
                            for source in sources
                            if source is not None
                            and isinstance(table := source.this, exp.Table)
                            and not table.alias
                            and table.db
                        }
                        schema_table_cols_cache: t.Dict[t.Tuple[str, str, str], t.Set[str]] = {}

                        def _physical_table_columns(tbl: exp.Table) -> t.Set[str]:
                            key = (tbl.catalog, tbl.db, tbl.name)
                            cols = schema_table_cols_cache.get(key)
                            if cols is None:
                                found = self.session.catalog._schema.find(tbl)
                                if found:
                                    cols = set(found)
                                elif self.session._has_connection:
                                    try:
                                        cols = set(self.session.catalog.get_columns(tbl))
                                    except Exception:
                                        cols = set()
                                else:
                                    cols = set()
                                schema_table_cols_cache[key] = cols
                            return cols

                        def _is_physical_table_column(
                            tables_map: t.Mapping[t.Tuple[str, str], exp.Table],
                            db_name: str,
                            tbl_name: str,
                            col_name: str,
                        ) -> bool:
                            tbl = tables_map.get((db_name, tbl_name))
                            return tbl is not None and col_name in _physical_table_columns(tbl)

                        needs_alias: t.Set[str] = set()

                        def _select_shadowed_names(select: exp.Select) -> t.Set[str]:
                            shadowed: t.Set[str] = set()
                            sub_with = select.args.get("with_")
                            sub_known = known_columns.copy()
                            if isinstance(sub_with, exp.With):
                                for cte in sub_with.expressions:
                                    cname = cte.alias_or_name
                                    if isinstance(cte.this, exp.Query):
                                        sub_known[cname] = set(
                                            cte.alias_column_names or cte.this.named_selects
                                        )
                            sub_sources = [
                                select.args.get("from_"),
                                *(select.args.get("joins") or []),
                            ]
                            for src in sub_sources:
                                if src is None:
                                    continue
                                tbl = src.this
                                if isinstance(tbl, exp.Table):
                                    shadowed.add(tbl.alias_or_name)
                                    if tbl.alias_column_names:
                                        shadowed.update(tbl.alias_column_names)
                                    elif not tbl.db and not tbl.catalog and tbl.name in sub_known:
                                        shadowed.update(sub_known[tbl.name])
                                    elif tbl.name:
                                        shadowed.update(_physical_table_columns(tbl))
                                elif isinstance(tbl, exp.Subquery):
                                    if tbl.alias:
                                        shadowed.add(tbl.alias)
                                    if tbl.alias_column_names:
                                        shadowed.update(tbl.alias_column_names)
                                    elif isinstance(tbl.this, exp.Query):
                                        shadowed.update(tbl.this.named_selects)
                            return shadowed

                        def scan_retained_views(
                            cur: exp.Expr,
                            active: t.Set[str],
                            in_subquery: bool = False,
                            cur_schema_tables: t.Mapping[
                                t.Tuple[str, str], exp.Table
                            ] = schema_tables,
                        ) -> None:
                            if not active:
                                return
                            if isinstance(cur, exp.Select) and cur is not node:
                                if (
                                    isinstance(cur.parent, exp.Subquery)
                                    and isinstance(cur.parent.parent, (exp.From, exp.Join))
                                    and not isinstance(cur.parent.parent, exp.Lateral)
                                ):
                                    return
                                active = active - _select_shadowed_names(cur)
                                if not active:
                                    return
                                in_subquery = True
                                cur_sources = [
                                    cur.args.get("from_"),
                                    *(cur.args.get("joins") or []),
                                ]
                                cur_schema_tables = {
                                    **cur_schema_tables,
                                    **{
                                        (t_.db, t_.name): t_
                                        for s_ in cur_sources
                                        if s_ is not None
                                        and isinstance(t_ := s_.this, exp.Table)
                                        and not t_.alias
                                        and t_.db
                                    },
                                }
                            if isinstance(cur, exp.Column):
                                if cur.table:
                                    view_part, col_part, *fields = cur.parts
                                    vname = view_part.name
                                    if vname in active:
                                        if col_part.is_star:
                                            if has_pivot and not in_subquery:
                                                needs_alias.add(vname)
                                        elif (
                                            col_part.name in view_columns[vname]
                                            and not (
                                                not fields
                                                and (vname, col_part.name) in cur_schema_tables
                                                and not (
                                                    isinstance(cur.parent, exp.Dot)
                                                    and cur.arg_key == "this"
                                                )
                                            )
                                            and not (
                                                fields
                                                and _is_physical_table_column(
                                                    cur_schema_tables,
                                                    vname,
                                                    col_part.name,
                                                    fields[0].name,
                                                )
                                            )
                                            and (
                                                in_subquery
                                                or (
                                                    fields
                                                    and not qualifiers.get(
                                                        col_part.name, pending_views[vname][1]
                                                    )
                                                )
                                            )
                                        ):
                                            needs_alias.add(vname)
                                elif (
                                    not in_subquery
                                    and isinstance(cur.this, exp.Identifier)
                                    and cur.name in active
                                    and cur.name not in view_columns[cur.name]
                                    and not (
                                        isinstance(cur.parent, exp.Dot) and cur.arg_key == "this"
                                    )
                                ):
                                    needs_alias.add(cur.name)
                            for key, child in cur.args.items():
                                if key == "with_" and cur is node:
                                    continue
                                if isinstance(cur, exp.Lambda) and key == "expressions":
                                    continue
                                next_active = active
                                if isinstance(cur, exp.Lambda):
                                    next_active = active - {p.name for p in cur.expressions}
                                for item in child if isinstance(child, list) else [child]:
                                    if isinstance(item, exp.Expression):
                                        scan_retained_views(
                                            item, next_active, in_subquery, cur_schema_tables
                                        )

                        scan_retained_views(node, set(pending_views))
                        for vname in needs_alias:
                            view_table, _ = pending_views[vname]
                            view_table.set("alias", exp.TableAlias(this=view_table.this.copy()))
                            qualifiers[vname] = None

                for key, child in node.args.items():
                    # An INSERT or CREATE writes to the table in `this`
                    if key != "with_" and not (key == "this" and isinstance(node, exp.DDL)):
                        for item in child if isinstance(child, list) else [child]:
                            if isinstance(item, exp.Expression):
                                rename(item, visible_ctes, qualifiers, known_columns)
                return

            if isinstance(node, exp.Table) and not node.db and not node.catalog:
                # Hints have the aliases of tables
                is_alias = views is not None and isinstance(node.parent, exp.JoinHint)
                hashed_name = (qualifiers if is_alias else visible_ctes).get(node.name)
                if hashed_name is not None:
                    node.set("this", hashed_name.copy())
            elif isinstance(node, exp.Column) and node.table and views is not None:
                view, column, *fields = node.parts
                hashed_name = qualifiers.get(view.name)
                if hashed_name is not None and column.is_star:
                    select = node.parent_select
                    # Next to a pivot, Spark and DuckDB don't agree on the columns of `a.*`
                    if select and not select.find(exp.Pivot):
                        node.set("table", hashed_name.copy())
                # `a.b.c` can also be in the column `a`, or in the table `b` of the database `a`
                elif (
                    hashed_name is not None
                    and column.name in view_columns[view.name]
                    and (not fields or qualifiers.get(column.name, hashed_name))
                ):
                    column = exp.column(column, table=hashed_name)
                    node.replace(exp.Dot.build([column, *fields]) if fields else column)
            elif isinstance(node, exp.Column) and node.table:
                hashed_name = qualifiers.get(node.table)
                if hashed_name is not None:
                    node.set("table", hashed_name.copy())

            for child in node.iter_expressions():
                rename(child, visible_ctes, qualifiers, known_columns)

        rename(expression, view_names, {}, {k: set(v) for k, v in view_columns.items()})

        return expression

    def _create_cte_from_expression(
        self,
        expression: exp.Expression,
        branch_id: str,
        sequence_id: str,
        name: t.Optional[str] = None,
        **kwargs,
    ) -> t.Tuple[exp.CTE, str]:
        name = name or self._create_hash_from_expression(expression)
        expression_to_cte = _copy_without_ctes(expression)
        cte = exp.Select().with_(name, as_=expression_to_cte, **kwargs).ctes[0]
        cte.set("branch_id", branch_id)
        cte.set("sequence_id", sequence_id)
        return cte, name

    def _ensure_list_of_columns(
        self, cols: t.Optional[t.Union[ColumnOrLiteral, t.Collection[ColumnOrLiteral]]]
    ) -> t.List[Column]:
        from sqlframe.base.column import Column

        return Column.ensure_cols(ensure_list(cols))  # type: ignore

    def _ensure_and_normalize_cols(
        self,
        cols,
        expression: t.Optional[exp.Select] = None,
        skip_star_expansion: bool = False,
        remove_identifier_if_possible: bool = True,
    ) -> t.List[Column]:
        from sqlframe.base.normalize import normalize

        cols = self._ensure_list_of_columns(cols)
        normalize(
            self.session,
            expression or self.expression,
            cols,
            remove_identifier_if_possible=remove_identifier_if_possible,
        )
        if not skip_star_expansion:
            cols = list(flatten([self._expand_star(col) for col in cols]))
        self._resolve_ambiguous_columns(cols)
        return cols

    def _ensure_and_normalize_col(self, col):
        from sqlframe.base.column import Column
        from sqlframe.base.normalize import normalize

        col = Column.ensure_col(col)
        normalize(self.session, self.expression, [col])
        self._resolve_ambiguous_columns(col)
        return col

    def _convert_leaf_to_cte(
        self, sequence_id: t.Optional[str] = None, name: t.Optional[str] = None
    ) -> Self:
        df = self._resolve_pending_hints()
        sequence_id = sequence_id or df.sequence_id
        expression = _copy_sharing_ctes(df.expression)
        # When wrapping a join expression into a CTE, collect the sequence_ids of CTEs
        # in the FROM clause so we can propagate alias mappings to the wrapper CTE.
        has_joins = bool(expression.args.get("joins"))
        from_sequence_ids: t.Set[str] = set()
        if has_joins:
            from_table_names = {
                table.alias_or_name for table in get_tables_from_expression_with_join(expression)
            }
            from_sequence_ids = {
                cte.args["sequence_id"]
                for cte in expression.ctes
                if cte.alias_or_name in from_table_names and "sequence_id" in cte.args
            }
        cte_expression, cte_name = df._create_cte_from_expression(
            expression=expression, branch_id=self.branch_id, sequence_id=sequence_id, name=name
        )
        new_expression = df._add_ctes_to_expression(
            exp.Select(), expression.ctes + [cte_expression]
        )
        if expression.args.get("with_") and expression.args["with_"].args.get("recursive"):
            new_expression.args["with_"].set("recursive", True)
        sel_columns = df._get_outer_select_columns(cte_expression)
        new_expression = new_expression.from_(cte_name, copy=False).select(
            *[x.expression for x in sel_columns], copy=False
        )
        # Propagate alias mappings: alias names that pointed to inner FROM-clause CTEs
        # should also point to the wrapper CTE so they resolve correctly in subsequent operations.
        # Only needed when wrapping a join expression, as that's when alias names reference
        # multiple CTEs that get folded into the wrapper.
        if from_sequence_ids:
            for seq_ids in df.session.name_to_sequence_id_mapping.values():
                if any(sid in from_sequence_ids for sid in seq_ids) and sequence_id not in seq_ids:
                    seq_ids.append(sequence_id)
        return df.copy(expression=new_expression, sequence_id=sequence_id)

    def _resolve_pending_hints(self) -> Self:
        df = self.copy()
        if not self.pending_hints:
            return df
        expression = df.expression
        hint_expression = expression.args.get("hint") or exp.Hint(expressions=[])
        for hint in df.pending_partition_hints:
            hint_expression.append("expressions", hint)
            df.pending_hints.remove(hint)

        join_aliases = {
            join_table.alias_or_name
            for join_table in get_tables_from_expression_with_join(expression)
        }
        if join_aliases:
            for hint in df.pending_join_hints:
                for sequence_id_expression in hint.expressions:
                    sequence_id_or_name = sequence_id_expression.alias_or_name
                    sequence_ids_to_match = [sequence_id_or_name]
                    if sequence_id_or_name in df.session.name_to_sequence_id_mapping:
                        sequence_ids_to_match = df.session.name_to_sequence_id_mapping[
                            sequence_id_or_name
                        ]
                    matching_ctes = [
                        cte
                        for cte in reversed(expression.ctes)
                        if cte.args["sequence_id"] in sequence_ids_to_match
                    ]
                    for matching_cte in matching_ctes:
                        if matching_cte.alias_or_name in join_aliases:
                            sequence_id_expression.set(
                                "this", matching_cte.args["alias"].this.copy()
                            )
                            df.pending_hints.remove(hint)
                            break
                hint_expression.append("expressions", hint)
        if hint_expression.expressions:
            expression.set("hint", hint_expression)
        return df

    def _hint(self, hint_name: str, args: t.List[Column]) -> Self:
        hint_name = hint_name.upper()
        hint_expression = (
            exp.JoinHint(
                this=hint_name,
                expressions=[exp.to_table(parameter.alias_or_name) for parameter in args],
            )
            if hint_name in JOIN_HINTS
            else exp.Anonymous(
                this=hint_name, expressions=[parameter.expression for parameter in args]
            )
        )
        new_df = self.copy()
        new_df.pending_hints.append(hint_expression)
        return new_df

    def _set_operation(self, klass: t.Callable, other: Self, distinct: bool) -> Self:
        other_df = other._convert_leaf_to_cte()
        base_expression = self.expression.copy()
        base_expression = self._add_ctes_to_expression(base_expression, other_df.expression.ctes)
        all_ctes = base_expression.ctes
        other_df.expression.set("with_", None)
        base_expression.set("with_", None)
        operation = klass(this=base_expression, distinct=distinct, expression=other_df.expression)
        operation.set("with_", exp.With(expressions=all_ctes))
        return self.copy(expression=operation)._convert_leaf_to_cte()

    def _cache(self, storage_level: str) -> Self:
        df = self._convert_leaf_to_cte()
        df.expression.ctes[-1].set("cache_storage_level", storage_level)
        return df

    def _add_ctes_to_expression(self, expression: exp.Select, ctes: t.List[exp.CTE]) -> exp.Select:
        expression = _copy_sharing_ctes(expression)
        with_expression = expression.args.get("with_")
        if with_expression:
            existing_ctes = with_expression.expressions
            existing_cte_names = {x.alias_or_name for x in existing_ctes}
            replaced_cte_names = {}
            for index, cte in enumerate(ctes):
                if replaced_cte_names:
                    cte = cte.transform(replace_id_value, replaced_cte_names)
                if cte.alias_or_name in existing_cte_names:
                    existing_cte = next(
                        c for c in existing_ctes if c.alias_or_name == cte.alias_or_name
                    )
                    if self._create_hash_from_expression(
                        existing_cte.this
                    ) == self._create_hash_from_expression(cte.this) and existing_cte.args.get(
                        "sequence_id"
                    ) == cte.args.get("sequence_id"):
                        # Same content and same origin: this is a common ancestor CTE shared by
                        # both branches — reuse the existing one instead of creating a duplicate.
                        continue
                    if cte is ctes[index]:
                        # Other DataFrames may share this CTE, so rename a copy. The copy goes
                        # back into `ctes` so callers that read it afterwards see the new name.
                        cte = cte.copy()
                        ctes[index] = cte
                    random_filter = exp.Literal.string(uuid.uuid4().hex)
                    # Add unique where filter to ensure that the hash of the CTE is unique
                    cte.set(
                        "this",
                        cte.this.where(
                            exp.EQ(
                                this=random_filter,
                                expression=random_filter,
                            )
                        ),
                    )
                    new_cte_alias = self._create_hash_from_expression(cte.this)
                    replaced_cte_names[cte.args["alias"].this] = maybe_parse(
                        new_cte_alias, dialect=self.session.input_dialect, into=exp.Identifier
                    )
                    cte.set(
                        "alias",
                        maybe_parse(
                            new_cte_alias, dialect=self.session.input_dialect, into=exp.TableAlias
                        ),
                    )
                    existing_cte_names.add(new_cte_alias)
                existing_ctes.append(cte)
        else:
            existing_ctes = ctes
        expression.set("with_", exp.With(expressions=existing_ctes))
        return expression

    @classmethod
    def _get_outer_select_columns(cls, item: exp.Expression) -> t.List[Column]:
        from sqlframe.base.session import _BaseSession

        col = get_func_from_session("col", _BaseSession())

        outer_select = item.find(exp.Select)
        if outer_select:
            return [
                col(quote_preserving_alias_or_name(alias))
                for expression in outer_select.expressions
                for alias in (
                    expression.aliases if isinstance(expression, exp.Aliases) else [expression]
                )
            ]
        return []

    def _create_hash_from_expression(self, expression: exp.Expression) -> str:
        from sqlframe.base.session import _BaseSession

        sql = expression.sql(dialect=_BaseSession().input_dialect)
        truncates = [cast.args.get("truncates") for cast in expression.find_all(exp.Cast)]
        if any(value is not None for value in truncates):
            sql = f"{sql}\0{truncates!r}"
        bracket_offsets = tuple(
            bracket.args.get("offset") or 0 for bracket in expression.find_all(exp.Bracket)
        )
        if any(bracket_offsets):
            sql = f"{sql}\0{bracket_offsets!r}"
        spark_pivots = tuple(
            bool(pivot.args.get("spark_pivot")) for pivot in expression.find_all(exp.Pivot)
        )
        if any(spark_pivots):
            sql = f"{sql}\0spark_pivots={spark_pivots!r}"
        value = sql.encode("utf-8")
        hash = f"t{zlib.crc32(value)}"[:9]
        return self.session._normalize_string(hash)

    def _get_select_expressions(
        self,
    ) -> t.List[t.Tuple[t.Union[t.Type[exp.Cache], OutputExpressionContainer], exp.Select]]:
        select_expressions: t.List[
            t.Tuple[t.Union[t.Type[exp.Cache], OutputExpressionContainer], exp.Select]
        ] = []
        with_expression = self.expression.args.get("with_")
        recursive = bool(with_expression and with_expression.args.get("recursive"))
        main_select_ctes: t.List[exp.CTE] = []
        for cte in self.expression.ctes:
            cache_storage_level = cte.args.get("cache_storage_level")
            if cache_storage_level:
                select_expression = cte.this.copy()
                select_expression.set(
                    "with_", exp.With(expressions=copy(main_select_ctes), recursive=recursive)
                )
                select_expression.set("cte_alias_name", cte.alias_or_name)
                select_expression.set("cache_storage_level", cache_storage_level)
                select_expressions.append((exp.Cache, select_expression))
            else:
                main_select_ctes.append(cte)
        main_select = self.expression.copy()
        if any(column.args.get("has_all_columns") for column in main_select.expressions):
            # Only later steps need the names of the columns next to this star
            main_select.set("expressions", [exp.Star()])
        if main_select_ctes:
            main_select.set("with_", exp.With(expressions=main_select_ctes, recursive=recursive))
        expression_select_pair = (type(self.output_expression_container), main_select)
        select_expressions.append(expression_select_pair)  # type: ignore
        return select_expressions

    def _expand_star(self, col: Column) -> t.List[Column]:
        from sqlframe.base.column import Column

        if isinstance(col.column_expression, exp.Star):
            return self._get_outer_select_columns(self.expression)
        elif (
            isinstance(col.column_expression, exp.Column)
            and isinstance(col.column_expression.this, exp.Star)
            and col.column_expression.args.get("table")
        ):
            for cte in self.expression.ctes:
                if cte.alias_or_name == col.column_expression.args["table"].this:
                    return [
                        Column.ensure_col(exp.column(x.column_alias_or_name, cte.alias_or_name))
                        for x in self._get_outer_select_columns(cte)
                    ]
            raise ValueError(
                f"Could not find table to expand star: {col.column_expression.args['table']}"
            )
        return [col]

    def _update_display_name_mapping(
        self, normalized_columns: t.List[Column], user_input: t.Iterable[ColumnOrName]
    ) -> None:
        from sqlframe.base.column import Column

        normalized_aliases = [x.alias_or_name for x in normalized_columns]
        user_display_names = [
            x.expression.meta.get("display_name") if isinstance(x, Column) else x
            for x in user_input
        ]
        zipped = {
            k: v
            for k, v in dict(zip(normalized_aliases, user_display_names)).items()
            if v is not None
        }
        self.display_name_mapping.update(zipped)
        for column in normalized_columns:
            if isinstance(column.expression, exp.Aliases):
                display_names = column.expression.meta.get("display_names", [])
                self.display_name_mapping.update(
                    (alias.name, display_name)
                    for alias, display_name in zip(column.expression.aliases, display_names)
                )

    def _set_display_names(self, select_expression: exp.Select) -> None:
        for index, column in enumerate(select_expression.expressions):
            if isinstance(column, exp.Aliases):
                for alias in column.aliases:
                    if alias.name in self.display_name_mapping:
                        alias.set("this", self.display_name_mapping[alias.name])
                        alias.set("quoted", True)
                        alias._meta = {"case_sensitive": True, **(alias._meta or {})}
                continue
            column_name = quote_preserving_alias_or_name(column)
            if column_name in self.display_name_mapping:
                display_name_identifier = exp.to_identifier(
                    self.display_name_mapping[column_name], quoted=True
                )
                display_name_identifier._meta = {"case_sensitive": True, **(column._meta or {})}
                select_expression.set(
                    "expressions",
                    exp.alias_(column.unalias(), display_name_identifier, quoted=True),
                    index=index,
                )

    def _get_expressions(
        self,
        optimize: bool = False,
        openai_config: t.Optional[OpenAIConfig] = None,
        quote_identifiers: bool = True,
    ) -> t.List[exp.Expr]:
        df = self._resolve_pending_hints()
        select_expressions = df._get_select_expressions()
        output_expressions: t.List[exp.Expr] = []
        replacement_mapping: t.Dict[exp.Identifier, exp.Identifier] = {}
        for expression_type, select_expression in select_expressions:
            select_expression = select_expression.transform(
                replace_id_value, replacement_mapping
            ).assert_is(exp.Select)
            self._set_display_names(select_expression)
            is_optimized = False
            if optimize:
                optimized = self.session._optimize(
                    select_expression, quote_identifiers=quote_identifiers
                )
                # Some queries only work without the optimizer
                is_optimized = optimized is not select_expression
                select_expression = t.cast(exp.Select, optimized)
            elif openai_config:
                qualify(
                    select_expression,
                    dialect=self.session.input_dialect,
                    schema=self.session._get_schema(select_expression),
                )
                # SQLGlot <30.21 needs the schema; newer versions rely on the prior qualify
                pushdown_kwargs: t.Dict[str, t.Any] = {}
                if "schema" in inspect.signature(pushdown_projections).parameters:
                    pushdown_kwargs["schema"] = self.session._get_schema(select_expression)
                pushdown_projections(select_expression, **pushdown_kwargs)

            if select_expression.find(exp.BitwiseNot):
                parenthesize_bitwise_not(select_expression)

            if select_expression.find(exp.Bracket) or select_expression.find(exp.DPipe):
                # Bracket generation needs container types to distinguish map keys
                # from array positions, even when query optimization is disabled.
                # Array DPipe also needs ARRAY types so dialects like Trino do not
                # coerce array `||` to VARCHAR CONCAT.
                typed_expression = select_expression.copy()
                # Adding projection aliases can change traversal order.
                bracket_pairs = list(
                    zip(
                        select_expression.find_all(exp.Bracket),
                        typed_expression.find_all(exp.Bracket),
                    )
                )
                dpipe_pairs = list(
                    zip(
                        select_expression.find_all(exp.DPipe),
                        typed_expression.find_all(exp.DPipe),
                    )
                )
                if not is_optimized:
                    qualify(
                        typed_expression,
                        dialect=self.session.input_dialect,
                        schema=self.session._get_schema(select_expression),
                        expand_alias_refs=False,
                        expand_stars=False,
                        validate_qualify_columns=False,
                        quote_identifiers=False,
                        identify=False,
                    )
                ContainerTypeAnnotator(schema=self.session._get_schema(select_expression)).annotate(
                    typed_expression
                )
                # Keep index expressions and the original query structure unchanged.
                for bracket, typed_bracket in bracket_pairs:
                    container_type = typed_bracket.this.type
                    if isinstance(
                        bracket.this,
                        (
                            exp.Binary,
                            exp.Between,
                            exp.In,
                            exp.Exists,
                            exp.Not,
                            exp.BitwiseNot,
                            exp.Case,
                            exp.Cast,
                        ),
                    ):
                        bracket.set("this", exp.Paren(this=bracket.this))
                    bracket.this.type = container_type
                for dpipe, typed_dpipe in dpipe_pairs:
                    if typed_dpipe.type and typed_dpipe.type.is_type(exp.DataType.Type.ARRAY):
                        dpipe.set("safe", False)

            select_expression = df._replace_cte_names_with_hashes(select_expression)

            expression: exp.Expression
            if expression_type == exp.Cache:
                cache_table_name = df._create_hash_from_expression(select_expression)
                cache_table = exp.to_table(cache_table_name)
                original_alias_name = select_expression.args["cte_alias_name"]

                replacement_mapping[exp.to_identifier(original_alias_name)] = exp.to_identifier(
                    cache_table_name
                )
                self.session.catalog.add_table(
                    cache_table_name,
                    {
                        quote_preserving_alias_or_name(expression): expression.type.sql(
                            dialect=self.session.input_dialect
                        )
                        if expression.type
                        else "UNKNOWN"
                        for expression in select_expression.expressions
                    },
                )

                cache_storage_level = select_expression.args["cache_storage_level"]
                options = [
                    exp.Literal.string("storageLevel"),
                    exp.Literal.string(cache_storage_level),
                ]
                expression = exp.Cache(
                    this=cache_table, expression=select_expression, lazy=True, options=options
                )

                # We will drop the "view" if it exists before running the cache table
                output_expressions.append(build_drop(cache_table, kind="VIEW", exists=True))
            elif expression_type == exp.Create:
                expression = df.output_expression_container.copy()
                expression.set("expression", select_expression)
            elif expression_type == exp.Insert:
                expression = df.output_expression_container.copy()
                select_without_ctes = select_expression.copy()
                select_without_ctes.set("with_", None)
                expression.set("expression", select_without_ctes)

                if select_expression.ctes:
                    expression.set("with_", exp.With(expressions=select_expression.ctes))
            elif expression_type == exp.Select:
                expression = select_expression
            else:
                raise ValueError(f"Invalid expression type: {expression_type}")

            output_expressions.append(expression)
        return output_expressions

    @t.overload
    def sql(
        self,
        dialect: DialectType = ...,
        optimize: bool = ...,
        pretty: bool = ...,
        quote_identifiers: bool = ...,
        *,
        as_list: t.Literal[False] = False,
        **kwargs: t.Any,
    ) -> str: ...

    @t.overload
    def sql(
        self,
        dialect: DialectType = ...,
        optimize: bool = ...,
        pretty: bool = ...,
        quote_identifiers: bool = ...,
        *,
        as_list: t.Literal[True],
        **kwargs: t.Any,
    ) -> t.List[str]: ...

    def sql(
        self,
        dialect: DialectType = None,
        optimize: bool = True,
        pretty: bool = True,
        quote_identifiers: bool = True,
        openai_config: t.Optional[t.Union[t.Dict[str, t.Any], OpenAIConfig]] = None,
        as_list: bool = False,
        **kwargs,
    ) -> t.Union[str, t.List[str]]:
        dialect = Dialect.get_or_raise(dialect) if dialect else self.session.output_dialect
        if not openai_config:
            openai_config = None
        elif isinstance(openai_config, dict):
            openai_config = OpenAIConfig.from_dict(t.cast(t.Dict[str, t.Any], openai_config))
        results = []
        for expression in self._get_expressions(
            optimize=optimize, openai_config=openai_config, quote_identifiers=quote_identifiers
        ):
            sql = self.session._to_sql(
                expression,
                dialect=dialect,
                pretty=pretty,
                quote_identifiers=quote_identifiers,
                **kwargs,
            )
            if openai_config:
                verify_openai_installed()
                from openai import OpenAI

                client = OpenAI()
                chat_completed = client.chat.completions.create(
                    messages=[
                        {
                            "role": "system",
                            "content": openai_config.get_prompt(dialect),
                        },
                        {
                            "role": "user",
                            "content": sql,
                        },
                    ],
                    model=openai_config.model,
                )
                assert chat_completed.choices[0].message.content is not None
                if openai_config.mode.is_cte_only:
                    cte_replacement_mapping = json.loads(chat_completed.choices[0].message.content)
                    for old_name, new_name in cte_replacement_mapping.items():
                        sql = sql.replace(old_name, new_name)
                else:
                    sql = chat_completed.choices[0].message.content
            results.append(sql)

        if as_list:
            return results
        return ";\n".join(results)

    def copy(self, **kwargs) -> Self:
        kwargs["join_on_uuid"] = str(uuid4())
        attributes = {}
        for key, value in vars(self).items():
            if key in kwargs:
                continue
            if key == "expression":
                attributes[key] = _copy_sharing_ctes(value)
            else:
                attributes[key] = value.copy() if hasattr(value, "copy") else copy(value)
        return self.__class__(**attributes, **kwargs)

    def _resolve_ambiguous_columns(self, columns: t.Union[Column, t.List[Column]]) -> None:
        if "joins" not in self.expression.args:
            return

        from sqlframe.base.column import Column

        col_list: t.List[Column] = t.cast(t.List[Column], ensure_list(columns))
        ambiguous_cols: t.List[exp.Column] = list(
            flatten(
                [
                    sub_col
                    for col in col_list
                    for sub_col in col.expression.find_all(exp.Column)
                    if not sub_col.table
                ]
            )
        )
        if ambiguous_cols:
            join_table_identifiers = [
                x.this for x in get_tables_from_expression_with_join(self.expression)
            ]
            cte_names_in_join = [x.this for x in join_table_identifiers]
            # If we have columns that resolve to multiple CTE expressions then we want to use each CTE left-to-right
            # (or right to left if a right join) and therefore we allow multiple columns with the same
            # name in the result. This matches the behavior of Spark.
            resolved_column_position: t.Dict[exp.Column, int] = {
                col.copy(): -1 for col in ambiguous_cols
            }
            cte_lookup = {cte.alias_or_name: cte for cte in self.expression.ctes}
            for ambiguous_col in ambiguous_cols:
                # Use FROM clause table order (left-to-right for normal joins,
                # right-to-left for RIGHT joins) instead of CTE list order. This is
                # semantically correct and avoids misresolution when a shared ancestor
                # CTE sits earlier in the CTE list than the actual join tables.
                join_side = self.expression.args["joins"][0].args.get("side", "")
                ordered_join_cte_names = (
                    list(reversed(cte_names_in_join)) if join_side == "right" else cte_names_in_join
                )
                ctes_with_column = [
                    cte_lookup[name]
                    for name in ordered_join_cte_names
                    if name in cte_lookup
                    and (
                        ambiguous_col.alias_or_name in cte_lookup[name].this.named_selects
                        or any(
                            isinstance(sel, exp.Star) for sel in cte_lookup[name].this.expressions
                        )
                    )
                ]
                # Check if there is a CTE with this column that we haven't used before. If so, use it. Otherwise,
                # use the same CTE we used before
                cte = seq_get(ctes_with_column, resolved_column_position[ambiguous_col] + 1)
                if cte:
                    resolved_column_position[ambiguous_col] += 1
                else:
                    cte = seq_get(ctes_with_column, resolved_column_position[ambiguous_col])
                if cte:
                    ambiguous_col.set("table", exp.to_identifier(cte.alias_or_name))

    @operation(Operation.SELECT)
    def select(self, *cols, **kwargs) -> Self:
        from sqlframe.base.column import Column

        if not cols:
            return self

        if isinstance(cols[0], list):
            cols = cols[0]
        if self.session._is_duckdb:
            cols = [
                col.alias("pos", "col")
                if isinstance(col, Column) and isinstance(col.expression, exp.Posexplode)
                else col
                for col in cols
            ]
        columns = self._ensure_and_normalize_cols(cols)
        if "skip_update_display_name_mapping" not in kwargs:
            unexpanded_columns = self._ensure_and_normalize_cols(cols, skip_star_expansion=True)
            user_cols = list(cols)
            star_columns = []
            for index, user_col in enumerate(cols):
                if "*" in (user_col if isinstance(user_col, str) else user_col.alias_or_name):
                    star_columns.append(index)
            for index in star_columns:
                unexpanded_columns.pop(index)
                user_cols.pop(index)
            self._update_display_name_mapping(unexpanded_columns, user_cols)
        kwargs["append"] = kwargs.get("append", False)
        # If an expression is `CAST(x AS DATETYPE)` then we want to alias so that `x` is the result column name
        columns = [
            col.alias(col.expression.alias_or_name)
            if isinstance(col.expression, exp.Cast) and col.expression.alias_or_name
            else col
            for col in columns
        ]
        expression = _copy_sharing_ctes(self.expression).select(
            *[x.expression for x in columns], copy=False, **kwargs
        )
        return self.copy(expression=expression, **kwargs)

    @operation(Operation.NO_OP)
    def alias(self, name: str, **kwargs) -> Self:
        from sqlframe.base.column import Column

        new_sequence_id = self.session._random_sequence_id
        df = self.copy()
        for join_hint in df.pending_join_hints:
            for expression in join_hint.expressions:
                if expression.alias_or_name == self.sequence_id:
                    expression.set("this", Column.ensure_col(new_sequence_id).expression)
        df.session._add_alias_to_mapping(name, new_sequence_id)
        return df._convert_leaf_to_cte(sequence_id=new_sequence_id)

    @operation(Operation.WHERE)
    def where(self, column: t.Union[Column, str, bool], **kwargs) -> Self:
        if isinstance(column, str):
            col = self._ensure_and_normalize_col(
                sqlglot.parse_one(column, dialect=self.session.input_dialect)
            )
        else:
            col = self._ensure_and_normalize_col(column)
        if isinstance(col.expression, exp.Alias):
            col.expression = col.expression.this
        expression = _copy_sharing_ctes(self.expression).where(col.expression.copy(), copy=False)
        return self.copy(expression=expression)

    filter = where

    @operation(Operation.GROUP_BY)
    def groupBy(self, *cols, **kwargs) -> GROUP_DATA:
        if cols and isinstance(cols[0], list):
            cols = cols[0]

        # Special handling for groupBy operations with column aliases
        # `_ensure_and_normalize_cols` sets CTE aliases that may not exist in the final context.
        columns = self._ensure_and_normalize_cols(cols)

        # Post-process the columns to fix any issues with CTE aliases
        from sqlframe.base.normalize import (
            _extract_column_name,
            is_column_unambiguously_available,
        )

        processed_columns: t.List[Column] = []

        for col in columns:
            # Check if this column has a table qualifier that might be problematic
            if col.column_expression.args.get("table"):
                # Check if the column is unambiguously available without the qualifier
                column_name = _extract_column_name(this) if (this := col.expression.this) else None
                if column_name and is_column_unambiguously_available(self.expression, column_name):
                    # Remove the table qualifier if the column is unambiguous
                    col.column_expression.set("table", None)
            processed_columns.append(col)

        return self._group_data(self, processed_columns, self.last_op)

    groupby = groupBy

    @operation(Operation.SELECT)
    def agg(self, *exprs, **kwargs) -> Self:
        cols = self._ensure_and_normalize_cols(exprs)
        self._update_display_name_mapping(cols, exprs)
        return self.groupBy().agg(*cols)

    @operation(Operation.FROM)
    def crossJoin(self, other: DF) -> Self:
        """Returns the cartesian product with another :class:`DataFrame`.

        .. versionadded:: 2.1.0

        .. versionchanged:: 3.4.0
            Supports Spark Connect.

        Parameters
        ----------
        other : :class:`DataFrame`
            Right side of the cartesian product.

        Returns
        -------
        :class:`DataFrame`
            Joined DataFrame.

        Examples
        --------
        >>> from pyspark.sql import Row
        >>> df = spark.createDataFrame(
        ...     [(14, "Tom"), (23, "Alice"), (16, "Bob")], ["age", "name"])
        >>> df2 = spark.createDataFrame(
        ...     [Row(height=80, name="Tom"), Row(height=85, name="Bob")])
        >>> df.crossJoin(df2.select("height")).select("age", "name", "height").show()
        +---+-----+------+
        |age| name|height|
        +---+-----+------+
        | 14|  Tom|    80|
        | 14|  Tom|    85|
        | 23|Alice|    80|
        | 23|Alice|    85|
        | 16|  Bob|    80|
        | 16|  Bob|    85|
        +---+-----+------+
        """
        return self.join.__wrapped__(self, other, how="cross")  # type: ignore

    def _handle_self_join(self, other_df: DF, join_columns: t.List[Column]):
        # If the two dataframes being joined come from the same branch, we then check if they have any columns that
        # were created using the "branch_id" (df["column_name"]). If so, we know that we need to differentiate
        # the two columns since they would end up with the same table name. We do this by checking for the unique
        # uuids in the other df and finding columns that have metadata on them that match the uuids. If so, we know
        # it comes from the other df and we change the table name to the other df's table name.
        # See `test_self_join` for an example of this.
        if self.branch_id == other_df.branch_id:
            other_df_unique_uuids = other_df.known_uuids - self.known_uuids
            for col in join_columns:
                for col_expr in col.expression.find_all(exp.Column):
                    if (
                        "join_on_uuid" in col_expr.meta
                        and col_expr.meta["join_on_uuid"] in other_df_unique_uuids
                    ):
                        col_expr.set("table", exp.to_identifier(other_df.latest_cte_name))

    @staticmethod
    def _handle_join_column_names_only(
        join_columns: t.List[Column],
        join_expression: exp.Select,
        other_df: DF,
        table_names: t.List[str],
    ):
        potential_ctes = [
            cte
            for cte in join_expression.ctes
            if cte.alias_or_name in table_names and cte.alias_or_name != other_df.latest_cte_name
        ]
        # Determine the table to reference for the left side of the join by checking each of the left side
        # tables and see if they have the column being referenced.
        join_column_pairs = []
        for join_column in join_columns:
            num_matching_ctes = 0
            for cte in potential_ctes:
                if join_column.alias_or_name in cte.this.named_selects or any(
                    isinstance(sel, exp.Star) for sel in cte.this.expressions
                ):
                    left_column = join_column.copy().set_table_name(cte.alias_or_name)
                    right_column = join_column.copy().set_table_name(other_df.latest_cte_name)
                    join_column_pairs.append((left_column, right_column))
                    num_matching_ctes += 1
                    # We only want to match one table to the column and that should be matched left -> right
                    # so we break after the first match
                    break
            if num_matching_ctes == 0:
                raise ValueError(
                    f"Column `{join_column.alias_or_name}` does not exist in any of the tables."
                )
        join_clause = functools.reduce(
            lambda x, y: x & y,
            [left_column == right_column for left_column, right_column in join_column_pairs],
        )
        return join_column_pairs, join_clause

    def _normalize_join_clause(
        self,
        join_columns: t.List[Column],
        join_expression: t.Optional[exp.Select],
        *,
        remove_identifier_if_possible: bool = True,
    ) -> Column:
        join_columns = self._ensure_and_normalize_cols(
            join_columns,
            join_expression,
            remove_identifier_if_possible=remove_identifier_if_possible,
        )
        if len(join_columns) > 1:
            join_columns = [functools.reduce(lambda x, y: x & y, join_columns)]
        join_clause = join_columns[0]
        return join_clause

    @operation(Operation.FROM)
    def join(
        self,
        other: Self,
        on: t.Optional[t.Union[str, t.List[str], Column, t.List[Column]]] = None,
        how: str = "inner",
        **kwargs,
    ) -> Self:
        from sqlframe.base.functions import coalesce

        if (on is None) and ("cross" not in how):
            logger.warning("Got no value for on. This appears to change the join to a cross join.")
            how = "cross"
        if (on is not None) and ("cross" in how):
            # Not a lot of doc, but Spark handles cross with predicate as an inner join
            # https://learn.microsoft.com/en-us/dotnet/api/microsoft.spark.sql.dataframe.join
            logger.warning("Got cross join with an 'on' value. This will result in an inner join.")
            how = "inner"

        other_df = other._convert_leaf_to_cte()
        join_expression = self._add_ctes_to_expression(self.expression, other_df.expression.ctes)
        # Read after the call: a renamed leaf CTE is a new object in `other_df`'s CTE list.
        other_leaf_cte = other_df.expression.ctes[-1]
        # We will determine actual "join on" expression later so we don't provide it at first
        join_type = JOIN_TYPE_MAPPING.get(how, how).replace("_", " ")
        # Find the right table: if other's leaf CTE was reused (skipped as duplicate),
        # it already exists in join_expression under its original name. Otherwise the
        # newly added (possibly renamed) CTE is at the end of the list.
        other_leaf_name = other_leaf_cte.alias_or_name
        other_leaf_seq_id = other_leaf_cte.args.get("sequence_id")
        effective_join_alias = next(
            (
                c.alias_or_name
                for c in join_expression.ctes
                if c.alias_or_name == other_leaf_name
                and c.args.get("sequence_id") == other_leaf_seq_id
            ),
            join_expression.ctes[-1].alias,
        )
        join_expression = join_expression.join(effective_join_alias, join_type=join_type)
        self_columns = self._get_outer_select_columns(join_expression)
        other_columns = self._get_outer_select_columns(other_df.expression)
        join_columns = self._ensure_and_normalize_cols(on)
        self._handle_self_join(other_df, join_columns)

        # Determines the join clause and select columns to be used passed on what type of columns were provided for
        # the join. The columns returned changes based on how the on expression is provided.
        select_columns = (
            self_columns
            if join_type in ["left anti", "left semi"]
            else self_columns + other_columns
        )
        if join_type != "cross":
            if isinstance(join_columns[0].expression, exp.Column):
                """
                Unique characteristics of join on column names only:
                * The column names are put at the front of the select list
                * The column names are deduplicated across the entire select list and only the column names (other dups are allowed)
                """
                table_names = [
                    table.alias_or_name
                    for table in get_tables_from_expression_with_join(join_expression)
                ]

                join_column_pairs, join_clause = self._handle_join_column_names_only(
                    join_columns, join_expression, other_df, table_names
                )
                join_column_names = [
                    coalesce(
                        left_col.sql(dialect=self.session.input_dialect),
                        right_col.sql(dialect=self.session.input_dialect),
                    ).alias(left_col.alias_or_name)
                    if join_type == "full outer"
                    else right_col.alias(left_col.alias_or_name)
                    if join_type == "right outer"
                    else left_col.alias_or_name
                    for left_col, right_col in join_column_pairs
                ]
                # To match spark behavior only the join clause gets deduplicated and it gets put in the front of the column list
                select_column_names: list[str | Column] = [
                    (
                        column.alias_or_name
                        if not isinstance(column.expression.this, exp.Star)
                        else column.sql()
                    )
                    for column in select_columns
                ]
                select_column_names = [
                    column_name
                    for column_name in select_column_names
                    if column_name
                    not in [
                        x.alias_or_name if not isinstance(x, str) else x for x in join_column_names
                    ]
                ]
                select_column_names = join_column_names + select_column_names
            else:
                """
                Unique characteristics of join on expressions:
                * There is no deduplication of the results.
                * The left join dataframe columns go first and right come after. No sort preference is given to join columns
                """
                join_clause = self._normalize_join_clause(join_columns, join_expression)
                select_column_names = [column.alias_or_name for column in select_columns]

            # Update the on expression with the actual join clause to replace the dummy one from before
        else:
            select_column_names = [column.alias_or_name for column in select_columns]
            join_clause = None
        join_expression.args["joins"][-1].set("on", join_clause.expression if join_clause else None)
        new_df = self.copy(expression=join_expression)
        new_df.pending_join_hints.extend(self.pending_join_hints)
        new_df.pending_hints.extend(other_df.pending_hints)
        new_df = new_df.select.__wrapped__(  # type: ignore
            new_df, *select_column_names, skip_update_display_name_mapping=True
        )
        return new_df

    @operation(Operation.ORDER_BY)
    def orderBy(
        self,
        *cols: t.Union[str, Column],
        ascending: t.Optional[t.Union[t.Any, t.List[t.Any]]] = None,
    ) -> Self:
        """
        This implementation lets any ordered columns take priority over whatever is provided in `ascending`. Spark
        has irregular behavior and can result in runtime errors. Users shouldn't be mixing the two anyways so this
        is unlikely to come up.
        """
        columns = self._ensure_and_normalize_cols(cols)
        pre_ordered_col_indexes = [
            i for i, col in enumerate(columns) if isinstance(col.expression, exp.Ordered)
        ]
        if ascending is None:
            ascending = [True] * len(columns)
        elif not isinstance(ascending, list):
            ascending = [ascending] * len(columns)
        ascending = [bool(x) for i, x in enumerate(ascending)]
        assert len(columns) == len(ascending), (
            "The length of items in ascending must equal the number of columns provided"
        )
        col_and_ascending = list(zip(columns, ascending))
        order_by_columns = [
            (
                sqlglot.parse_one(
                    f"{col.expression.sql(dialect=self.session.input_dialect)} {'DESC' if not asc else ''}",
                    dialect=self.session.input_dialect,
                    into=exp.Ordered,
                )
                if i not in pre_ordered_col_indexes
                else columns[i].column_expression
            )
            for i, (col, asc) in enumerate(col_and_ascending)
        ]
        return self.copy(expression=self.expression.order_by(*order_by_columns))

    sort = orderBy

    @operation(Operation.FROM)
    def union(self, other: Self) -> Self:
        return self._set_operation(exp.Union, other, False)

    unionAll = union

    @operation(Operation.FROM)
    def unionByName(self, other: Self, allowMissingColumns: bool = False) -> Self:
        l_columns = self._columns
        r_columns = other._columns
        if not allowMissingColumns:
            l_expressions = l_columns
            r_expressions = l_columns
        else:
            l_expressions = []
            r_expressions = []
            r_columns_unused = copy(r_columns)
            for l_column in l_columns:
                l_expressions.append(l_column)
                if l_column in r_columns:
                    r_expressions.append(l_column)
                    r_columns_unused.remove(l_column)
                else:
                    r_expressions.append(exp.alias_(exp.Null(), l_column, copy=False))
            for r_column in r_columns_unused:
                l_expressions.append(exp.alias_(exp.Null(), r_column, copy=False))
                r_expressions.append(r_column)
        r_df = (
            other.copy()._convert_leaf_to_cte().select(*self._ensure_list_of_columns(r_expressions))
        )
        l_df = self.copy()
        if allowMissingColumns:
            l_df = l_df._convert_leaf_to_cte().select(*self._ensure_list_of_columns(l_expressions))
        return l_df._set_operation(exp.Union, r_df, False)

    @operation(Operation.FROM)
    def intersect(self, other: Self) -> Self:
        return self._set_operation(exp.Intersect, other, True)

    @operation(Operation.FROM)
    def intersectAll(self, other: Self) -> Self:
        return self._set_operation(exp.Intersect, other, False)

    @operation(Operation.FROM)
    def exceptAll(self, other: Self) -> Self:
        return self._set_operation(exp.Except, other, False)

    @operation(Operation.SELECT)
    def distinct(self) -> Self:
        return self.copy(expression=self.expression.distinct())

    @operation(Operation.SELECT)
    def dropDuplicates(self, subset: t.Optional[t.List[str]] = None):
        from sqlframe.base import functions as F
        from sqlframe.base.window import Window

        if not subset:
            return self.distinct()
        column_names = ensure_list(subset)
        window = Window.partitionBy(*column_names).orderBy(*column_names)
        return (
            self.copy()
            .withColumn("row_num", F.row_number().over(window))
            .where(F.col("row_num") == F.lit(1))
            .drop("row_num")
        )

    drop_duplicates = dropDuplicates

    @operation(Operation.WHERE)
    def dropna(
        self,
        how: str = "any",
        thresh: t.Optional[int] = None,
        subset: t.Optional[t.Union[str, t.Tuple[str, ...], t.List[str]]] = None,
    ) -> Self:
        from sqlframe.base import functions as F

        # `_BaseSession.__copy__` activates `self.session` as the singleton before parsing/building columns.
        copy(self.session)
        minimum_non_null = thresh or 0  # will be determined later if thresh is null
        if subset:
            null_check_columns = self._ensure_and_normalize_cols(subset)
        else:
            null_check_columns = self._get_outer_select_columns(self.expression)
        if thresh is None:
            minimum_num_nulls = 1 if how == "any" else len(null_check_columns)
        else:
            minimum_num_nulls = len(null_check_columns) - minimum_non_null + 1
        if minimum_num_nulls > len(null_check_columns):
            raise RuntimeError(
                f"The minimum num nulls for dropna must be less than or equal to the number of columns. "
                f"Minimum num nulls: {minimum_num_nulls}, Num Columns: {len(null_check_columns)}"
            )
        if_null_checks = [
            F.when(column.isNull(), F.lit(1)).otherwise(F.lit(0)) for column in null_check_columns
        ]
        nulls_added_together = functools.reduce(lambda x, y: x + y, if_null_checks)
        return self.where.__wrapped__(self, nulls_added_together < F.lit(minimum_num_nulls))  # type: ignore

    def _get_explain_plan_rows(self) -> t.List[Row]:
        sql_queries = self.sql(
            pretty=False, optimize=False, as_list=True, dialect=self.session.execution_dialect
        )
        if len(sql_queries) > 1:
            raise ValueError("Cannot explain a DataFrame with multiple queries")
        sql_query = " ".join([self._EXPLAIN_PREFIX, sql_queries[0]])
        results = self.session._collect(sql_query)
        if len(results) != 1:
            raise ValueError("Got more than one result from explain query")
        return results

    def explain(
        self, extended: t.Optional[t.Union[bool, str]] = None, mode: t.Optional[str] = None
    ) -> None:
        """Prints the (logical and physical) plans to the console for debugging purposes.

        .. versionadded:: 1.3.0

        .. versionchanged:: 3.4.0
            Supports Spark Connect.

        Parameters
        ----------
        extended : bool, optional
            default ``False``. If ``False``, prints only the physical plan.
            When this is a string without specifying the ``mode``, it works as the mode is
            specified.
        mode : str, optional
            specifies the expected output format of plans.

            * ``simple``: Print only a physical plan.
            * ``extended``: Print both logical and physical plans.
            * ``codegen``: Print a physical plan and generated codes if they are available.
            * ``cost``: Print a logical plan and statistics if they are available.
            * ``formatted``: Split explain output into two sections: a physical plan outline \
                and node details.

            .. versionchanged:: 3.0.0
               Added optional argument `mode` to specify the expected output format of plans.

        Examples
        --------
        >>> df = spark.createDataFrame(
        ...     [(14, "Tom"), (23, "Alice"), (16, "Bob")], ["age", "name"])

        Print out the physical plan only (default).

        >>> df.explain()  # doctest: +SKIP
        == Physical Plan ==
        *(1) Scan ExistingRDD[age...,name...]

        Print out all of the parsed, analyzed, optimized and physical plans.

        >>> df.explain(True)
        == Parsed Logical Plan ==
        ...
        == Analyzed Logical Plan ==
        ...
        == Optimized Logical Plan ==
        ...
        == Physical Plan ==
        ...

        Print out the plans with two sections: a physical plan outline and node details

        >>> df.explain(mode="formatted")  # doctest: +SKIP
        == Physical Plan ==
        * Scan ExistingRDD (...)
        (1) Scan ExistingRDD [codegen id : ...]
        Output [2]: [age..., name...]
        ...

        Print a logical plan and statistics if they are available.

        >>> df.explain("cost")
        == Optimized Logical Plan ==
        ...Statistics...
        ...
        """
        results = self._get_explain_plan_rows()
        print(results[0][0])

    @operation(Operation.SELECT)
    def fillna(
        self,
        value: t.Union[PrimitiveType, t.Dict[str, PrimitiveType]],
        subset: t.Optional[t.Union[str, t.Tuple[str, ...], t.List[str]]] = None,
    ) -> Self:
        """
        Functionality Difference: If you provide a value to replace a null and that type conflicts
        with the type of the column then PySpark will just ignore your replacement.
        This will try to cast them to be the same in some cases. So they won't always match.
        Best to not mix types so make sure replacement is the same type as the column

        Possibility for improvement: Use `typeof` function to get the type of the column
        and check if it matches the type of the value provided. If not then make it null.
        """
        from sqlframe.base import functions as F

        values = None
        columns = None
        new_df = self.copy()
        all_columns = self._get_outer_select_columns(new_df.expression)
        all_column_mapping = {column.alias_or_name: column for column in all_columns}
        if isinstance(value, dict):
            values = list(value.values())
            columns = self._ensure_and_normalize_cols(list(value))
        if not columns:
            columns = self._ensure_and_normalize_cols(subset) if subset else all_columns
        if not values:
            assert not isinstance(value, dict)
            values = [value] * len(columns)
        value_columns = [F.lit(value) for value in values]

        null_replacement_mapping = {
            column.alias_or_name: (
                F.when(column.isNull(), value).otherwise(column).alias(column.alias_or_name)
            )
            for column, value in zip(columns, value_columns)
        }
        null_replacement_mapping = {**all_column_mapping, **null_replacement_mapping}
        null_replacement_columns = [
            null_replacement_mapping[column.alias_or_name] for column in all_columns
        ]
        new_df = new_df.select(*null_replacement_columns)
        return new_df

    @operation(Operation.SELECT)
    def replace(
        self,
        to_replace: t.Union[bool, int, float, str, t.List, t.Dict],
        value: t.Optional[t.Union[bool, int, float, str, t.List]] = None,
        subset: t.Optional[t.Collection[ColumnOrName] | ColumnOrName] = None,
    ) -> Self:
        from sqlframe.base import functions as F
        from sqlframe.base.column import Column

        old_values = None
        new_df = self.copy()
        all_columns = self._get_outer_select_columns(new_df.expression)
        all_column_mapping = {column.alias_or_name: column for column in all_columns}

        columns = self._ensure_and_normalize_cols(subset) if subset else all_columns
        if isinstance(to_replace, dict):
            old_values = list(to_replace)
            new_values = list(to_replace.values())
        elif not old_values and isinstance(to_replace, list):
            assert isinstance(value, list), "value must be a list since the replacements are a list"
            assert len(to_replace) == len(value), (
                "the replacements and values must be the same length"
            )
            old_values = to_replace
            new_values = value
        else:
            old_values = [to_replace] * len(columns)
            new_values = [value] * len(columns)
        old_values = [F.lit(value) for value in old_values]
        new_values = [F.lit(value) for value in new_values]

        replacement_mapping = {}
        for column in columns:
            # expression = Column(None)
            expression = F.lit(None)
            for i, (old_value, new_value) in enumerate(zip(old_values, new_values)):
                if i == 0:
                    expression = F.when(column == old_value, new_value)
                else:
                    expression = expression.when(column == old_value, new_value)
            replacement_mapping[column.alias_or_name] = expression.otherwise(column).alias(
                column.expression.alias_or_name
            )

        replacement_mapping = {**all_column_mapping, **replacement_mapping}
        replacement_columns = [replacement_mapping[column.alias_or_name] for column in all_columns]
        new_df = new_df.select(*replacement_columns)
        return new_df

    def transform(self, func: t.Callable[..., DF], *args: t.Any, **kwargs: t.Any) -> Self:
        """Returns a new :class:`DataFrame`. Concise syntax for chaining custom transformations.

        .. versionadded:: 3.0.0

        .. versionchanged:: 3.4.0
            Supports Spark Connect.

        Parameters
        ----------
        func : function
            a function that takes and returns a :class:`DataFrame`.
        *args
            Positional arguments to pass to func.

            .. versionadded:: 3.3.0
        **kwargs
            Keyword arguments to pass to func.

            .. versionadded:: 3.3.0

        Returns
        -------
        :class:`DataFrame`
            Transformed DataFrame.

        Examples
        --------
        >>> from pyspark.sql.functions import col
        >>> df = spark.createDataFrame([(1, 1.0), (2, 2.0)], ["int", "float"])
        >>> def cast_all_to_int(input_df):
        ...     return input_df.select([col(col_name).cast("int") for col_name in input_df.columns])
        ...
        >>> def sort_columns_asc(input_df):
        ...     return input_df.select(*sorted(input_df.columns))
        ...
        >>> df.transform(cast_all_to_int).transform(sort_columns_asc).show()
        +-----+---+
        |float|int|
        +-----+---+
        |    1|  1|
        |    2|  2|
        +-----+---+

        >>> def add_n(input_df, n):
        ...     return input_df.select([(col(col_name) + n).alias(col_name)
        ...                             for col_name in input_df.columns])
        >>> df.transform(add_n, 1).transform(add_n, n=10).show()
        +---+-----+
        |int|float|
        +---+-----+
        | 12| 12.0|
        | 13| 13.0|
        +---+-----+
        """
        return func(self, *args, **kwargs)  # type: ignore

    @operation(Operation.SELECT)
    def withColumn(self, colName: str, col: Column) -> Self:
        return self.withColumns.__wrapped__(self, {colName: col})  # type: ignore

    def _rename_columns(self, cols_map: t.Dict[str, str], raise_on_missing: bool) -> Self:
        """Rename columns in-place on the expression's SELECT clause.

        Handles INIT and cases where last_op > SELECT (e.g., ORDER_BY, LIMIT),
        but intentionally skips the SELECT == SELECT CTE conversion to avoid wrapping
        join expressions in a CTE that loses table-qualified column references.
        """
        df = self
        if df.last_op == Operation.INIT:
            df = df._convert_leaf_to_cte()
            df.last_op = Operation.NO_OP
        if Operation.SELECT < df.last_op:
            df = df._convert_leaf_to_cte()

        expression = df.expression.copy()
        outer_select = expression.find(exp.Select)
        if not outer_select:
            if raise_on_missing:
                raise ValueError("Tried to rename a column that doesn't exist")
            return df.copy(expression=expression)

        normalized_map = {df.session._normalize_string(k): v for k, v in cols_map.items()}
        found_any = False
        display_updates: t.Dict[str, str] = {}
        for i, select_expr in enumerate(outer_select.expressions):
            new_name = normalized_map.get(select_expr.alias_or_name)
            if new_name is not None:
                new_identifier = exp.to_identifier(new_name)
                if isinstance(select_expr, exp.Alias):
                    select_expr.set("alias", new_identifier)
                else:
                    outer_select.expressions[i] = exp.Alias(this=select_expr, alias=new_identifier)
                display_updates[df.session._normalize_string(new_name)] = new_name
                found_any = True

        if raise_on_missing and not found_any:
            raise ValueError("Tried to rename a column that doesn't exist")

        result = df.copy(expression=expression)
        result.last_op = Operation.SELECT
        result.display_name_mapping.update(display_updates)
        return result

    def withColumnRenamed(self, existing: str, new: str) -> Self:
        return self._rename_columns({existing: new}, raise_on_missing=True)

    def withColumnsRenamed(self, colsMap: t.Dict[str, str]) -> Self:
        """
        Returns a new :class:`DataFrame` by renaming multiple columns. If a non-existing column is
        provided, it will be silently ignored.

        .. versionadded:: 3.5.0

        Parameters
        ----------
        colsMap : dict
            a dict of column name and new column name.

        Returns
        -------
        :class:`DataFrame`
            DataFrame with renamed columns.

        Examples
        --------
        >>> df = spark.createDataFrame([(2, "Alice"), (5, "Bob")], schema=["age", "name"])
        >>> df.withColumnsRenamed({"age": "years", "name": "firstName"}).show()
        +-----+---------+
        |years|firstName|
        +-----+---------+
        |    2|    Alice|
        |    5|      Bob|
        +-----+---------+
        """
        return self._rename_columns(colsMap, raise_on_missing=False)

    @operation(Operation.SELECT)
    def withColumns(self, *colsMap: t.Dict[str, Column]) -> Self:
        """
        Returns a new :class:`DataFrame` by adding multiple columns or replacing the
        existing columns that have the same names.

        The colsMap is a map of column name and column, the column must only refer to attributes
        supplied by this Dataset. It is an error to add columns that refer to some other Dataset.

        .. versionadded:: 3.3.0
           Added support for multiple columns adding

        .. versionchanged:: 3.4.0
            Supports Spark Connect.

        Parameters
        ----------
        colsMap : dict
            a dict of column name and :class:`Column`. Currently, only a single map is supported.

        Returns
        -------
        :class:`DataFrame`
            DataFrame with new or replaced columns.

        Examples
        --------
        >>> df = spark.createDataFrame([(2, "Alice"), (5, "Bob")], schema=["age", "name"])
        >>> df.withColumns({'age2': df.age + 2, 'age3': df.age + 3}).show()
        +---+-----+----+----+
        |age| name|age2|age3|
        +---+-----+----+----+
        |  2|Alice|   4|   5|
        |  5|  Bob|   7|   8|
        +---+-----+----+----+
        """
        if len(colsMap) != 1:
            raise ValueError("Only a single map is supported")
        col_map = {
            self._ensure_and_normalize_col(k): (self._ensure_and_normalize_col(v), k)
            for k, v in colsMap[0].items()
        }
        existing_cols = self._get_outer_select_columns(self.expression)
        existing_col_names = [x.alias_or_name for x in existing_cols]
        select_columns = existing_cols
        for col, (col_value, display_name) in col_map.items():
            column_name = col.alias_or_name
            existing_col_index = (
                existing_col_names.index(column_name) if column_name in existing_col_names else None
            )
            if existing_col_index is not None:
                select_columns[existing_col_index] = col_value.alias(display_name)
            else:
                select_columns.append(col_value.alias(display_name))
        self._update_display_name_mapping(
            [col for col in col_map], [name for _, name in col_map.values()]
        )
        return self.select.__wrapped__(self, *select_columns, skip_update_display_name_mapping=True)  # type: ignore

    @operation(Operation.SELECT)
    def drop(self, *cols: t.Union[str, Column]) -> Self:
        # Separate string column names from Column objects for different handling
        column_objs, column_names = partition_to(lambda x: isinstance(x, str), cols, list, set)

        def normalize_name(name: str) -> str:
            return self.session.input_dialect.normalize_identifier(exp.to_identifier(name)).this

        column_names = {normalize_name(name) for name in column_names}

        # Normalize only the Column objects (strings will be handled as unqualified)
        drop_cols = self._ensure_and_normalize_cols(column_objs) if column_objs else []

        # Work directly with the expression's select columns to preserve table qualifiers
        current_expressions = self.expression.expressions
        drop_sql = {drop_col.expression.sql() for drop_col in drop_cols}

        # Create a more sophisticated matching function that considers table qualifiers
        def should_drop_expression(expr: exp.Expression) -> bool:
            # Check against fully qualified Column objects and
            # Check against unqualified string column names (drop ALL columns with this name)
            if expr.sql() in drop_sql:
                return True

            if isinstance(expr, exp.Column) and (alias_or_name := expr.alias_or_name):
                normalized_alias_or_name = self.session.input_dialect.normalize_identifier(
                    expr.this.copy()
                ).this
                # Check direct match first
                if normalized_alias_or_name in column_names:
                    return True

                # Handle string column references that contain aliases
                for col_name in column_names:
                    if ("." in col_name) and normalized_alias_or_name == (
                        col_name.split(".", maxsplit=1)[-1]
                    ):
                        # Extract the column name part after the last dot
                        return True

                # Handle case where normalized columns have table qualifiers but actual expressions
                # are unqualified. This happens when using aliased column references like
                # f.col('df.foo')

                # Check if any drop column matches by column name AND table qualifier
                for drop_col in drop_cols:
                    if ((drop_expression := drop_col.expression).alias_or_name) == alias_or_name:
                        if expr_table := expr.table:
                            drop_table = drop_expression.args.get("table")
                            if (not drop_table) or (expr_table == drop_table):
                                return True
                        else:
                            return True

            return False

        new_expressions = [expr for expr in current_expressions if not should_drop_expression(expr)]
        return self.select.__wrapped__(  # type: ignore
            self, *new_expressions, skip_update_display_name_mapping=True
        )

    @operation(Operation.LIMIT)
    def limit(self, num: int) -> Self:
        if limit_exp := self.expression.args.get("limit"):
            num = min(num, int(limit_exp.expression.this))
        return self.copy(expression=self.expression.limit(num))

    def toDF(self, *cols: str) -> Self:
        """Returns a new :class:`DataFrame` that with new specified column names

        .. versionadded:: 1.6.0

        .. versionchanged:: 3.4.0
            Supports Spark Connect.

        Parameters
        ----------
        *cols : tuple
            a tuple of string new column name. The length of the
            list needs to be the same as the number of columns in the initial
            :class:`DataFrame`

        Returns
        -------
        :class:`DataFrame`
            DataFrame with new column names.

        Examples
        --------
        >>> df = spark.createDataFrame([(14, "Tom"), (23, "Alice"),
        ...     (16, "Bob")], ["age", "name"])
        >>> df.toDF('f1', 'f2').show()
        +---+-----+
        | f1|   f2|
        +---+-----+
        | 14|  Tom|
        | 23|Alice|
        | 16|  Bob|
        +---+-----+
        """
        if len(cols) != len(self._columns):
            raise ValueError(
                f"Number of column names does not match number of columns: {len(cols)} != {len(self._columns)}"
            )
        expression = self.expression.copy()
        expression = expression.select(
            *[exp.alias_(col, new_col) for col, new_col in zip(expression.expressions, cols)],
            append=False,
        )
        return self.copy(expression=expression)

    @operation(Operation.NO_OP)
    def hint(self, name: str, *parameters: t.Optional[t.Union[str, int]]) -> Self:
        from sqlframe.base.column import Column

        parameter_list = ensure_list(parameters)
        parameter_columns = (
            self._ensure_list_of_columns(parameter_list)
            if parameters
            else Column.ensure_cols([self.sequence_id])
        )
        return self._hint(name, parameter_columns)

    @operation(Operation.NO_OP)
    def repartition(self, numPartitions: t.Union[int, ColumnOrName], *cols: ColumnOrName) -> Self:
        num_partition_cols = self._ensure_list_of_columns(numPartitions)
        columns = self._ensure_and_normalize_cols(cols)
        args = num_partition_cols + columns
        return self._hint("repartition", args)

    @operation(Operation.NO_OP)
    def coalesce(self, numPartitions: int) -> Self:
        lit = get_func_from_session("lit")

        num_partitions = lit(numPartitions)
        return self._hint("coalesce", [num_partitions])

    @operation(Operation.NO_OP)
    def cache(self) -> Self:
        return self._cache(storage_level="MEMORY_AND_DISK")

    @operation(Operation.NO_OP)
    def persist(self, storageLevel: StorageLevel = "MEMORY_AND_DISK_SER") -> Self:
        """
        Storage Level Options: https://spark.apache.org/docs/3.0.0-preview/sql-ref-syntax-aux-cache-cache-table.html
        """
        return self._cache(storageLevel)

    @t.overload
    def cube(self, *cols: ColumnOrName) -> GROUP_DATA: ...

    @t.overload
    def cube(self, __cols: t.Union[t.List[Column], t.List[str]]) -> GROUP_DATA: ...

    def cube(self, *cols: ColumnOrName) -> GROUP_DATA:
        """
        Create a multi-dimensional cube for the current :class:`DataFrame` using
        the specified columns, so we can run aggregations on them.

        .. versionadded:: 1.4.0

        .. versionchanged:: 3.4.0
            Supports Spark Connect.

        Parameters
        ----------
        cols : list, str or :class:`Column`
            columns to create cube by.
            Each element should be a column name (string) or an expression (:class:`Column`)
            or list of them.

        Returns
        -------
        :class:`GroupedData`
            Cube of the data by given columns.

        Examples
        --------
        >>> df = spark.createDataFrame([(2, "Alice"), (5, "Bob")], schema=["age", "name"])
        >>> df.cube("name", df.age).count().orderBy("name", "age").show()
        +-----+----+-----+
        | name| age|count|
        +-----+----+-----+
        | NULL|NULL|    2|
        | NULL|   2|    1|
        | NULL|   5|    1|
        |Alice|NULL|    1|
        |Alice|   2|    1|
        |  Bob|NULL|    1|
        |  Bob|   5|    1|
        +-----+----+-----+
        """

        columns = self._ensure_and_normalize_cols(cols)
        grouping_columns: t.List[t.List[Column]] = []
        for i in reversed(range(len(columns) + 1)):
            grouping_columns.extend([list(x) for x in itertools.combinations(columns, i)])
        return self._group_data(self, grouping_columns, self.last_op)

    @operation(Operation.SELECT)
    def unpivot(
        self,
        ids: t.Union[ColumnOrName, t.Collection[ColumnOrName]],
        values: t.Optional[t.Union[ColumnOrName, t.Collection[ColumnOrName]]],
        variableColumnName: str,
        valueColumnName: str,
    ) -> Self:
        """
        Unpivot a DataFrame from wide format to long format, optionally leaving
        identifier columns set. This is the reverse to `groupBy(...).pivot(...).agg(...)`,
        except for the aggregation, which cannot be reversed.

        This function is useful to massage a DataFrame into a format where some
        columns are identifier columns ("ids"), while all other columns ("values")
        are "unpivoted" to the rows, leaving just two non-id columns, named as given
        by `variableColumnName` and `valueColumnName`.

        When no "id" columns are given, the unpivoted DataFrame consists of only the
        "variable" and "value" columns.

        The `values` columns must not be empty so at least one value must be given to be unpivoted.
        When `values` is `None`, all non-id columns will be unpivoted.

        All "value" columns must share a least common data type. Unless they are the same data type,
        all "value" columns are cast to the nearest common data type. For instance, types
        `IntegerType` and `LongType` are cast to `LongType`, while `IntegerType` and `StringType`
        do not have a common data type and `unpivot` fails.

        .. versionadded:: 3.4.0

        Parameters
        ----------
        ids : str, Column, tuple, list
            Column(s) to use as identifiers. Can be a single column or column name,
            or a list or tuple for multiple columns.
        values : str, Column, tuple, list, optional
            Column(s) to unpivot. Can be a single column or column name, or a list or tuple
            for multiple columns. If specified, must not be empty. If not specified, uses all
            columns that are not set as `ids`.
        variableColumnName : str
            Name of the variable column.
        valueColumnName : str
            Name of the value column.

        Returns
        -------
        :class:`DataFrame`
            Unpivoted DataFrame.

        Notes
        -----
        Supports Spark Connect.

        Examples
        --------
        >>> df = spark.createDataFrame(
        ...     [(1, 11, 1.1), (2, 12, 1.2)],
        ...     ["id", "int", "double"],
        ... )
        >>> df.show()
        +---+---+------+
        | id|int|double|
        +---+---+------+
        |  1| 11|   1.1|
        |  2| 12|   1.2|
        +---+---+------+

        >>> df.unpivot("id", ["int", "double"], "var", "val").show()
        +---+------+----+
        | id|   var| val|
        +---+------+----+
        |  1|   int|11.0|
        |  1|double| 1.1|
        |  2|   int|12.0|
        |  2|double| 1.2|
        +---+------+----+

        See Also
        --------
        DataFrame.melt
        """
        from sqlframe.base import functions as F

        id_columns = self._ensure_and_normalize_cols(ids)
        if not values:
            outer_selects = self._get_outer_select_columns(self.expression)
            values = [
                column
                for column in outer_selects
                if column.alias_or_name not in {x.alias_or_name for x in id_columns}
            ]
        value_columns = self._ensure_and_normalize_cols(values)

        df = self._convert_leaf_to_cte()
        selects = []
        for value in value_columns:
            selects.append(
                exp.select(
                    *[x.column_expression for x in id_columns],
                    F.lit(value.alias_or_name).alias(variableColumnName).expression,
                    value.alias(valueColumnName).expression,
                ).from_(df.expression.ctes[-1].alias_or_name)
            )
        unioned_expression = functools.reduce(lambda x, y: x.union(y, distinct=False), selects)
        final_expression = self._add_ctes_to_expression(unioned_expression, df.expression.ctes)
        return self.copy(expression=final_expression)._convert_leaf_to_cte()

    def collect(self) -> t.List[Row]:
        return self._collect()

    def _collect(self, **kwargs) -> t.List[Row]:
        return self.session._collect(self._get_expressions(optimize=False), **kwargs)

    @t.overload
    def head(self) -> t.Optional[Row]: ...

    @t.overload
    def head(self, n: int) -> t.List[Row]: ...

    def head(self, n: t.Optional[int] = None) -> t.Union[t.Optional[Row], t.List[Row]]:
        df = self.limit(n or 1)
        collected = df.collect()
        if n is None:
            return seq_get(collected, 0)
        return collected

    def first(self) -> t.Optional[Row]:
        return self.head()

    def show(
        self, n: int = 20, truncate: t.Optional[t.Union[bool, int]] = None, vertical: bool = False
    ):
        if vertical:
            raise NotImplementedError("Vertical show is not yet supported")
        if truncate:
            logger.warning("Truncate is ignored so full results will be displayed")
        # Make sure that the limit we add doesn't affect the results
        df = self._convert_leaf_to_cte()
        result = df.limit(n).collect()
        table = PrettyTable()
        if row := seq_get(result, 0):
            table.field_names = row._unique_field_names
            for row in result:
                table.add_row(list(row))
        print(table)

    def printSchema(self, level: t.Optional[int] = None) -> None:
        def print_schema(
            column_name: str, column_type: exp.DataType, nullable: bool, current_level: int
        ):
            if level and current_level >= level:
                return
            if current_level > 0:
                print(" |   " * current_level, end="")
            print(
                f" |-- {column_name}: {column_type.sql(self._schema_dialect).lower()} (nullable = {str(nullable).lower()})"
            )
            if column_type.this in (exp.DataType.Type.STRUCT, exp.DataType.Type.OBJECT):
                for column_def in column_type.expressions:
                    print_schema(column_def.name, column_def.args["kind"], True, current_level + 1)
            if column_type.this == exp.DataType.Type.ARRAY:
                for data_type in column_type.expressions:
                    print_schema("element", data_type, True, current_level + 1)
            if column_type.this == exp.DataType.Type.MAP:
                print_schema("key", column_type.expressions[0], True, current_level + 1)
                print_schema("value", column_type.expressions[1], True, current_level + 1)

        print("root")
        for column in self._typed_columns:
            print_schema(
                self.display_name_mapping.get(column.name, column.name),
                exp.DataType.build(column.dataType, dialect=self._schema_dialect),
                column.nullable,
                0,
            )

    def lineage(self, col: ColumnOrName, optimize: bool = True) -> sqlglot_lineage.Node:
        return sqlglot_lineage.lineage(
            column=self._ensure_and_normalize_col(col).alias_or_name,
            sql=self._get_expressions(optimize=optimize)[0],
            schema=self.session.catalog._schema,
        )

    def toPandas(self) -> pd.DataFrame:
        return self.session._fetchdf(self._get_expressions(optimize=False))

    def createOrReplaceTempView(self, name: str) -> None:
        name = normalize_string(name, from_dialect="input")
        df = self.copy()._convert_leaf_to_cte()
        self.session.temp_views[name] = df
        self.session.catalog.add_table(
            name, [x.alias_or_name for x in self._get_outer_select_columns(df.expression)]
        )

    def count(self) -> int:
        if not self.session._has_connection:
            raise RuntimeError("Cannot count without a connection")

        df = self._convert_leaf_to_cte()
        df = self.copy(expression=df.expression.select("count(*)", append=False))
        return df.collect()[0][0]

    def createGlobalTempView(self, name: str) -> None:
        raise NotImplementedError("Global temp views are not yet supported")

    def isEmpty(self) -> bool:
        from sqlframe.base import functions as F

        return not bool(self.select(F.lit(True)).head())

    """
    Stat Functions
    """

    @t.overload
    def approxQuantile(
        self,
        col: str,
        probabilities: t.Union[t.List[float], t.Tuple[float]],
        relativeError: float,
    ) -> t.List[float]: ...

    @t.overload
    def approxQuantile(
        self,
        col: t.Union[t.List[str], t.Tuple[str]],
        probabilities: t.Union[t.List[float], t.Tuple[float]],
        relativeError: float,
    ) -> t.List[t.List[float]]: ...

    def approxQuantile(
        self,
        col: t.Union[str, t.List[str], t.Tuple[str]],
        probabilities: t.Union[t.List[float], t.Tuple[float]],
        relativeError: float,
    ) -> t.Union[t.List[float], t.List[t.List[float]]]:
        """
        Calculates the approximate quantiles of numerical columns of a
        :class:`DataFrame`.

        The result of this algorithm has the following deterministic bound:
        If the :class:`DataFrame` has N elements and if we request the quantile at
        probability `p` up to error `err`, then the algorithm will return
        a sample `x` from the :class:`DataFrame` so that the *exact* rank of `x` is
        close to (p * N). More precisely,

          floor((p - err) * N) <= rank(x) <= ceil((p + err) * N).

        This method implements a variation of the Greenwald-Khanna
        algorithm (with some speed optimizations). The algorithm was first
        present in [[https://doi.org/10.1145/375663.375670
        Space-efficient Online Computation of Quantile Summaries]]
        by Greenwald and Khanna.

        .. versionadded:: 2.0.0

        .. versionchanged:: 3.4.0
            Supports Spark Connect.

        Parameters
        ----------
        col: str, tuple or list
            Can be a single column name, or a list of names for multiple columns.

            .. versionchanged:: 2.2.0
               Added support for multiple columns.
        probabilities : list or tuple
            a list of quantile probabilities
            Each number must belong to [0, 1].
            For example 0 is the minimum, 0.5 is the median, 1 is the maximum.
        relativeError : float
            The relative target precision to achieve
            (>= 0). If set to zero, the exact quantiles are computed, which
            could be very expensive. Note that values greater than 1 are
            accepted but gives the same result as 1.

        Returns
        -------
        list
            the approximate quantiles at the given probabilities.

            * If the input `col` is a string, the output is a list of floats.

            * If the input `col` is a list or tuple of strings, the output is also a
                list, but each element in it is a list of floats, i.e., the output
                is a list of list of floats.

        Notes
        -----
        Null values will be ignored in numerical columns before calculation.
        For columns only containing null values, an empty list is returned.
        """

        percentile_approx = get_func_from_session("percentile_approx")
        col_func = get_func_from_session("col")

        accuracy = 1.0 / relativeError if relativeError > 0.0 else 10000

        df = self.select(
            *[
                percentile_approx(col_func(x), probabilities, accuracy).alias(f"val_{i}")
                for i, x in enumerate(ensure_list(col))
            ]
        )
        rows = df.collect()
        return [[float(y) for y in x] for row in rows for x in row.asDict().values()]

    def corr(self, col1: str, col2: str, method: t.Optional[str] = None) -> float:
        """
        Calculates the correlation of two columns of a :class:`DataFrame` as a double value.
        Currently only supports the Pearson Correlation Coefficient.
        :func:`DataFrame.corr` and :func:`DataFrameStatFunctions.corr` are aliases of each other.

        .. versionadded:: 1.4.0

        .. versionchanged:: 3.4.0
            Supports Spark Connect.

        Parameters
        ----------
        col1 : str
            The name of the first column
        col2 : str
            The name of the second column
        method : str, optional
            The correlation method. Currently only supports "pearson"

        Returns
        -------
        float
            Pearson Correlation Coefficient of two columns.

        Examples
        --------
        >>> df = spark.createDataFrame([(1, 12), (10, 1), (19, 8)], ["c1", "c2"])
        >>> df.corr("c1", "c2")
        -0.3592106040535498
        >>> df = spark.createDataFrame([(11, 12), (10, 11), (9, 10)], ["small", "bigger"])
        >>> df.corr("small", "bigger")
        1.0
        """
        if method != "pearson":
            raise ValueError(f"Currently only the Pearson Correlation Coefficient is supported")

        corr = get_func_from_session("corr")
        col_func = get_func_from_session("col")

        return self.select(corr(col_func(col1), col_func(col2))).collect()[0][0]

    def cov(self, col1: str, col2: str) -> float:
        """
        Calculate the sample covariance for the given columns, specified by their names, as a
        double value. :func:`DataFrame.cov` and :func:`DataFrameStatFunctions.cov` are aliases.

        .. versionadded:: 1.4.0

        .. versionchanged:: 3.4.0
            Supports Spark Connect.

        Parameters
        ----------
        col1 : str
            The name of the first column
        col2 : str
            The name of the second column

        Returns
        -------
        float
            Covariance of two columns.

        Examples
        --------
        >>> df = spark.createDataFrame([(1, 12), (10, 1), (19, 8)], ["c1", "c2"])
        >>> df.cov("c1", "c2")
        -18.0
        >>> df = spark.createDataFrame([(11, 12), (10, 11), (9, 10)], ["small", "bigger"])
        >>> df.cov("small", "bigger")
        1.0

        """
        covar_samp = get_func_from_session("covar_samp")
        col_func = get_func_from_session("col")

        return self.select(covar_samp(col_func(col1), col_func(col2))).collect()[0][0]

    @t.overload
    def toArrow(self) -> ArrowTable: ...

    @t.overload
    def toArrow(self, batch_size: int) -> RecordBatchReader: ...

    def toArrow(self, batch_size: t.Optional[int] = None) -> t.Union[ArrowTable, RecordBatchReader]:
        """
        `batch_size` and `RecordBatchReader` are not part of the PySpark API
        """
        raise NotImplementedError("Arrow conversion is not supported by this engine")
