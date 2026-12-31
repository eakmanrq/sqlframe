"""
Casts to whole numbers.

Spark cuts off the fraction when it casts to a whole number, while DuckDB rounds. DuckDB has no cast
that cuts off, so the value has to go through `TRUNC` first. `TRUNC` only takes numbers though, and
SQLFrame doesn't know the type of every value. It therefore leaves a cast alone if the value can't
have a fraction, adds `TRUNC` if it can, and otherwise lets DuckDB choose by the type it finds.
"""

from __future__ import annotations

import typing as t
from enum import IntEnum
from itertools import chain

from sqlglot import exp

from sqlframe.base.exceptions import UnsupportedOperationError
from sqlframe.base.transforms import (
    _aggregate_is_null_preserving,
    _find_or_add_presence_agg,
    _is_duckdb_pivot_first_type_expr,
    _top_level_aggregates,
    fold_pivot_in_constants,
    wrap_pivot_preserving_native,
)


class _Kind(IntEnum):
    """What a value is. Of two numbers, an operation returns the higher kind."""

    NULL = 0
    WHOLE = 1
    DECIMAL = 2
    DOUBLE = 3
    OTHER = 4  # Text, booleans, dates and so on


# A kind and the number of lists around it, or None if only DuckDB knows the type
_Type = t.Optional[t.Tuple[_Kind, int]]

_WHOLE_NUMBERS = exp.DataType.SIGNED_INTEGER_TYPES | exp.DataType.UNSIGNED_INTEGER_TYPES
# Spark casts a decimal to these types through the nearest double, which can be a whole number
_THROUGH_DOUBLE = {exp.DataType.Type.TINYINT, exp.DataType.Type.SMALLINT, exp.DataType.Type.INT}

_KINDS: t.Dict[_Kind, t.Tuple[t.Type[exp.Expr], ...]] = {
    _Kind.NULL: (exp.Null,),
    _Kind.WHOLE: (
        exp.ArraySize,
        exp.Count,
        exp.DateDiff,
        exp.Day,
        exp.DenseRank,
        exp.Length,
        exp.Month,
        exp.Rank,
        exp.RowNumber,
        exp.UnixSeconds,
        exp.Year,
    ),
    _Kind.DOUBLE: (exp.Avg, exp.Div, exp.Pow, exp.Rand, exp.Sqrt, exp.StrToUnix, exp.TimeToUnix),
    _Kind.OTHER: (
        exp.Boolean,
        exp.Concat,
        exp.Connector,
        exp.Lower,
        exp.Not,
        exp.Predicate,
        exp.RegexpExtract,
        exp.RegexpReplace,
        exp.Substring,
        exp.TimeToStr,
        exp.Trim,
        exp.Upper,
    ),
}
# These return one of the values they are given, or a number of the same kind
_SAME_KIND = (
    exp.Abs,
    exp.Add,
    exp.Alias,
    exp.AnyValue,
    exp.Coalesce,
    exp.Filter,
    exp.First,
    exp.Greatest,
    exp.IgnoreNulls,
    exp.IntDiv,
    exp.Last,
    exp.Least,
    exp.Max,
    exp.Min,
    exp.Mod,
    exp.Mul,
    exp.Neg,
    exp.Nullif,
    exp.Paren,
    exp.Sub,
    exp.Sum,
    exp.Window,
)
# DuckDB can run these for every mention. A function that SQLGlot doesn't know can be a macro with
# one of the others in it.
_RUN_PER_MENTION = (exp.Window, exp.UDTF, exp.Query, exp.Anonymous)


_AGGREGATE_MODIFIERS: t.Tuple[t.Type[exp.Expr], ...] = tuple(
    cls
    for cls in (
        exp.Filter,
        exp.WithinGroup,
        exp.IgnoreNulls,
        getattr(exp, "RespectNulls", None),
    )
    if cls is not None
)


def _collect_cast_changes(
    casts: t.Sequence[exp.Cast], types: _Types, by_default: bool
) -> t.List[t.Tuple[int, _Type]]:
    changes: t.List[t.Tuple[int, _Type]] = []
    for position, cast in enumerate(casts):
        if type(cast) not in (exp.Cast, exp.TryCast) or not cast.args.get("truncates", by_default):
            continue
        target, depth = _unwrap(cast.to)
        if target.this not in _WHOLE_NUMBERS:
            continue
        source = types.get(cast.this)
        if source == (_Kind.NULL, 0):
            continue
        if source is None or source[0] in (_Kind.DECIMAL, _Kind.DOUBLE) or source[1] != depth:
            changes.append((position, source))
    return changes


def _liftable_aggregate_units(node: exp.Expr) -> t.List[exp.Expr]:
    """Return top-level aggregate expressions including enclosing FILTER / WITHIN GROUP / NULLS modifiers."""
    units: t.List[exp.Expr] = []
    seen: t.Set[int] = set()
    for agg in _top_level_aggregates(node):
        unit: exp.Expr = agg
        while (
            unit is not node
            and isinstance(unit.parent, _AGGREGATE_MODIFIERS)
            and unit.parent.this is unit
        ):
            unit = unit.parent
        if id(unit) not in seen:
            seen.add(id(unit))
            units.append(unit)
    return units


def truncate_integer_casts(expression: exp.Expr, by_default: bool = True) -> exp.Expr:
    """
    Make the casts to whole numbers in a query for DuckDB cut off the fraction, as Spark does.

    Args:
        expression: The query. It is copied if it has to change.
        by_default: Whether to change the casts that have no `truncates` argument.
    """
    types = _Types()
    changes = _collect_cast_changes(list(expression.find_all(exp.Cast)), types, by_default)
    if not changes:
        return expression

    expression = expression.copy()
    if expression.find(exp.Pivot):
        fold_pivot_in_constants(
            expression, truncate_int_casts=by_default, only_truncating_int_casts=True
        )
        types = _Types()
        casts = list(expression.find_all(exp.Cast))
        changes = _collect_cast_changes(casts, types, by_default)
        if not changes:
            return expression
    else:
        casts = list(expression.find_all(exp.Cast))
    if _lift_unknown_pivot_casts(expression, casts, changes):
        types = _Types()
        casts = list(expression.find_all(exp.Cast))
        changes = _collect_cast_changes(casts, types, by_default)
    for position, source in changes:
        if source is not None:
            continue
        cast = casts[position]
        ancestor = cast.find_ancestor(exp.Pivot, exp.Query)
        if (
            isinstance(ancestor, exp.Pivot)
            and not ancestor.unpivot
            and _top_level_aggregates(cast.this)
        ):
            raise UnsupportedOperationError(
                "Cannot safely apply Spark integer cast truncation to an unknown-type aggregate "
                "inside this PIVOT expression. Alias the PIVOT IN values or move the CAST outside "
                "the PIVOT."
            )
    unknown = {id(casts[position]) for position, source in changes if source is None}
    aliases = _aliases_to_mention_once(expression, unknown)
    for position, source in reversed(changes):  # A cast inside of another one goes first
        cast = casts[position]
        _truncate(cast, source, aliases.get(id(cast.find_ancestor(exp.Select)), set()))
    return expression


def _pivot_public_name(pivot: exp.Pivot, aggregation: exp.Expr, prefix: str) -> str:
    if len(pivot.expressions) == 1 and not aggregation.alias:
        return prefix
    if aggregation.alias:
        return f"{prefix}_{aggregation.alias}"
    if saved := (
        aggregation.meta.get("spark_agg_name")
        or aggregation.args.get("spark_count_name")
        or aggregation.meta.get("spark_known_agg_name")
    ):
        return f"{prefix}_{saved}"
    return f"{prefix}_{aggregation.sql(dialect='duckdb')}"


def _lift_unknown_pivot_casts(
    expression: exp.Expr,
    casts: t.Sequence[exp.Cast],
    changes: t.Sequence[t.Tuple[int, _Type]],
) -> bool:
    """
    Lift unknown-type integer casts over aggregates out of PIVOT expressions while preserving
    native DuckDB PIVOT execution.

    DuckDB requires each PIVOT expression to contain a single aggregate and forbids column
    references outside the aggregate, so a 5-branch TYPEOF CASE cannot stay inside the PIVOT.
    Wrapping the native PIVOT with collision-free grouping-column prefixing evaluates each
    aggregate once inside native PIVOT (preserving key-type coercion, null-safe bucket matching,
    and dynamic `pivot_filter_threshold` strategy selection) and applies Spark truncation in the
    enclosing projection.
    """
    pivots_to_lift: t.Dict[int, t.Set[int]] = {}
    for position, source in changes:
        if source is not None:
            continue
        cast = casts[position]
        ancestor = cast.find_ancestor(exp.Pivot, exp.Query)
        if not isinstance(ancestor, exp.Pivot) or ancestor.unpivot:
            continue
        if not _top_level_aggregates(cast.this):
            continue
        for agg in ancestor.expressions:
            if cast is agg or any(c is cast for c in agg.find_all(exp.Cast)):
                pivots_to_lift.setdefault(id(ancestor), set()).add(id(agg))
                break

    if not pivots_to_lift:
        return False

    lifted_any = False
    for pivot in reversed(list(expression.find_all(exp.Pivot))):
        lifted_agg_ids = pivots_to_lift.get(id(pivot))
        if not lifted_agg_ids:
            continue

        inner_agg_exprs: t.List[exp.Expr] = []
        # Each entry: (orig_agg, template_or_None, [(placeholder_name, inner_agg_index), ...], is_internal, is_null_pres)
        agg_specs: t.List[
            t.Tuple[exp.Expr, t.Optional[exp.Expr], t.List[t.Tuple[str, int]], bool, bool]
        ] = []
        placeholder_counter = 0

        for agg in pivot.expressions:
            is_internal = bool(
                agg.meta.get("spark_internal_agg")
                or (isinstance(agg, exp.Alias) and agg.this.meta.get("spark_internal_agg"))
            )
            _, is_null_pres = _aggregate_is_null_preserving(pivot, agg)
            if id(agg) not in lifted_agg_ids:
                idx = len(inner_agg_exprs)
                copied = agg.unalias().copy()
                if is_internal:
                    copied.meta["spark_internal_agg"] = True
                inner_agg_exprs.append(copied)
                agg_specs.append((agg, None, [("", idx)], is_internal, is_null_pres))
                continue

            template = agg.unalias().copy()
            top_aggs = _liftable_aggregate_units(template)
            if not top_aggs:
                idx = len(inner_agg_exprs)
                inner_agg_exprs.append(agg.unalias().copy())
                agg_specs.append((agg, None, [("", idx)], is_internal, is_null_pres))
                continue

            placeholders: t.List[t.Tuple[str, int]] = []
            for agg_node in top_aggs:
                idx = len(inner_agg_exprs)
                inner_agg_exprs.append(agg_node.copy())
                ph_name = f"__sqlframe_cast_ph_{placeholder_counter}"
                placeholder_counter += 1
                ph_col = exp.column(ph_name, quoted=True)
                if agg_node is template:
                    template = ph_col
                else:
                    agg_node.replace(ph_col)
                placeholders.append((ph_name, idx))
            agg_specs.append((agg, template, placeholders, is_internal, is_null_pres))

        pivot_mode = pivot.args.get("spark_pivot_mode")
        needs_presence = (
            bool(pivot.args.get("spark_pivot"))
            and pivot_mode != "cond_agg"
            and any(
                template is not None and (not is_internal) and (not is_null_pres)
                for _, template, _, is_internal, is_null_pres in agg_specs
            )
        )
        pres_idx: t.Optional[int] = (
            _find_or_add_presence_agg(inner_agg_exprs) if needs_presence else None
        )

        def build_post_projections(
            buckets: t.Sequence[t.Tuple[str, str]],
            agg_aliases: t.Sequence[str],
            _pivot: exp.Pivot = pivot,
            _agg_specs: t.Sequence[
                t.Tuple[exp.Expr, t.Optional[exp.Expr], t.List[t.Tuple[str, int]], bool, bool]
            ] = agg_specs,
            _pivot_mode: t.Optional[str] = pivot_mode,
            _pres_idx: t.Optional[int] = pres_idx,
        ) -> t.Sequence[t.Tuple[exp.Expr, str]]:
            def _raw_expr_for(
                v_alias: str,
                template: t.Optional[exp.Expr],
                placeholders: t.Sequence[t.Tuple[str, int]],
            ) -> exp.Expr:
                if template is None:
                    return exp.column(f"{v_alias}_{agg_aliases[placeholders[0][1]]}", quoted=True)
                expr = template.copy()
                repl_map = {
                    ph_name: exp.column(f"{v_alias}_{agg_aliases[idx]}", quoted=True)
                    for ph_name, idx in placeholders
                }
                if isinstance(expr, exp.Column) and not expr.table and expr.name in repl_map:
                    return repl_map[expr.name].copy()
                for col in list(expr.find_all(exp.Column)):
                    if not col.table and col.name in repl_map:
                        col.replace(repl_map[col.name].copy())
                return expr

            pivot_first_cond: t.Optional[exp.Expr] = None
            if _pres_idx is not None and _pivot_mode != "pivot_first" and buckets:
                first_v = buckets[0][0]
                typeof_conds = [
                    _is_duckdb_pivot_first_type_expr(_raw_expr_for(first_v, template, placeholders))
                    for _, template, placeholders, is_internal, _ in _agg_specs
                    if not is_internal
                ]
                if typeof_conds:
                    pivot_first_cond = typeof_conds[0]
                    for cond in typeof_conds[1:]:
                        pivot_first_cond = exp.and_(pivot_first_cond, cond)

            projections: t.List[t.Tuple[exp.Expr, str]] = []
            for v_alias, pub_prefix in buckets:
                for orig_agg, template, placeholders, is_internal, is_null_pres in _agg_specs:
                    pub_name = _pivot_public_name(_pivot, orig_agg, pub_prefix)
                    raw_expr = _raw_expr_for(v_alias, template, placeholders)
                    if (
                        _pres_idx is not None
                        and template is not None
                        and not is_internal
                        and not is_null_pres
                    ):
                        pres_gt_zero = exp.GT(
                            this=exp.column(f"{v_alias}_{agg_aliases[_pres_idx]}", quoted=True),
                            expression=exp.Literal.number(0),
                        )
                        if _pivot_mode == "pivot_first" or pivot_first_cond is None:
                            expr: exp.Expr = exp.case().when(pres_gt_zero, raw_expr)
                        else:
                            expr = exp.case().when(
                                exp.or_(
                                    pres_gt_zero,
                                    exp.Not(this=exp.Paren(this=pivot_first_cond.copy())),
                                ),
                                raw_expr,
                            )
                    else:
                        expr = raw_expr
                    projections.append((expr, pub_name))
            return projections

        if wrap_pivot_preserving_native(pivot, inner_agg_exprs, build_post_projections):
            lifted_any = True

    return lifted_any


def _aliases_to_mention_once(expression: exp.Expr, unknown: t.Set[int]) -> t.Dict[int, t.Set[str]]:
    """
    The aliases in each SELECT that stand for a value that a CASE should mention only once.

    DuckDB replaces an alias with its value in the rest of the SELECT, such as in ORDER BY.

    Args:
        expression: The query.
        unknown: The IDs of the casts that get a CASE.
    """
    result = {}
    for select in expression.find_all(exp.Select):
        aliases = result[id(select)] = set()
        for projection in select.selects:
            alias, names = projection.alias.lower(), _unqualified_names(projection)
            # DuckDB prefers a column with the same name, such as the one in `CAST(x AS INT) AS x`
            has_case = alias not in names and any(
                id(cast) in unknown for cast in projection.find_all(exp.Cast)
            )
            if has_case or names & aliases or projection.find(*_RUN_PER_MENTION):
                aliases.add(alias)
    return result


def _unqualified_names(value: exp.Expr) -> t.Set[str]:
    return {column.name.lower() for column in value.find_all(exp.Column) if not column.table}


def _truncate(cast: exp.Cast, source: _Type, aliases: t.Set[str]) -> None:
    value = cast.this
    target, depth = _unwrap(cast.to)

    def to_target(number: exp.Expr) -> exp.Expr:
        return type(cast)(this=number, to=target.copy())

    def truncate(number: exp.Expr) -> exp.Expr:
        return to_target(exp.Trunc(this=number))

    def truncate_text(number: exp.Expr) -> exp.Expr:
        """Cast a decimal that was cast to text, which shows all of its digits."""
        if target.this in _THROUGH_DOUBLE:
            # DuckDB 1.2 doesn't always find the nearest double of a decimal, but it does for text
            return truncate(exp.cast(number, exp.DataType.Type.DOUBLE))
        # DuckDB rounds this to the digits before the point, however many there are
        zero = [exp.Literal.string("."), exp.Literal.string(".0")]
        return to_target(exp.func("REPLACE", number, *zero))

    if source and source[1] == depth:
        if source[0] is _Kind.DECIMAL and target.this in _THROUGH_DOUBLE:
            text = exp.DataType.Type.TEXT
            result = _for_each(value, depth, lambda number: truncate_text(exp.cast(number, text)))
        else:
            result = _for_each(value, depth, truncate)
        cast.replace(result)
        return

    # DuckDB only runs the branch for the type that it finds. The other branches have to be valid
    # for that type too, which TRY_CAST makes sure of.
    #
    # If DuckDB would run the value for every mention, the CASE takes it from a list with one item.
    # A cast in the value needs that too, or the SQL multiplies with every cast around another one.
    is_repeatable = not (
        value.find(*_RUN_PER_MENTION, exp.Typeof, exp.Filter) or _unqualified_names(value) & aliases
    )
    operand = value if is_repeatable else exp.column("e")
    brackets = "[]" * depth
    type_name = exp.Typeof(this=operand.copy())
    is_double = type_name.isin(f"FLOAT{brackets}", f"DOUBLE{brackets}")
    is_decimal = exp.Like(this=type_name, expression=exp.Literal.string(f"DECIMAL(%){brackets}"))

    def try_cast(dtype: str) -> exp.Expr:
        return exp.TryCast(
            this=operand.copy(), to=exp.DataType.build(f"{dtype}{brackets}", dialect="duckdb")
        )

    result = (
        exp.case()
        .when(is_double, _for_each(try_cast("DOUBLE"), depth, truncate))
        .when(is_decimal, _for_each(try_cast("TEXT"), depth, truncate_text))
        .else_(type(cast)(this=operand.copy(), to=cast.to.copy()))
    )
    if not is_repeatable:
        # SQLGlot 30.2 can't write LIST_VALUE with a subquery in it, but it leaves the alias alone
        values = _for_each(exp.func("LIST_PACK", value), 1, lambda _: result)
        result = exp.func("LIST_EXTRACT", values, "1")
    cast.replace(result)


def _for_each(value: exp.Expr, depth: int, convert: t.Callable[[exp.Expr], exp.Expr]) -> exp.Expr:
    """Convert a value, or every value in a list."""
    if not depth:
        return convert(value)
    comprehension = exp.Comprehension(
        this=_for_each(exp.column("e"), depth - 1, convert),
        expression=exp.to_identifier("e"),
        iterator=value,
    )
    # SQLGlot 30.2 writes ARRAY(...) instead of [...] for an exp.Array that contains a subquery
    return exp.Bracket(this=exp.Var(this=""), expressions=[comprehension], offset=1)


class _Types:
    """The types of the values in a query, as far as they follow from the query itself."""

    def __init__(self) -> None:
        self._types: t.Dict[int, _Type] = {}
        self._columns: t.Dict[t.Tuple[int, bool], t.Dict[str, t.List[exp.Expr]]] = {}

    def get(self, expression: exp.Expr) -> _Type:
        # This is a loop because the steps of a long DataFrame would need too much recursion
        pending: t.List[t.Tuple[exp.Expr, t.List[exp.Expr]]] = [(expression, [])]
        while pending:
            node, operands = pending.pop()
            if operands:
                self._types[id(node)] = _combine(node, [self._types[id(o)] for o in operands])
            elif id(node) not in self._types:
                type_ = self._types[id(node)] = _own_type(node)
                operands = [] if type_ else self._operands(node)
                if operands:
                    pending.append((node, operands))
                    pending.extend((operand, []) for operand in operands)
        return self._types[id(expression)]

    def _operands(self, node: exp.Expr) -> t.List[exp.Expr]:
        """The expressions that decide the type of another one."""
        if isinstance(node, exp.Column):
            return self._origins(node)
        if isinstance(node, exp.Subquery):
            _, outputs = _outputs(node)
            return outputs[0] if len(outputs) == 1 else []
        if isinstance(node, exp.Case):
            values = [*(if_.args["true"] for if_ in node.args["ifs"]), node.args.get("default")]
        elif isinstance(node, exp.If):
            values = [node.args["true"], node.args.get("false")]
        elif isinstance(node, exp.Array):
            values = node.expressions
        elif isinstance(node, (exp.Bracket, exp.Explode)):
            values = [node.this]
        elif isinstance(node, _SAME_KIND):
            values = [node.this, *node.expressions]
            if isinstance(node, exp.Binary):
                values.append(node.expression)
        else:
            values = []
        return [value for value in values if value]

    def _origins(self, column: exp.Column) -> t.List[exp.Expr]:
        """The expressions that a column gets its values from, if they are part of the query."""
        ancestor = column.find_ancestor(exp.Query, exp.Lambda, exp.Pivot)
        if isinstance(ancestor, exp.Pivot):
            if ancestor.unpivot:
                return []
            parent = ancestor.parent
            if isinstance(parent, (exp.Table, exp.Subquery)):
                pivots = parent.args.get("pivots") or []
                if pivots and pivots[0] is ancestor:
                    if not column.table or column.table.lower() == parent.alias_or_name.lower():
                        key = (id(parent), True)
                        if key not in self._columns:
                            self._columns[key] = _columns(parent, ignore_pivots=True)
                        return self._columns[key].get(column.name.lower(), [])
            return []
        if not isinstance(ancestor, exp.Select):
            return []
        select = ancestor
        from_ = select.args.get("from_")
        sources = [node.this for node in [from_, *(select.args.get("joins") or [])] if node]
        sources += select.args.get("laterals") or []
        if column.table:
            name = column.table.lower()
            sources = [source for source in sources if source.alias_or_name.lower() == name]
        if len(sources) != 1:
            return []
        source = sources[0]
        key = (id(source), False)
        if key not in self._columns:
            self._columns[key] = _columns(source)
        return self._columns[key].get(column.name.lower(), [])


def _own_type(node: exp.Expr) -> _Type:
    """The type of an expression that doesn't depend on the type of another one."""
    if isinstance(node, exp.Literal):
        if node.is_string:
            return (_Kind.OTHER, 0)
        if node.this.isdigit():
            return (_Kind.WHOLE, 0)
        return (_Kind.DOUBLE if "e" in node.this.lower() else _Kind.DECIMAL, 0)
    if isinstance(node, exp.Cast):
        return _data_type(node.to)
    if isinstance(node, (exp.Ceil, exp.Floor, exp.Round)):
        return (_Kind.DECIMAL if node.args.get("decimals") else _Kind.WHOLE, 0)
    if isinstance(node, exp.Array) and not node.expressions:
        return (_Kind.NULL, 1)
    for kind, nodes in _KINDS.items():
        if isinstance(node, nodes):
            return (kind, 0)
    return None


def _unwrap(dtype: exp.DataType) -> t.Tuple[exp.DataType, int]:
    """The type of the values in a list, and the number of lists around them."""
    depth = 0
    # DuckDB's arrays of a fixed size have `values` and aren't lists
    while (
        dtype.this in exp.DataType.ARRAY_TYPES
        and dtype.expressions
        and not dtype.args.get("values")
    ):
        dtype, depth = dtype.expressions[0], depth + 1
    return dtype, depth


def _data_type(dtype: exp.DataType) -> _Type:
    dtype, depth = _unwrap(dtype)
    if dtype.this in _WHOLE_NUMBERS:
        return (_Kind.WHOLE, depth)
    if dtype.this in exp.DataType.FLOAT_TYPES:
        return (_Kind.DOUBLE, depth)
    if dtype.this == exp.DataType.Type.DECIMAL:
        # DECIMAL(10) has no decimals, but DECIMAL has three
        precision_and_scale = [number.name for number in dtype.expressions]
        is_whole = len(precision_and_scale) == 1 or precision_and_scale[1:] == ["0"]
        return (_Kind.WHOLE if is_whole else _Kind.DECIMAL, depth)
    return (_Kind.OTHER, depth)


def _combine(node: exp.Expr, types: t.List[_Type]) -> _Type:
    """The type of an expression that returns one of its operands, or calculates with them."""
    known = {type_ for type_ in types if type_}
    if len(known) < len(set(types)):
        return None
    known = known - {(_Kind.NULL, 0)} or known
    kind, depth = max(known)
    if len(known) > 1 and (kind is _Kind.OTHER or min(known, key=lambda x: x[1])[1] != depth):
        return None
    if isinstance(node, exp.Array):
        depth += 1
    elif isinstance(node, (exp.Bracket, exp.Explode)):
        depth -= 1
    return (kind, depth) if depth >= 0 else None


def _columns(source: exp.Expr, *, ignore_pivots: bool = False) -> t.Dict[str, t.List[exp.Expr]]:
    """The columns of a table or subquery, and the expressions that their values come from."""
    if not ignore_pivots and source.args.get("pivots"):
        return {}
    cte = _find_cte(source) if isinstance(source, exp.Table) else None
    names, outputs = _outputs(cte.this if cte else source)
    for aliases in (cte.alias_column_names if cte else [], source.alias_column_names):
        names[: len(aliases)] = aliases
    columns: t.Dict[str, t.List[exp.Expr]] = {}
    for name, origins in zip(names, outputs):
        name = name.lower()
        columns[name] = [] if name in columns else origins
    return columns


def _outputs(query: exp.Expr) -> t.Tuple[t.List[str], t.List[t.List[exp.Expr]]]:
    """The names of the columns that a query returns, and the expressions that they come from."""
    names: t.List[str] = []
    selects: t.List[t.List[t.Sequence[exp.Expr]]] = []
    queries = [query]
    while queries:
        query = queries.pop().unnest()
        if isinstance(query, exp.SetOperation) and not query.args.get("by_name"):
            queries += [query.expression, query.this]
        elif isinstance(query, exp.Select) and not query.is_star:
            names = names or [projection.alias_or_name for projection in query.expressions]
            selects.append([[projection] for projection in query.expressions])
        elif isinstance(query, exp.Values):
            cells = zip(*(row.expressions for row in query.expressions))
            # There can be thousands of rows, but one value of each type is enough
            selects.append(
                [list({_own_type(c) or id(c): c for c in column}.values()) for column in cells]
            )
        else:
            return [], []
    if len({len(select) for select in selects}) != 1:
        return [], []
    return names, [list(chain.from_iterable(origins)) for origins in zip(*selects)]


def _find_cte(table: exp.Table) -> t.Optional[exp.CTE]:
    """The CTE that a table name stands for, or None if it is a table in the database."""
    name = table.name.lower()
    node: t.Optional[exp.Expr] = None if table.db else table
    while node and node.parent:
        ctes: t.List[exp.CTE] = []
        if isinstance(node, exp.CTE):
            ctes = node.parent.expressions[: node.index]  # It only sees the ones before it
        elif not isinstance(node, exp.With):
            with_ = node.parent.args.get("with_")
            ctes = with_.expressions if with_ else []
        for cte in reversed(ctes):
            if cte.alias.lower() == name:
                return cte
        node = node.parent
    return None
