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

from sqlframe.base.readerwriter import _BaseDataFrameReader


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
# Spark casts a decimal to these types through a double, which can round a very long fraction up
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


def truncate_integer_casts(expression: exp.Expr, by_default: bool = True) -> exp.Expr:
    """
    Make the casts to whole numbers in a query for DuckDB cut off the fraction, as Spark does.

    Args:
        expression: The query. It is copied if it has to change.
        by_default: Whether to change the casts that have no `truncates` argument.
    """
    types = _Types()
    changes = []
    for position, cast in enumerate(expression.find_all(exp.Cast)):
        if type(cast) not in (exp.Cast, exp.TryCast) or not cast.args.get("truncates", by_default):
            continue
        target, depth = _unwrap(cast.to)
        if target.this not in _WHOLE_NUMBERS or _is_reader_cast(cast):
            continue
        source = types.get(cast.this)
        if source == (_Kind.NULL, 0) or (depth and cast.this.find(exp.Query)):
            continue  # SQLGlot 30.2 can't write a list that is made from a subquery
        if source is None or source[0] in (_Kind.DECIMAL, _Kind.DOUBLE) or source[1] != depth:
            changes.append((position, source))
    if not changes:
        return expression

    expression = expression.copy()
    casts = list(expression.find_all(exp.Cast))
    for position, source in reversed(changes):  # A cast inside of another one goes first
        _truncate(casts[position], source)
    return expression


def _is_reader_cast(cast: exp.Cast) -> bool:
    """Whether a reader added this cast to apply a schema. Spark doesn't cut off fractions there."""
    column = cast.this
    return (
        isinstance(column, exp.Column) and column.table == _BaseDataFrameReader._LOAD_SOURCE_ALIAS
    )


def _truncate(cast: exp.Cast, source: _Type) -> None:
    value = cast.this
    target, depth = _unwrap(cast.to)

    def to_target(number: exp.Expr) -> exp.Expr:
        return type(cast)(this=number, to=target.copy())

    def truncate(number: exp.Expr) -> exp.Expr:
        return to_target(exp.Trunc(this=number))

    def truncate_through_double(number: exp.Expr) -> exp.Expr:
        return truncate(exp.cast(number, exp.DataType.Type.DOUBLE))

    def truncate_text(number: exp.Expr) -> exp.Expr:
        # DuckDB rounds this to the digits before the point, however many there are
        zero = [exp.Literal.string("."), exp.Literal.string(".0")]
        return to_target(exp.func("REPLACE", number, *zero))

    if source and source[1] == depth:
        is_exact = source[0] is _Kind.DOUBLE or target.this not in _THROUGH_DOUBLE
        cast.replace(_for_each(value, depth, truncate if is_exact else truncate_through_double))
        return

    # Only the branch for the type that DuckDB finds remains in its plan. The other branches have to
    # be valid for that type too, which TRY_CAST makes sure of.
    is_nested = value.find(exp.Typeof) and not value.find(exp.Query)
    operand = exp.column("e") if is_nested else value
    brackets = "[]" * depth
    type_name = exp.Typeof(this=operand.copy())
    is_double = type_name.isin(f"FLOAT{brackets}", f"DOUBLE{brackets}")
    is_decimal = exp.Like(this=type_name, expression=exp.Literal.string(f"DECIMAL(%){brackets}"))

    def try_cast(dtype: str) -> exp.Expr:
        return exp.TryCast(
            this=operand.copy(), to=exp.DataType.build(f"{dtype}{brackets}", dialect="duckdb")
        )

    doubles = _for_each(try_cast("DOUBLE"), depth, truncate)
    if target.this in _THROUGH_DOUBLE:
        result = exp.case().when(exp.or_(is_double, is_decimal), doubles)
    else:
        decimals = _for_each(try_cast("TEXT"), depth, truncate_text)
        result = exp.case().when(is_double, doubles).when(is_decimal, decimals)
    result = result.else_(type(cast)(this=operand.copy(), to=cast.to.copy()))
    if is_nested:
        # Mention the value only once, or the SQL multiplies with every cast inside of another one
        result = exp.func("LIST_EXTRACT", _for_each(exp.array(value), 1, lambda _: result), "1")
    cast.replace(result)


def _for_each(value: exp.Expr, depth: int, convert: t.Callable[[exp.Expr], exp.Expr]) -> exp.Expr:
    """Convert a value, or every value in a list."""
    if not depth:
        return convert(value)
    return exp.Array(
        expressions=[
            exp.Comprehension(
                this=_for_each(exp.column("e"), depth - 1, convert),
                expression=exp.to_identifier("e"),
                iterator=value,
            )
        ]
    )


class _Types:
    """The types of the values in a query, as far as they follow from the query itself."""

    def __init__(self) -> None:
        self._types: t.Dict[int, _Type] = {}
        self._columns: t.Dict[int, t.Dict[str, t.List[exp.Expr]]] = {}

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
        select = column.find_ancestor(exp.Query, exp.Lambda)
        if not isinstance(select, exp.Select):
            return []
        from_ = select.args.get("from_")
        sources = [node.this for node in [from_, *(select.args.get("joins") or [])] if node]
        sources += select.args.get("laterals") or []
        if column.table:
            name = column.table.lower()
            sources = [source for source in sources if source.alias_or_name.lower() == name]
        if len(sources) != 1:
            return []
        source = sources[0]
        if id(source) not in self._columns:
            self._columns[id(source)] = _columns(source)
        return self._columns[id(source)].get(column.name.lower(), [])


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


def _columns(source: exp.Expr) -> t.Dict[str, t.List[exp.Expr]]:
    """The columns of a table or subquery, and the expressions that their values come from."""
    if source.args.get("pivots"):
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
