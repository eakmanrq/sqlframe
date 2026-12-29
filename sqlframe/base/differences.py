"""
Find list functions that can return something else on DuckDB or Postgres than in Spark.

This is for an UPDATE, DELETE or MERGE with a lookup that SQLFrame corrects. Many of these found no
rows before, and could now write the wrong ones. Queries and other statements don't need it.
"""

from __future__ import annotations

import operator
import typing as t

import sqlglot
from sqlglot import exp

from sqlframe.base.lambdas import is_lambda_parameter

if t.TYPE_CHECKING:
    from sqlframe.base.session import _BaseSession

# Marks for a node: why it isn't the same as in Spark, and that the position in a lookup is right.
DIFFERENCE = "difference"
IS_RIGHT = "is_right"

SQLGLOT_VERSION = tuple(
    map(int, sqlglot.__version__.split(".")[:2])  # type: ignore[possibly-missing-attribute]
)

# The order of an array's elements makes no difference for these.
IGNORES_ORDER = (
    exp.ArrayContains,
    exp.ArrayMin,
    exp.ArraySize,
    exp.ArraySort,
    # SQLGlot before 30.25 has another class for sort_array() in SQL.
    getattr(exp, "SortArray", exp.ArraySort),
)

COMPARISONS: t.Dict[t.Type[exp.Expr], t.Callable[[t.Any, t.Any], bool]] = {
    exp.EQ: operator.eq,
    exp.GT: operator.gt,
    exp.GTE: operator.ge,
    exp.LT: operator.lt,
    exp.LTE: operator.le,
    exp.NEQ: operator.ne,
}


def get_difference(
    node: exp.Expr, session: _BaseSession, condition: t.Optional[exp.Expr] = None
) -> t.Optional[str]:
    """
    Get the reason if a function or lookup can return something else than in Spark, and that can
    change the condition that it's in. Without a condition, it's in a value that a statement stores.

    This knows the functions that SQLFrame has for DuckDB and Postgres, but none of other engines.
    """
    if DIFFERENCE in node.meta:
        return node.meta[DIFFERENCE]
    if session._is_duckdb:
        return _get_shared_difference(node, condition) or _get_duckdb_difference(node, condition)
    if session._is_postgres:
        return _get_shared_difference(node, condition) or _get_postgres_difference(node)
    return None


def _get_shared_difference(node: exp.Expr, condition: t.Optional[exp.Expr]) -> t.Optional[str]:
    if _is_wrong_slice(node):
        return "`slice` can return more or fewer elements"

    is_overlap = isinstance(node, exp.ArrayOverlaps) or (
        isinstance(node, exp.GT)
        and isinstance(node.this, exp.ArraySize)
        and _get_name(node.this.this) == "ARRAY_INTERSECT"
    )
    if is_overlap and _is_null_different(node, condition, False):
        return "`arrays_overlap` returns false instead of NULL if an element is NULL"

    position = node.this if isinstance(node, exp.Coalesce) else node
    if isinstance(position, exp.ArrayPosition) or _get_name(position) == "ARRAY_POSITION":
        value = position.expression or position.expressions[-1]
        if not _is_constant(value) and not isinstance(value, exp.Null):
            return "`array_position` finds an element that is NULL if the value is NULL"
        if _is_null_different(node, condition, 0):
            return "`array_position` can return 0 instead of NULL, or NULL instead of 0"

    if isinstance(node, (exp.Greatest, exp.Least, exp.GT, exp.GTE, exp.LT, exp.LTE)):
        if node.this.is_type(exp.DataType.Type.ARRAY):
            return "arrays are in another order if an element is NULL"
    if isinstance(node, exp.Cast) and node.is_type(*exp.DataType.TEXT_TYPES):
        if node.this.is_type(*exp.DataType.NESTED_TYPES):
            return "an array, map or struct looks different as text"
    return None


def _get_postgres_difference(node: exp.Expr) -> t.Optional[str]:
    if isinstance(node, (exp.Concat, exp.DPipe)) and not node.is_type(*exp.DataType.TEXT_TYPES):
        operands = node.flatten() if isinstance(node, exp.DPipe) else node.expressions
        if not all(isinstance(operand, exp.Array) for operand in operands):
            return "`concat` returns the other array instead of NULL if an array is NULL"
    if isinstance(node, exp.ArrayRemove) and not _is_constant(node.expression):
        return "`array_remove` returns an array instead of NULL if the value is NULL"
    if isinstance(node, exp.Bracket) and node.args.get("offset"):
        index = node.expressions[0]
        can_be_negative = not (index.is_int and index.to_py() >= 0)
        if can_be_negative and node.this.is_type(exp.DataType.Type.ARRAY):
            return "a position below 0 doesn't count from the end of the array"

    # Postgres has no arrays of arrays, but arrays with several dimensions.
    if isinstance(node, exp.Bracket) and not _is_slice(node):
        if _is_slice(node.this):
            return "a position in a slice is taken for another dimension of the array"
        is_looked_up = isinstance(node.parent, exp.Bracket) and node.arg_key == "this"
        if node.is_type(exp.DataType.Type.ARRAY) and not is_looked_up:
            return "a row of an array with two dimensions is NULL"
    is_argument = isinstance(node.parent, exp.Func) and not isinstance(node.parent, exp.Cast)
    if is_argument and node.type and node.type.is_type(exp.DataType.Type.ARRAY):
        if any(element.is_type(exp.DataType.Type.ARRAY) for element in node.type.expressions):
            return "a function gets all elements of an array with two dimensions"
    return None


def _get_duckdb_difference(node: exp.Expr, condition: t.Optional[exp.Expr]) -> t.Optional[str]:
    name = _get_name(node)
    if isinstance(node, exp.Reduce) and (node.args.get("finish") or not node.args.get("initial")):
        return "SQLFrame doesn't pass the initial value and the finish function of `aggregate` on"
    if isinstance(node, exp.GenerateSeries) or name == "GENERATE_SERIES":
        if _can_count_down(node):
            return "`sequence` returns no elements if it would have to count down"
    if isinstance(node, exp.ArrayPrepend) and not node.args.get("null_propagation"):
        return "`array_prepend` returns an array instead of NULL if the array is NULL"
    if isinstance(node, exp.Flatten):
        return "`flatten` leaves out an array that is NULL instead of returning NULL"
    if isinstance(node, exp.ArrayContains) and _can_have_null(node.this):
        if _is_null_different(node, condition, False):
            return "`array_contains` returns false instead of NULL if an element is NULL"
    if isinstance(node, exp.Bracket) and isinstance(node.this, exp.ArraySort):
        is_last = node.args.get("offset") and _get_constant(node.expressions[0]) == -1
        if is_last and _can_have_null(node.this.this):
            return "`array_max` returns NULL if an element is NULL"
    if isinstance(node, exp.ArrayToString) and _is_null_different(node, condition, ""):
        return "`array_join` can return NULL instead of an empty text"
    if isinstance(node, exp.ArrayRemove):
        if not _is_constant(node.expression) and not node.args.get("null_propagation"):
            return "`array_remove` returns an array instead of NULL if the value is NULL"
        if SQLGLOT_VERSION < (30, 34) and _can_have_null(node.this):
            return "`array_remove` also removes elements that are NULL before SQLGlot 30.34"

    if isinstance(node, exp.ArraySort) and node.expression and not _is_order_ignored(node):
        return "SQLFrame doesn't pass the comparator of `array_sort` on"
    if isinstance(node, exp.ArrayDistinct):
        import duckdb

        if not _is_order_ignored(node):
            return "`array_distinct` returns the elements in another order"
        if duckdb.__version__.startswith("1.2.") and _can_have_null(node.this):
            return "`array_distinct` leaves out NULL before DuckDB 1.3"
    if name == "LIST_DISTINCT" and _get_name(node.expressions[0]) == "LIST_CONCAT":
        return "`array_union` returns the elements in another order and ignores NULL"
    if isinstance(node, (exp.ArrayExcept, exp.ArrayIntersect)):
        if isinstance(node, exp.ArrayExcept):
            loses_null = _can_have_null(node.this)
        else:
            loses_null = not _is_constant(node.expressions[1])
        if not _is_order_ignored(node) or (
            loses_null and not isinstance(node.parent, exp.ArrayContains)
        ):
            function = node.sql_name().lower()
            return f"`{function}` returns the elements in another order and ignores NULL"
    return None


def _get_name(node: t.Optional[exp.Expr]) -> str:
    """Get the name of a function that SQLGlot has no class for."""
    return node.name.upper() if isinstance(node, exp.Anonymous) else ""


def _get_constant(node: exp.Expr) -> t.Any:
    is_constant = isinstance(node, exp.Boolean) or node.is_string or node.is_number
    return node.to_py() if is_constant else None


def _is_constant(node: exp.Expr) -> bool:
    if isinstance(node, exp.Array):
        return all(map(_is_constant, node.expressions))
    return _get_constant(node) is not None


def _can_have_null(array: exp.Expr) -> bool:
    return not (isinstance(array, (exp.ArrayCompact, exp.MapKeys)) or _is_constant(array))


def _can_count_down(series: exp.Expr) -> bool:
    """Whether a series has no step of its own, and its end can be below its start."""
    arguments = series.expressions or [series.args.get(x) for x in ("start", "end", "step")]
    start, stop, step = [*arguments, None][:3]
    if step and step != exp.Literal.number(1):
        return False
    if start and stop and start.is_int and stop.is_int:
        return start.to_py() > stop.to_py()
    return True


def _is_null_different(part: exp.Expr, condition: t.Optional[exp.Expr], other: t.Any) -> bool:
    """
    Whether a condition or value can change if a part of it is NULL instead of `other`, or the other
    way around.

    A condition doesn't if the part is false and only combined with AND and OR, for example. That
    includes a number or text in a comparison that is false, such as `0 > 1`.
    """
    while part is not condition:
        parent = part.parent
        if not parent:
            return True
        if isinstance(parent, exp.Coalesce) and part.arg_key == "this":
            default = _get_constant(parent.expressions[0])
            return type(default) is not type(other) or default != other
        if other is not False:
            compare = COMPARISONS.get(type(parent)) if part.arg_key == "this" else None
            limit = _get_constant(parent.expression) if compare else None
            if not compare or type(limit) is not type(other) or compare(other, limit):
                return True
            other = False
        elif isinstance(parent, exp.If):
            return part.arg_key != "this"
        elif isinstance(parent, exp.Lambda):
            return not isinstance(parent.parent, exp.ArrayFilter)
        elif isinstance(parent, (exp.Having, exp.Join, exp.Where)):
            return False
        elif not isinstance(parent, (exp.And, exp.Or, exp.Paren)) and not (
            isinstance(parent, exp.EQ) and parent.expression == exp.true()
        ):
            return True
        part = parent
    return False


def _is_order_ignored(array: exp.Expr) -> bool:
    """Whether the order of an array's elements makes no difference for the function that gets it."""
    while isinstance(array.parent, (exp.ArrayAppend, exp.Case, exp.If, exp.Paren)):
        array = array.parent
    function = array.parent
    if isinstance(function, exp.ArraySort) and function.expression:
        return False
    return array.arg_key in ("this", "expressions") and (
        isinstance(function, IGNORES_ORDER) or _get_name(function) == "LIST_SORT"
    )


def _is_slice(node: exp.Expr) -> bool:
    """Whether this is a slice such as `a[1:3]`."""
    return isinstance(node, exp.Bracket) and isinstance(node.expressions[0], exp.Slice)


def _is_wrong_slice(node: exp.Expr) -> bool:
    """
    Whether this is `slice(array, start, length)` and something reads more than its beginning.

    SQLFrame writes it with `start + length` as the end, which is one element too many.
    """
    arguments = node.expressions[1:]
    if _is_slice(node):
        arguments = [node.expressions[0].this, node.expressions[0].expression]
    elif _get_name(node) != "LIST_SLICE":
        # SQLGlot takes the length for the end before 30.22.
        return isinstance(node, exp.ArraySlice) and not node.args.get("is_length")
    start, end = arguments[0], arguments[-1].unnest()
    if not isinstance(end, exp.Add) or end.this != start:
        return False

    while isinstance(node.parent, exp.Paren):
        node = node.parent
    lookup, length = node.parent, end.expression
    if not isinstance(lookup, exp.Bracket) or node.arg_key != "this":
        return True
    index = lookup.expressions[0]
    if not (index.is_int and length.is_int and start.is_int and start.to_py() > 0):
        return True
    return not 0 <= index.to_py() - (lookup.args.get("offset") or 0) < length.to_py()


def mark_positions_of_lambdas(query: exp.Expr) -> None:
    """
    Mark what the lambdas of a statement do with the position that DuckDB passes to them.

    DuckDB counts it from 1, like the positions in arrays, so that `other[i]`, `other[i + 1]` and
    `other[i - 1]` are right as they are. Everything else isn't the same as in Spark.
    """
    for function in query.find_all(exp.ArrayFilter, exp.Transform):
        lambda_ = function.expression
        if not isinstance(lambda_, exp.Lambda) or len(lambda_.expressions) < 2:
            continue
        name = lambda_.expressions[1].name
        for identifier in lambda_.this.find_all(exp.Identifier):
            position, scope = identifier, identifier.find_ancestor(exp.Lambda)
            while scope and name not in [parameter.name for parameter in scope.expressions]:
                scope = scope.find_ancestor(exp.Lambda)
            if identifier.name != name or scope is not lambda_:
                continue
            if isinstance(position.parent, exp.Column):
                if not is_lambda_parameter(position.parent):
                    continue
                position = position.parent
            elif position.arg_key == "alias" or isinstance(position.parent, exp.PropertyEQ):
                continue  # The name of a struct's field

            sum_ = position.parent
            if (
                isinstance(sum_, (exp.Add, exp.Sub))
                and position.arg_key == "this"
                and sum_.expression.is_int
                and sum_.expression.to_py() * (-1 if isinstance(sum_, exp.Sub) else 1) >= -1
            ):
                position = sum_
            while isinstance(position.parent, exp.Paren):
                position = position.parent
            lookup = position.parent
            if (
                isinstance(lookup, exp.Bracket)
                and position.arg_key == "expressions"
                and lookup.this.is_type(exp.DataType.Type.ARRAY)
                and not lookup.args.get("offset")
            ):
                lookup.meta[IS_RIGHT] = True
            else:
                function.meta[DIFFERENCE] = (
                    "DuckDB counts the position that it passes to a lambda from 1 instead of 0"
                )
