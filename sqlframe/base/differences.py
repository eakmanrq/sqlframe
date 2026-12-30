"""
Find list functions that can return something else on DuckDB or Postgres than in Spark.

This is for an UPDATE, DELETE or MERGE with a lookup that SQLFrame corrects. Many of these found no
rows before, and could now write the wrong ones. Queries and other statements don't need it.
"""

from __future__ import annotations

import operator
import re
import typing as t
from functools import lru_cache

import sqlglot
from sqlglot import exp

from sqlframe.base.lambdas import is_lambda_parameter

if t.TYPE_CHECKING:
    from sqlframe.base.session import _BaseSession

ARRAY = exp.DataType.Type.ARRAY

# Marks for a node: why it isn't the same as in Spark, that the position in a lookup is right, and
# the limit that split() ignores.
DIFFERENCE = "difference"
IS_RIGHT = "is_right"
IGNORED_LIMIT = "ignored_limit"

SQLGLOT_VERSION = tuple(
    map(int, sqlglot.__version__.split(".")[:2])  # type: ignore[possibly-missing-attribute]
)

# SQLGlot before 30.25 has another class for sort_array() in SQL.
SORT_ARRAY = getattr(exp, "SortArray", exp.ArraySort)

COMPARISONS: t.Dict[t.Type[exp.Expr], t.Callable[[t.Any, t.Any], bool]] = {
    exp.EQ: operator.eq,
    exp.GT: operator.gt,
    exp.GTE: operator.ge,
    exp.LT: operator.lt,
    exp.LTE: operator.le,
    exp.NEQ: operator.ne,
}
# These depend on which value, or which element of an array, comes first in a sorted list.
SORTS_VALUES = (
    *(exp.GT, exp.GTE, exp.LT, exp.LTE, exp.Greatest, exp.Least),
    *(exp.Max, exp.Min, exp.Ordered),
)
SORTS_ELEMENTS = (exp.ArrayMax, exp.ArrayMin, exp.ArraySort, SORT_ARRAY)
# The order of an array's elements makes no difference for these.
IGNORES_ORDER = (exp.ArrayContains, exp.ArraySize, *SORTS_ELEMENTS)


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
        return _get_shared_difference(node, condition) or _get_postgres_difference(node, condition)
    return None


def _get_shared_difference(node: exp.Expr, condition: t.Optional[exp.Expr]) -> t.Optional[str]:
    name = _get_name(node)
    if _is_wrong_slice(node):
        return "`slice` can return more or fewer elements"
    if isinstance(node, exp.RegexpSplit) or name == "REGEXP_SPLIT_TO_ARRAY":
        limit = node.meta.get(IGNORED_LIMIT, 0)
        if not isinstance(limit, int) or (
            limit > 0 and _get_position(node) not in range(limit - 1)
        ):
            return "SQLFrame ignores the limit of `split`"
        if _can_match_nothing(node.expression or node.expressions[1]):
            return "`split` returns one element less if the pattern can match an empty text"

    is_overlap = isinstance(node, exp.ArrayOverlaps) or (
        isinstance(node, exp.GT)
        and isinstance(node.this, exp.ArraySize)
        and _get_name(node.this.this) == "ARRAY_INTERSECT"
    )
    if is_overlap and _can_change(node, condition, False, None):
        return "`arrays_overlap` returns false instead of NULL if an element is NULL"
    if isinstance(node, exp.ArrayContains) and _can_have_null(node.this):
        if _can_change(node, condition, False, None):
            return "`array_contains` returns false instead of NULL if an element is NULL"
    if isinstance(node, exp.Exists) and isinstance(node.expression, exp.Lambda):
        parameters = [] if _can_have_null(node.this) else node.expression.expressions
        if _can_be_null(node.expression.this, never_null=[x.name for x in parameters]):
            if _can_change(node, condition, False, None):
                return "`exists` returns false instead of NULL if its condition is NULL"

    position = node.this if isinstance(node, exp.Coalesce) else node
    if isinstance(position, exp.ArrayPosition) or _get_name(position) == "ARRAY_POSITION":
        value = position.expression or position.expressions[-1]
        if not _is_constant(value) and not isinstance(value, exp.Null):
            return "`array_position` finds an element that is NULL if the value is NULL"
        if _can_change(node, condition, 0, None):
            return "`array_position` can return 0 instead of NULL, or NULL instead of 0"

    if isinstance(node, (exp.ArrayAgg, exp.ArrayUniqueAgg)):
        value = node.this.expressions[0] if isinstance(node.this, exp.Distinct) else node.this
        can_be_null = _can_be_null(value) and not _is_null_filtered(value)
        if can_be_null and isinstance(node, exp.ArrayAgg) and not node.args.get("nulls_excluded"):
            return "`collect_list` and `collect_set` keep values that are NULL"
        if (can_be_null or _can_be_empty(node)) and _can_change(node, condition, None, []):
            return "`collect_list` and `collect_set` return NULL instead of an empty array"

    sorts_arrays = isinstance(node, SORTS_VALUES) and node.this.is_type(ARRAY)
    if isinstance(node, SORTS_ELEMENTS) or name == "LIST_SORT":
        sorts_arrays = _has_arrays(node.expressions[0] if name else node.this)
    if sorts_arrays:
        return "arrays are in another order if an element is NULL"
    if isinstance(node, exp.Cast) and node.is_type(*exp.DataType.TEXT_TYPES):
        if node.this.is_type(*exp.DataType.NESTED_TYPES):
            return "an array, map or struct looks different as text"
    return None


def _get_postgres_difference(node: exp.Expr, condition: t.Optional[exp.Expr]) -> t.Optional[str]:
    if isinstance(node, (exp.Concat, exp.DPipe)) and not node.is_type(*exp.DataType.TEXT_TYPES):
        operands = node.flatten() if isinstance(node, exp.DPipe) else node.expressions
        if not all(isinstance(operand, exp.Array) for operand in operands):
            return "`concat` returns the other array instead of NULL if an array is NULL"
    if isinstance(node, exp.ConcatWs) and any(x.is_type(ARRAY) for x in node.expressions):
        return "`concat_ws` doesn't join the elements of an array"
    if isinstance(node, exp.ArrayRemove) and not _is_constant(node.expression):
        return "`array_remove` returns an array instead of NULL if the value is NULL"
    if isinstance(node, exp.GenerateSeries) and not isinstance(node.parent, exp.Table):
        return "`sequence` returns rows instead of an array"
    if isinstance(node, exp.ArraySize) and SQLGLOT_VERSION < (30, 33):
        if not _has_element(node.this) and _can_change(node, condition, None, 0):
            return "`size` returns NULL for an empty array before SQLGlot 30.33"

    # Without a class in SQLGlot, SQLFrame writes array_contains() as `value = ANY(array)`.
    if isinstance(node, exp.EQ) and _get_name(node.expression) == "ANY":
        if _can_be_null(node.this) and not _has_element(node.expression.expressions[0]):
            if _can_change(node, condition, False, None):
                return "`array_contains` returns false for an empty array if the value is NULL"
    if isinstance(node, exp.ArrayFilter):
        if _can_be_null(node.this) and _can_change(node, condition, [], None):
            return "`filter` returns an empty array instead of NULL if the array is NULL"
    if isinstance(node, (exp.ArrayContains, exp.Exists)) and node.expression:
        if _can_be_null(node.this) and _can_change(node, condition, False, None):
            return f"`{node.sql_name().lower()}` returns false instead of NULL if the array is NULL"

    if isinstance(node, exp.Bracket) and _get_offset(node):
        index = node.expressions[0]
        can_be_negative = not (index.is_int and index.to_py() >= 0)
        if can_be_negative and node.this.is_type(ARRAY):
            return "a position below 0 doesn't count from the end of the array"

    # Postgres has no arrays of arrays, but arrays with several dimensions.
    if isinstance(node, exp.Bracket) and not _is_slice(node):
        if _is_slice(node.this):
            return "a position in a slice is taken for another dimension of the array"
        is_looked_up = isinstance(node.parent, exp.Bracket) and node.arg_key == "this"
        if node.is_type(ARRAY) and not is_looked_up:
            return "a row of an array with two dimensions is NULL"
    is_argument = isinstance(node.parent, exp.Func) and not isinstance(node.parent, exp.Cast)
    if is_argument and node.is_type(ARRAY) and _has_arrays(node):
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
    if isinstance(node, exp.ArrayInsert) and node.args["position"] != exp.Literal.number(1):
        return "`array_insert` doesn't fill the positions after the end of the array with NULL"
    if isinstance(node, exp.Flatten):
        return "`flatten` leaves out an array that is NULL instead of returning NULL"
    if name == "MAP_CONCAT":
        return "`map_concat` leaves out a map that is NULL instead of returning NULL"
    if isinstance(node, exp.Lateral) and node.args.get("outer") and SQLGLOT_VERSION < (30, 32):
        return "`LATERAL VIEW OUTER` leaves out rows with an empty array before SQLGlot 30.32"
    if isinstance(node, exp.ArraysZip) and not any(map(_has_element, node.expressions)):
        if _can_change(node, condition, [{}], []):
            return "`arrays_zip` returns one element if all arrays are empty"
    if isinstance(node, exp.ConcatWs) and any(x.is_type(ARRAY) for x in node.expressions):
        if _get_duckdb_version() < (2,):
            return "`concat_ws` doesn't join the elements of an array before DuckDB 2.0"
    if isinstance(node, exp.ArrayContains) and not _has_element(node.this):
        if _get_duckdb_version() >= (2, 0, 1) and _can_be_null(node.expression):
            if _can_change(node, condition, False, None):
                return "`array_contains` returns false for an empty array if the value is NULL"
    if isinstance(node, exp.Bracket) and isinstance(node.this, exp.ArraySort):
        is_last = node.args.get("offset") and _get_constant(node.expressions[0]) == -1
        if is_last and _can_have_null(node.this.this):
            return "`array_max` returns NULL if an element is NULL"
    if isinstance(node, exp.ArrayToString) and _can_change(node, condition, None, ""):
        return "`array_join` can return NULL instead of an empty text"
    if isinstance(node, exp.ArrayRemove):
        if not _is_constant(node.expression) and not node.args.get("null_propagation"):
            return "`array_remove` returns an array instead of NULL if the value is NULL"
        if SQLGLOT_VERSION < (30, 34) and _can_have_null(node.this):
            return "`array_remove` also removes elements that are NULL before SQLGlot 30.34"

    if isinstance(node, exp.RegexpSplit) and _get_constant(node.expression) == "":
        if _get_duckdb_version() >= (2, 0, 1) and _can_change(node, condition, [], [""]):
            return "`split` returns no elements for an empty text"
    if isinstance(node, exp.RegexpExtractAll) and _can_have_empty_group(node):
        if _can_change(node, condition, [None], [""]):
            return "`regexp_extract_all` returns NULL for a group that matches nothing"
    if isinstance(node, exp.JSONKeys) and _can_change(node, condition, [], None):
        return "`json_object_keys` returns an empty array instead of NULL without an object"
    if name == "JSON_ARRAY_LENGTH" and _can_change(node, condition, 0, None):
        return "`json_array_length` returns 0 instead of NULL without an array"
    if isinstance(node, (exp.JSONExtract, exp.JSONExtractScalar)):
        if "*" in node.expression.sql():
            return "`get_json_object` returns an array if the path has a `*`"

    if isinstance(node, exp.ArraySort) and node.expression and not _is_order_ignored(node):
        return "SQLFrame doesn't pass the comparator of `array_sort` on"
    if isinstance(node, SORT_ARRAY) and not isinstance(node, exp.ArraySort):
        if _can_have_null(node.this) and not _is_order_ignored(node):
            return "`sort_array` in SQL puts NULL last before SQLGlot 30.25"
    if isinstance(node, exp.ArrayDistinct):
        if not _is_order_ignored(node):
            return "`array_distinct` returns the elements in another order"
        if _can_have_null(node.this):
            if _get_duckdb_version() < (1, 3):
                return "`array_distinct` leaves out NULL before DuckDB 1.3"
            if not _is_null_added(node):
                return "`array_distinct` in SQL leaves out NULL"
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


@lru_cache(maxsize=None)
def _get_duckdb_version() -> t.Tuple[int, ...]:
    import duckdb

    return tuple(map(int, re.findall(r"\d+", duckdb.__version__)[:3]))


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


def _can_be_null(value: exp.Expr, never_null: t.Collection[str] = ()) -> bool:
    """Whether a value can be NULL, except for parameters of a lambda that never are."""
    if isinstance(value, exp.Coalesce):
        return all(_can_be_null(x, never_null) for x in (value.this, *value.expressions))
    if isinstance(value, (exp.Connector, exp.Not, exp.Paren, *COMPARISONS)):
        return any(_can_be_null(x, never_null) for x in value.iter_expressions())
    if isinstance(value, (exp.Identifier, exp.Pseudocolumn)):
        return value.name not in never_null
    return not (_is_constant(value) or isinstance(value, (exp.Array, exp.Is, exp.NullSafeEQ)))


def _can_have_null(array: exp.Expr) -> bool:
    """Whether an element of an array can be NULL."""
    if isinstance(array, exp.Array):
        return any(map(_can_be_null, array.expressions))
    return not isinstance(array, (exp.ArrayCompact, exp.JSONKeys, exp.MapKeys, exp.RegexpSplit))


def _has_element(array: exp.Expr) -> bool:
    """Whether an array is never empty. SQLFrame only knows that if a statement lists the elements."""
    return isinstance(array, exp.Array) and bool(array.expressions)


def _has_arrays(array: exp.Expr) -> bool:
    return bool(array.type) and any(x.is_type(ARRAY) for x in array.type.expressions)


def _is_null_filtered(value: exp.Expr) -> bool:
    """Whether the query around a value leaves out the rows where it's NULL."""
    select = value.find_ancestor(exp.Select)
    where = select.args.get("where") if select else None
    is_null = exp.Is(this=value.copy(), expression=exp.Null())

    def filters_null(condition: exp.Expr) -> bool:
        condition = condition.unnest()
        if isinstance(condition, exp.And):
            return filters_null(condition.this) or filters_null(condition.expression)
        return isinstance(condition, exp.Not) and condition.this.unnest() == is_null

    return bool(where) and filters_null(where.this)


def _can_be_empty(aggregate: exp.Expr) -> bool:
    """Whether an aggregate function can get no rows."""
    if isinstance(aggregate.parent, exp.Window):
        return bool(aggregate.parent.args.get("spec"))
    select = aggregate.find_ancestor(exp.Select)
    is_grouped = select and select.args.get("group")
    return isinstance(aggregate.parent, exp.Filter) or not is_grouped


def _can_count_down(series: exp.Expr) -> bool:
    """Whether a series has no step of its own, and its end can be below its start."""
    arguments = series.expressions or [series.args.get(x) for x in ("start", "end", "step")]
    start, stop, step = [*arguments, None][:3]
    if step and step != exp.Literal.number(1):
        return False
    if start and stop and start.is_int and stop.is_int:
        return start.to_py() > stop.to_py()
    return True


def _can_match_nothing(pattern: exp.Expr) -> bool:
    """Whether a pattern such as `,?` can match an empty text. An empty pattern is an exception."""
    text = _get_constant(pattern)
    try:
        return text != "" and any(not match.group() for match in re.finditer(text, "a"))
    except (TypeError, re.error):
        return True


def _can_have_empty_group(function: exp.RegexpExtractAll) -> bool:
    """Whether a pattern can match without the group that is extracted, as in `(a)(b)?`."""
    pattern, group = _get_constant(function.expression), function.args.get("group")
    if group and _get_constant(group) == 0:
        return False
    return not pattern or bool(re.search(r"\)[?*{]|\|", pattern))


def _can_change(
    part: exp.Expr, condition: t.Optional[exp.Expr], result: t.Any, expected: t.Any
) -> bool:
    """
    Whether a condition or value can change if a part of it is `result` instead of `expected`.

    `size(x) > 1` doesn't if `x` is NULL instead of an empty array, for example: a condition that
    is NULL selects no rows, like one that is false.
    """
    while result != expected:
        if part is condition or _selects(part):
            return result is True or expected is True
        function = part.parent
        call = _get_call(function, part) if function else None
        if not function or not call:
            return True
        try:
            result, expected = call(result), call(expected)
        except TypeError:  # The types of a comparison don't match.
            return True
        part = function
    return False


def _selects(part: exp.Expr) -> bool:
    """Whether something is only done if this part is true, so that false is the same as NULL."""
    parent = part.parent
    if isinstance(parent, exp.If):
        is_value = isinstance(parent.parent, exp.Case) and parent.parent.this
        return part.arg_key == "this" and not is_value
    if isinstance(parent, exp.Lambda):
        return isinstance(parent.parent, (exp.ArrayFilter, exp.Exists))
    return isinstance(parent, (exp.Having, exp.Join, exp.Where))


def _get_call(function: exp.Expr, argument: exp.Expr) -> t.Optional[t.Callable[[t.Any], t.Any]]:
    """Get what a function does with the value of an argument, if that's known."""
    is_first, call = argument.arg_key == "this", None
    if isinstance(function, (exp.And, exp.Or, exp.Paren)) or (
        isinstance(function, (exp.Filter, exp.Window)) and is_first
    ):
        return lambda value: value
    if isinstance(function, exp.Coalesce) and is_first:
        default = _get_constant(function.expressions[0])
        return None if default is None else lambda value: default if value is None else value

    if isinstance(function, exp.Not):
        call = operator.not_
    elif isinstance(function, exp.ArraySize):
        call = len
    elif isinstance(function, exp.Bracket) and is_first and not _is_slice(function):
        call = lambda array: array[0] if array else None
    elif type(function) in COMPARISONS:
        compare = COMPARISONS[type(function)]
        other = _get_constant(function.expression if is_first else function.this)
        if other is not None:
            call = lambda value: compare(value, other) if is_first else compare(other, value)
    return call and (lambda value: None if value is None else call(value))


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


def _is_null_added(distinct: exp.ArrayDistinct) -> bool:
    """Whether this is from SQLFrame's array_distinct(), which adds NULL again if it was there."""
    case = distinct.find_ancestor(exp.Case)
    positions = case.args["ifs"][0].this.find_all(exp.Anonymous) if case else []
    array_and_null = [distinct.this, exp.Null()]
    return any(position.expressions == array_and_null for position in positions)


def _get_offset(lookup: exp.Bracket) -> int:
    """Get the number of the first position. SQLGlot 30.41 stores it in another place for SQL."""
    return lookup.args.get("offset") or lookup.args.get("source_offset") or 0


def _get_position(array: exp.Expr) -> t.Optional[int]:
    """Get the position, counted from 0, if only one element of an array is read."""
    while isinstance(array.parent, exp.Paren):
        array = array.parent
    lookup = array.parent
    if not isinstance(lookup, exp.Bracket) or array.arg_key != "this":
        return None
    index = lookup.expressions[0]
    return index.to_py() - _get_offset(lookup) if index.is_int else None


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
    length = end.expression
    if not (length.is_int and start.is_int and start.to_py() > 0):
        return True
    return _get_position(node) not in range(length.to_py())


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
                and lookup.this.is_type(ARRAY)
                and not lookup.args.get("offset")
            ):
                lookup.meta[IS_RIGHT] = True
            else:
                function.meta[DIFFERENCE] = (
                    "DuckDB counts the position that it passes to a lambda from 1 instead of 0"
                )
