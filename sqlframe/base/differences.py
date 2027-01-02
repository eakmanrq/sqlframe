"""
Find list functions, comparisons of structs, casts, substrings and divisions that can return
something else on DuckDB or Postgres than in Spark.

This is for an UPDATE, DELETE or MERGE with a lookup that SQLFrame corrects. Many of these found no
rows before, and could now write the wrong ones. Queries and other statements don't need it.
"""

from __future__ import annotations

import datetime
import itertools
import math
import operator
import re
import struct
import typing as t
from functools import lru_cache

import sqlglot
from sqlglot import exp

from sqlframe.base.lambdas import _parameter_id, is_lambda_parameter

if t.TYPE_CHECKING:
    from sqlframe.base.session import _BaseSession

TYPE = exp.DataType.Type
ARRAY = TYPE.ARRAY

# Marks for a node: why it isn't the same as in Spark, that a cast or the position in a lookup is
# right, and the limit that split() ignores.
DIFFERENCE = "difference"
UNVERIFIED_FUNCTION = "unverified_function"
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
    *(exp.Between, exp.GT, exp.GTE, exp.LT, exp.LTE, exp.Greatest, exp.Least),
    *(exp.Max, exp.Min, exp.Ordered),
)
SORTS_ELEMENTS = (exp.ArrayMax, exp.ArrayMin, exp.ArraySort, SORT_ARRAY)
# The order of an array's elements makes no difference for these.
IGNORES_ORDER = (exp.ArrayContains, exp.ArraySize, *SORTS_ELEMENTS)

TEXTS, INTEGERS = exp.DataType.TEXT_TYPES, exp.DataType.INTEGER_TYPES
# SQLGlot doesn't know that these return text.
RETURNS_TEXT = (
    *(exp.JSONExtractScalar, exp.Left, exp.Pad, exp.RegexpExtract, exp.RegexpReplace),
    *(exp.Right, exp.SplitPart),
)
# DuckDB, Postgres or Spark has a double for these, but SQLGlot finds an int or no type.
RETURNS_DOUBLE = (exp.Ceil, exp.Floor, exp.Sign)
CHOOSES = (exp.Case, exp.Coalesce, exp.Greatest, exp.If, exp.Least)
RETURNS_OPERAND = (*CHOOSES, exp.Abs, exp.Binary, exp.Neg, exp.Nullif)
COUNTS = (exp.ArraySize, exp.Length, exp.StrPosition)
# SQLGlot doesn't always find a type for these, but they return no text.
RETURNS_TIME = (exp.Add, exp.Sub, exp.TimestampTrunc)
INTEGER_SIZES = {TYPE.TINYINT: 1, TYPE.SMALLINT: 2, TYPE.INT: 4, TYPE.BIGINT: 8}
# With `CASE value WHEN ...`, everything that compares values
COMPARES_VALUES = (*COMPARISONS, exp.Between, exp.In, exp.Nullif, exp.NullSafeEQ)
# Numbers, booleans and dates that every engine reads in the same way
PLAIN_TEXT = re.compile(r"[+-]?\d+$|true$|false$|\d{4}-\d\d?-\d\d?($|[ T])", re.IGNORECASE)
# In a pattern: `\b`, and lookarounds such as `(?<=a)` and `(?=a)`. The first group is another escape.
_REST = r"[=!](\\.|\((\\.|[^()\\])*\)|[^()\\])*\)"
LOOKBEHIND = re.compile(r"(\\[^bB])|\\[bB]|\(\?<" + _REST)
LOOKAHEAD = re.compile(r"(\\.)|\(\?" + _REST)
TEXT_START = re.compile(r"(?<!\\)(\\\\)*(\\A|(?<!\[)\^)")
# Inline case-insensitive flag such as `(?i)` or `(?im)`, not `(?-i)`
CASE_INSENSITIVE = re.compile(r"\(\?[a-zA-Z]*i")
# Inline flags that mean something else in Java: `(?m)`, `(?x)`, `(?U)` and `(?d)`
OTHER_FLAGS = re.compile(r"\(\?[a-zA-Z]*[mxUd]")
# Postgres takes all hexadecimal digits after `\x`, Java only two (ignore escaped `\\x`).
LONG_HEX = re.compile(r"(?<!\\)(?:\\\\)*\\x[0-9a-fA-F]{3}")
# Plain decimal literals that every engine parses identically as decimal
PLAIN_DECIMAL = re.compile(r"[+-]?\d+(?:\.\d+)?$")
# Plain float/double literals (including scientific notation, inf/infinity, and NaN) parsed identically
PLAIN_FLOAT = re.compile(
    r"(?:[+-]?(?:\d+(?:\.\d+)?(?:e[+-]?\d+)?|inf(?:inity)?)|nan)$", re.IGNORECASE
)
# A part of a pattern: an escape, a class such as `[a-z]`, or a character
PATTERN_PART = re.compile(r"\\.|\[(?:\\.|[^\\\]])*\]|.", re.DOTALL)
# Parts that only Java knows: a class in a class, `&&` in one, and `\v` for all line breaks
ONLY_IN_JAVA = re.compile(r"\\v|\[.*(?<!\\)(\[|&&)", re.DOTALL)
# What `\s` and other escapes in a pattern can match
ESCAPES = {"d": "1", "n": "\n", "r": "\r", "s": " ", "t": "\t"}
# In the format of a time: parts of a second
SECOND_FRACTION = re.compile(r"(?<!%)S|%f")
# Safe date_format strftime templates that match Spark on both DuckDB and Postgres.
SAFE_DATE_FORMAT = re.compile(r"^(?:%Y|%[mdHMS](?:strict)?|[^%a-zA-Z])*$")
# Spark-compatible date_format patterns on DuckDB/Postgres (Java format tokens before conversion).
SAFE_JAVA_DATE_FORMAT = re.compile(r"^(?:yyyy|MM|dd|HH|mm|ss|[^a-zA-Z])*$")
_SAFE_STRPTIME_TOKEN = re.compile(r"(%Y|%-?[mdHMS]|%[mdHMS]strict|[-./: ])")
_STRPTIME_PARTS: t.Dict[str, t.Tuple[str, str]] = {
    "%Y": (r"(?P<year>\d{4})", "year"),
    "%m": (r"(?P<month>0[1-9]|1[0-2])", "month"),
    "%mstrict": (r"(?P<month>0[1-9]|1[0-2])", "month"),
    "%-m": (r"(?P<month>[1-9]|1[0-2])", "month"),
    "%d": (r"(?P<day>0[1-9]|[12]\d|3[01])", "day"),
    "%dstrict": (r"(?P<day>0[1-9]|[12]\d|3[01])", "day"),
    "%-d": (r"(?P<day>[1-9]|[12]\d|3[01])", "day"),
    "%H": (r"(?P<hour>[01]\d|2[0-3])", "hour"),
    "%Hstrict": (r"(?P<hour>[01]\d|2[0-3])", "hour"),
    "%-H": (r"(?P<hour>\d|1\d|2[0-3])", "hour"),
    "%M": (r"(?P<minute>[0-5]\d)", "minute"),
    "%Mstrict": (r"(?P<minute>[0-5]\d)", "minute"),
    "%-M": (r"(?P<minute>\d|[1-5]\d)", "minute"),
    "%S": (r"(?P<second>[0-5]\d)", "second"),
    "%Sstrict": (r"(?P<second>[0-5]\d)", "second"),
    "%-S": (r"(?P<second>\d|[1-5]\d)", "second"),
}
# Functions that read trailing spaces of Postgres fixed-width CHAR(n) columns differently from Spark.
CHAR_SENSITIVE_FUNCS = (
    exp.Lower,
    exp.Upper,
    exp.Length,
    exp.Concat,
    exp.ConcatWs,
    exp.Substring,
    exp.Left,
    exp.Right,
    exp.RegexpSplit,
    exp.RegexpExtractAll,
    exp.RegexpExtract,
    exp.RegexpReplace,
    exp.RegexpLike,
    exp.ArrayToString,
    exp.StrPosition,
    exp.Overlay,
    exp.Trim,
)
# Confirmed-differing SQLGlot function classes guarded for optional availability across 30.2-30.41.
_LOG_FUNCS = tuple(c for c in (exp.Ln, exp.Log, getattr(exp, "Log10", None)) if c is not None)
_DAY_MONTH_NAME_FUNCS = tuple(
    c for c in (getattr(exp, "Dayname", None), getattr(exp, "Monthname", None)) if c is not None
)
_REGEXP_FUNCS = tuple(
    c
    for c in (
        exp.RegexpLike,
        exp.RegexpReplace,
        exp.RegexpExtract,
        getattr(exp, "RegexpCount", None),
    )
    if c is not None
)
_TRIM_FUNCS = tuple(
    c
    for c in (
        exp.Trim,
        getattr(exp, "LTrim", None),
        getattr(exp, "RTrim", None),
    )
    if c is not None
)

TIMES_WITH_ZONE = (TYPE.TIMESTAMPLTZ, TYPE.TIMESTAMPTZ)
LOOKS_DIFFERENT = (
    "doubles, arrays, maps, structs, binary data and times with a time zone look different as text"
)
KEEPS_DIGITS = "a decimal that can come from an int has no digits after the point as text"
IS_OTHER_DATE = "a text such as `2024/01/05` is a date there, but not in Spark"


def get_difference(
    node: exp.Expr,
    session: _BaseSession,
    condition: t.Optional[exp.Expr] = None,
    only_lists: bool = False,
) -> t.Optional[str]:
    """
    Get the reason if a function, operator or lookup can return something else than in Spark, and
    that can change the condition that it's in. Without a condition, it's in a value that a
    statement stores.

    This knows the list functions that SQLFrame has for DuckDB and Postgres and, without
    `only_lists`, comparisons of structs, casts, substring() and divisions. It knows no other
    functions and no other engines.
    """
    if DIFFERENCE in node.meta:
        return node.meta[DIFFERENCE]
    is_duckdb = session._is_duckdb
    if not is_duckdb and not session._is_postgres:
        return None
    get_engine_difference = _get_duckdb_difference if is_duckdb else _get_postgres_difference
    difference = _get_shared_difference(node, condition, is_duckdb) or get_engine_difference(
        node, condition
    )
    if difference or only_lists:
        return difference
    return (
        _get_struct_difference(node, condition, is_duckdb)
        or _get_cast_difference(node, is_duckdb)
        or _get_substring_difference(node, is_duckdb)
        or _get_division_difference(node, condition, is_duckdb)
    )


def _get_shared_difference(
    node: exp.Expr, condition: t.Optional[exp.Expr], is_duckdb: bool
) -> t.Optional[str]:
    name = _get_name(node)
    if isinstance(node, (exp.Like, exp.ILike)):
        return _get_like_difference(node, is_duckdb)
    if _is_wrong_slice(node):
        return "`slice` can return more or fewer elements"
    is_split = isinstance(node, exp.RegexpSplit) or name == "REGEXP_SPLIT_TO_ARRAY"
    if is_split:
        limit = node.meta.get(IGNORED_LIMIT, 0)
        if not isinstance(limit, int) or (
            limit > 0 and _get_position(node) not in range(limit - 1)
        ):
            return "SQLFrame ignores the limit of `split`"
    if is_split or isinstance(node, exp.RegexpExtractAll):
        text = node.expressions[0] if isinstance(node, exp.Anonymous) else node.this
        pattern = node.expression or node.expressions[1]
        parts = PATTERN_PART.findall(pattern.name) if pattern.is_string else ["."]
        if any(part in (".", "$", "\\Z") for part in parts):
            return "`.` and `$` in a pattern treat line breaks in another way"
        if any(ONLY_IN_JAVA.match(part) for part in parts):
            return "`\\v` and a class in a class mean something else in a pattern"
        unclassed = "".join(part for part in parts if not part.startswith(("[", "\\")))
        if CASE_INSENSITIVE.search(unclassed):
            return "`(?i)` in a pattern matches uppercase and lowercase letters differently"
        if OTHER_FLAGS.search(unclassed):
            return "flags such as `(?m)`, `(?x)` and `(?U)` in a pattern mean something else"
        if not is_duckdb and pattern.is_string and LONG_HEX.search(pattern.name):
            return "`\\x` in a pattern takes more than two digits"
        if is_split and _can_match_nothing(pattern.name):
            return "`split` returns one element less if the pattern can match an empty text"
        if (
            is_duckdb
            and isinstance(node, exp.RegexpExtractAll)
            and pattern.is_string
            and (not pattern.name or _can_match_nothing(pattern.name))
            and not (text.is_string and all(ord(c) <= 0xFFFF for c in text.name))
        ):
            return (
                "`regexp_extract_all` with a pattern that can match an empty text "
                "splits non-BMP characters differently"
            )
        if any(part in ("\\b", "\\B") for part in parts):
            return "`\\b` and `\\B` in a pattern don't match the edge of a word in the same way"
        if IS_RIGHT not in pattern.meta and has_whitespace_class(parts):
            is_safe_text = text.is_string and (
                "\x0b" not in text.name if is_duckdb else text.name.isascii()
            )
            if not is_safe_text:
                return "`\\s` and `\\S` in a pattern don't match the same whitespace characters"
        if not is_duckdb and IS_RIGHT not in pattern.meta and has_digit_class(parts):
            if not (text.is_string and text.name.isascii()):
                return "`\\d` and `\\D` in a pattern don't match the same digits in an ICU locale"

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

    if _sorts(node, ARRAY):
        return "arrays are in another order if an element is NULL"

    # Confirmed scalar function differences (checked in both conditions and stored values).
    if isinstance(node, (exp.Ceil, exp.Floor)) and node.args.get("decimals"):
        return f"`{node.sql_name().lower()}` with a scale can round binary floats differently"
    if isinstance(node, exp.DateDiff):
        unit = (node.text("unit") or "DAY").upper()
        allowed_units = (
            _VERIFIED_DUCKDB_DATEDIFF_UNITS if is_duckdb else _VERIFIED_POSTGRES_DATEDIFF_UNITS
        )
        if unit not in allowed_units:
            return f"`datediff` with unit `{unit.lower()}` counts boundaries differently than Spark"
    if isinstance(node, exp.MonthsBetween) or name == "MONTHS_BETWEEN":
        return "`months_between` returns another precision or whole number than in Spark"
    if isinstance(node, exp.Factorial) or name == "FACTORIAL":
        return "`factorial` returns a large number instead of NULL for inputs above 20"
    if isinstance(node, getattr(exp, "Typeof", ())) or name in ("TYPEOF", "PG_TYPEOF"):
        return "`typeof` returns the database type name instead of Spark's"
    if isinstance(node, exp.Soundex) or name == "SOUNDEX":
        return "`soundex` handles digits and non-ASCII characters differently than Spark"
    if isinstance(node, exp.Chr) or name == "CHR":
        return "`chr` does not wrap values above 255 like Spark"
    if isinstance(node, (exp.JSONExtract, exp.JSONExtractScalar)):
        return "`get_json_object` formats values and JSON paths differently than Spark"
    if isinstance(node, exp.StrPosition) and node.args.get("position"):
        return "`locate` handles start positions below 1 and empty patterns differently than Spark"
    if isinstance(node, exp.Overlay):
        pos = node.args.get("from_")
        length = node.args.get("for_")
        is_safe_pos = pos is not None and pos.is_int and pos.to_py() >= 1
        is_safe_len = length is None or (length.is_int and length.to_py() >= 0)
        if not (is_safe_pos and is_safe_len):
            return "`overlay` handles negative length and start positions differently"
    if isinstance(node, (exp.Upper, exp.Lower)) and not _is_verified_case_fold(node, is_duckdb):
        return f"`{node.sql_name().lower()}` maps non-ASCII characters differently than Spark"
    if isinstance(node, _REGEXP_FUNCS):
        return f"`{node.sql_name().lower()}` regex matching differs from Java regex in Spark"
    if isinstance(node, exp.TimeToStr):
        fmt = node.args.get("format")
        if not (
            fmt is not None
            and fmt.is_string
            and (SAFE_DATE_FORMAT.match(fmt.name) or SAFE_JAVA_DATE_FORMAT.match(fmt.name))
        ):
            return "`date_format` format specifiers differ from Spark"
    if isinstance(node, exp.TsOrDsToDate) and node.args.get("format"):
        if not _matches_date_format(node.this, node.args.get("format")):
            return "`to_date` with a format accepts inputs that Spark rejects"
    if isinstance(node, exp.StrToDate):
        if not _matches_date_format(node.this, node.args.get("format")):
            return "`to_date` with a format accepts inputs that Spark rejects"
    if isinstance(node, exp.StrToTime):
        if not _matches_date_format(node.this, node.args.get("format")):
            return "`to_timestamp` with a format accepts inputs that Spark rejects"
    if isinstance(node, exp.StrToUnix):
        if not _matches_date_format(node.this, node.args.get("format")):
            return "`unix_timestamp` with a format accepts inputs that Spark rejects"
    if isinstance(node, exp.Sign) and not _is_whole(node.this):
        return "`signum` returns 0 instead of NaN for NaN"
    return None


def _matches_date_format(value: t.Optional[exp.Expr], fmt: t.Optional[exp.Expr]) -> bool:
    """Whether a constant text strictly matches a simple date/time format identically to Spark."""
    while isinstance(value, exp.Cast) and value.is_type(*TEXTS):
        value = value.this
    if not (value is not None and value.is_string and fmt is not None and fmt.is_string):
        return False
    tokens = _SAFE_STRPTIME_TOKEN.findall(fmt.name)
    if "".join(tokens) != fmt.name:
        return False
    seen: t.Set[str] = set()
    parts: t.List[str] = []
    for token in tokens:
        if token in _STRPTIME_PARTS:
            regex, group = _STRPTIME_PARTS[token]
            if group in seen:
                return False
            seen.add(group)
            parts.append(regex)
        else:
            parts.append(re.escape(token))
    match = re.fullmatch("".join(parts), value.name)
    if match is None:
        return False
    groups = match.groupdict()
    try:
        datetime.datetime(
            int(groups.get("year", 2000)),
            int(groups.get("month", 1)),
            int(groups.get("day", 1)),
            int(groups.get("hour", 0)),
            int(groups.get("minute", 0)),
            int(groups.get("second", 0)),
        )
    except ValueError:
        return False
    return True


def _get_struct_difference(
    node: exp.Expr, condition: t.Optional[exp.Expr], is_duckdb: bool
) -> t.Optional[str]:
    """Get the reason if structs, or rows such as `(a, b)`, aren't compared as in Spark."""
    values = _get_compared_values(node)
    if is_duckdb:
        fields = {
            tuple(field.name.lower() for field in value.type.find_all(exp.Identifier))
            for value in values
            if value.type and not isinstance(value, (exp.Null, exp.Tuple))
        }
        if len(fields) > 1:
            return "structs are compared by the names of their fields"
    if _sorts(node, TYPE.STRUCT) and (is_duckdb or not isinstance(node, COMPARES_VALUES)):
        return "structs are in another order if a field is NULL"

    if is_duckdb or not any(map(_is_struct, values)) or isinstance(node, exp.NullSafeEQ):
        return None
    if isinstance(node, exp.In) and node.args.get("query"):
        return None  # Spark returns NULL for these too.
    # If one side has no NULL, Spark returns false for a field that is NULL on the other side.
    has_constants = _is_constant(values[0]) or all(map(_is_constant, values[1:]))
    if isinstance(node, (exp.EQ, exp.In)) and has_constants:
        if not _can_change(node, condition, None, False):
            return None
    return "a comparison of structs is NULL if one of their fields is"


def _get_cast_difference(node: exp.Expr, is_duckdb: bool) -> t.Optional[str]:
    """Get the reason if a cast isn't the same as in Spark, also where SQL has no `CAST` for it."""
    values = _get_compared_values(node)
    if values:
        first, *others = values
        if isinstance(node, exp.In) and any(map(_is_text, others)):
            if first.is_type(TYPE.DECIMAL) or _is_double(first):
                return "`IN` doesn't compare a number with a text as text"
        for value, other in [(first, x) for x in others] + [(x, first) for x in others]:
            if _is_text(value) and not _is_plain_text(value):
                if other.is_type(*exp.DataType.TEMPORAL_TYPES):
                    return IS_OTHER_DATE
                if is_duckdb and (other.is_number or other.is_type(*INTEGERS, TYPE.DECIMAL)):
                    return "a text is rounded to compare it with a number"
            # A constant such as 0.5 is the same in both types.
            is_rounded = other.is_number and other.to_py() * 1024 % 1
            if is_duckdb and (is_rounded or other.is_type(TYPE.DECIMAL)):
                if isinstance(value.unnest(), exp.Cast) and value.is_type(TYPE.FLOAT):
                    return "a number is rounded to compare it with a `float`"
    joins = isinstance(node, (exp.ArrayToString, exp.ConcatWs))
    if joins or isinstance(node, (exp.Concat, exp.DPipe)) and node.is_type(*TEXTS):
        for value in node.iter_expressions():
            parts = [value]
            if value.type and value.is_type(ARRAY):
                parts = (value if isinstance(value, exp.Array) else value.type).expressions
            for part in parts:
                if _is_double(part) or part.is_type(*TIMES_WITH_ZONE):
                    return LOOKS_DIFFERENT
                if not is_duckdb and _keeps_digits(part):
                    return KEEPS_DIGITS
                if joins and not is_duckdb and part.is_type(TYPE.BOOLEAN):
                    return "`concat_ws` and `array_join` write `t` instead of `true`"

    if not is_duckdb and isinstance(node, exp.Round) and not node.args.get("decimals"):
        if not _is_integer_result(node.this) and any(
            not x.is_number and x.is_type(*exp.DataType.FLOAT_TYPES)
            for x in _get_operands(node.this)
        ):
            return "`round` of a double in SQL rounds halves to the even number"
    if isinstance(node, exp.Round) and node.args.get("decimals"):
        decimals = node.args["decimals"]
        is_zero = decimals.is_int and decimals.to_py() == 0
        inner = node.this
        if not is_duckdb and type(inner) is exp.Cast and inner.to == exp.DataType.build("decimal"):
            inner = inner.this
        if not is_zero and not _is_whole(inner) and not _is_decimal(inner):
            return (
                "`round` of a double with decimal places rounds binary floats instead of decimals"
                if is_duckdb
                else "`round` of a double with decimal places loses precision beyond 15 digits"
            )

    if isinstance(node, exp.TsOrDsToDate) and not node.args.get("format"):
        target = exp.DataType.build("date")
    elif isinstance(node, exp.Cast):
        target = node.to
    else:
        return None
    if IS_RIGHT in node.meta:
        return None
    if not is_duckdb and type(node) is exp.Cast and isinstance(node.parent, exp.Round):
        if target == exp.DataType.build("decimal"):
            return None  # SQLFrame writes round() like this for Postgres.
    if is_duckdb and isinstance(node, exp.TryCast) and _can_be_too_large(node.this, target):
        return "a number that is too large for a cast is NULL instead of another number"
    values = _get_cast_values(node.this)
    return next(filter(None, (_compare_types(x.type, target, is_duckdb, x) for x in values)), None)


def _compare_types(
    source: t.Optional[exp.Expr],
    target: exp.Expr,
    is_duckdb: bool,
    value: t.Optional[exp.Expr] = None,
) -> t.Optional[str]:
    """Get the reason if a cast from one type to another isn't the same as in Spark."""
    if isinstance(source, exp.ColumnDef) and isinstance(target, exp.ColumnDef):
        source, target = source.args["kind"], target.args["kind"]  # The fields of a struct
    source = source or exp.DataType(this=TYPE.UNKNOWN)
    if target.is_type(*exp.DataType.NESTED_TYPES):
        # If its type isn't known, this cast is how a statement says what a column is.
        pairs = zip(source.expressions, target.expressions) if source.this == target.this else ()
        return next(filter(None, (_compare_types(x, y, is_duckdb) for x, y in pairs)), None)
    if isinstance(value, exp.Null) or _is_plain_text(value):
        return None

    is_text = source.is_type(*TEXTS) or _is_text(value)
    is_whole_expr = _is_whole(value)
    is_unknown = source.is_type(TYPE.UNKNOWN) and not is_text and not is_whole_expr
    is_double = _is_double(value or source)
    if is_double and source.is_type(TYPE.DATE):
        source = exp.DataType(this=TYPE.DOUBLE)
    if target.is_type(*TEXTS):
        if not is_duckdb and source.is_type(TYPE.CHAR) and not target.is_type(TYPE.CHAR):
            return "Postgres discards `char(n)` padding when converting to text"
        others = (*exp.DataType.NESTED_TYPES, TYPE.BINARY, TYPE.VARBINARY, *TIMES_WITH_ZONE)
        if is_unknown or is_double or source.is_type(*others):
            return LOOKS_DIFFERENT
        if value and not is_duckdb and _keeps_digits(value):
            return KEEPS_DIGITS
        if target.expressions and not is_duckdb:
            return "a cast to `varchar(n)` cuts off a longer text"
    elif target.is_type(*INTEGERS):
        if not is_whole_expr:
            if _is_seconds(value):
                can_be_rounded = not is_duckdb
            else:
                can_be_rounded = is_unknown or (is_text and is_duckdb) or _can_have_fraction(source)
            if can_be_rounded:
                return "a cast to a whole number rounds a fraction instead of cutting it off"
            if is_text and not is_duckdb:
                return "a text such as `1_000` or `0x10` is a number there, but not in Spark"
        if target.is_type(TYPE.TINYINT) and not is_duckdb and not source.is_type(TYPE.TINYINT):
            return "a cast to `tinyint` returns numbers that are too large for it"
    elif target.is_type(*exp.DataType.FLOAT_TYPES):
        if is_text and not _is_plain_float(value):
            return "a text such as `1_000` or `0x10` is a number there, but not in Spark"
    elif target.is_type(TYPE.DECIMAL) and not target.expressions:
        if not source.is_type(TYPE.INT, TYPE.SMALLINT, TYPE.TINYINT):
            return "a cast to `decimal` isn't the same as to `decimal(10, 0)`"
    elif target.is_type(TYPE.DECIMAL):
        if is_text and not _is_plain_decimal(value):
            return "a text such as `1_000` or `0x10` is a number there, but not in Spark"
        if (is_unknown or is_double) and (not value or not (value.is_number or is_whole_expr)):
            return "a cast of a double to a decimal can round the last digit differently"
    elif target.is_type(*exp.DataType.TEMPORAL_TYPES):
        if is_text or (
            is_unknown
            and not isinstance(value, RETURNS_TIME)
            and not (
                isinstance(value, (exp.DateAdd, exp.DateSub, exp.TsOrDsAdd))
                and _is_date_value(value.this)
            )
        ):
            return IS_OTHER_DATE
    elif target.is_type(TYPE.BOOLEAN) and not is_duckdb and (is_unknown or is_text):
        return "a text such as `on` is a boolean there, but not in Spark"
    return None


def _get_substring_difference(node: exp.Expr, is_duckdb: bool) -> t.Optional[str]:
    if isinstance(node, (exp.Left, exp.Right)):
        # SQLGlot sets this for SQL in some versions.
        if not node.args.get("negative_length_returns_empty"):
            if _get_minimum(node.expression) < 0:
                return "`left` and `right` return a part of the text if the length is below 0"
    if not isinstance(node, exp.Substring):
        return None
    start = node.args.get("start") or exp.Literal.number(1)
    length = node.args.get("length")
    lowest_start = _get_minimum(start)
    if not is_duckdb:
        if lowest_start < (1 if length else 0):
            return "`substring` takes a start below 1 for a position before the first character"
    elif length:
        if not node.args.get("zero_start"):  # SQLGlot sets it for SQL since 30.31.
            if lowest_start < 1 and not (start.is_int and lowest_start < 0):
                return "`substring` takes a start of 0 for a position before the first character"
            if start != exp.Literal.number(1) and _get_minimum(length) < 0:
                return (
                    "`substring` returns the characters before the start if the length is below 0"
                )
        # It's only wrong for the columns of a table, and right if the length reaches the end.
        if lowest_start < 0 and _get_minimum(length) < -lowest_start:
            if _get_duckdb_version() < (2,):
                return "`substring` returns too much of a short text before DuckDB 2.0"
    return None


def _get_division_difference(
    node: exp.Expr, condition: t.Optional[exp.Expr], is_duckdb: bool
) -> t.Optional[str]:
    if not isinstance(node, (exp.Div, exp.IntDiv, exp.Mod, exp.SafeDivide)):
        return None
    operands = (node.this, node.expression)
    has_decimal = any(map(_is_decimal, operands))
    can_be_double = any(x.is_type(TYPE.UNKNOWN) or _is_double(x) for x in operands)
    if node.args.get("safe") or isinstance(node, exp.IntDiv):
        # In SQL, a constant such as 1.5 is a decimal in Spark. With a double, it becomes one too.
        numbers = [number for operand in operands for number in _get_operands(operand)]
        others = [x for x in numbers if not isinstance(x, RETURNS_OPERAND) and not x.is_number]
        if not any(map(_is_double, others)):
            has_decimal |= any(number.is_number and not number.is_int for number in numbers)
    if isinstance(node, (exp.Div, exp.SafeDivide)):
        if has_decimal or (is_duckdb and any(operand.is_type(TYPE.FLOAT) for operand in operands)):
            return "the last digits of a division can be different for decimals and floats"
    if not is_duckdb or isinstance(node, exp.SafeDivide):
        return None  # Postgres raises an error if the divisor is 0.
    if isinstance(node, exp.IntDiv):
        if has_decimal or can_be_double:
            return "`div` returns a fraction for decimals and doubles"
        return None

    # DuckDB returns NULL or raises an error for `%` with whole numbers and decimals.
    if isinstance(node, exp.Mod) and not can_be_double:
        return None
    # In SQL, SQLGlot replaces a divisor of 0 with NULL since 30.15, and for `%` since 30.31.
    if node.args.get("safe") and (isinstance(node, exp.Mod) or SQLGLOT_VERSION >= (30, 15)):
        return None
    if _can_be_zero(node.expression) and any(
        _can_change(node, condition, result, None) for result in (math.inf, -math.inf)
    ):
        return "a division by 0 returns infinity or NaN instead of NULL"
    return None


def _get_like_difference(node: exp.Expr, is_duckdb: bool) -> t.Optional[str]:
    pattern = node.expression
    if isinstance(node.parent, exp.Escape):
        escape = node.parent.expression
        if not escape.is_string or len(escape.name) != 1:
            return "`LIKE` needs a single known escape character"
        char = escape.name
    else:
        char = "\\"
        if is_duckdb and (not pattern.is_string or char in pattern.name):
            return "`LIKE` has no escape character"
    if not pattern.is_string:
        return f"`{node.key.upper()}` can have a pattern with an invalid Spark escape"
    escaped = False
    for c in pattern.name:
        if escaped:
            if c not in ("_", "%", char):
                return "Spark rejects this `LIKE` escape"
            escaped = False
        elif c == char:
            escaped = True
    if escaped:
        return "Spark rejects a trailing `LIKE` escape"
    # Lowercasing İ expands to two code points in Spark. Even an ASCII pattern
    # with a one-character wildcard can select a different row on either engine.
    if isinstance(node, exp.ILike) and (
        not pattern.name.isascii()
        or (
            not (node.this.is_string and node.this.name.isascii())
            and set(pattern.name) & set("iIkK_")
        )
    ):
        return "`ILIKE` can fold Unicode characters differently from Spark"
    return None


def _array_elements(value: exp.Expr) -> t.List[exp.Expr]:
    """Inspect leaves at every depth, including arrays built from stored arrays."""
    value = value.unnest()
    if isinstance(value, exp.Array):
        members = value.expressions
    elif value.is_type(ARRAY):
        dtype = value if isinstance(value, exp.DataType) else value.type
        members = dtype.expressions if dtype else []
    else:
        return []
    return [leaf for item in members for leaf in (_array_elements(item) or [item])]


def _array_comparison(node: exp.Expr) -> t.List[exp.Expr]:
    if isinstance(node, exp.ArrayContains):
        return [node.this, node.expression]
    return _get_compared_values(node)


def _array_leaves(node: exp.Expr) -> t.List[exp.Expr]:
    return [leaf for value in _array_comparison(node) for leaf in _array_elements(value)]


def _result_inputs(node: exp.Expr) -> t.List[exp.Expr]:
    """Only value arms contribute to the type of a conditional result."""
    if isinstance(node, exp.If):
        return [v for key in ("true", "false") if (v := node.args.get(key)) is not None]
    if isinstance(node, exp.Case):
        results = [branch.args["true"] for branch in node.args["ifs"]]
        if node.args.get("default"):
            results.append(node.args["default"])
        return results
    return list(node.iter_expressions())


def _float_operands(node: exp.Expr) -> t.List[exp.Expr]:
    """Operands that DuckDB can coerce to a common REAL before a comparison."""
    if isinstance(node, (exp.If, exp.Case)):
        return _result_inputs(node)
    if isinstance(node, exp.ArrayContains):
        return [*_array_elements(node.this), node.expression]
    if isinstance(
        node, (exp.Coalesce, exp.Greatest, exp.Least, exp.Add, exp.Sub, exp.Mul, exp.Mod)
    ):
        return list(node.iter_expressions())
    return []


def _get_postgres_difference(node: exp.Expr, condition: t.Optional[exp.Expr]) -> t.Optional[str]:
    name = _get_name(node)
    if isinstance(node, exp.In) and node.this.is_type(TYPE.FLOAT):
        if any(x.is_type(TYPE.DECIMAL) or _is_rounded_float(x) for x in node.expressions):
            return "`IN` rounds a decimal to a `real`"
    values = _get_compared_values(node)
    if any(x.is_type(TYPE.FLOAT) for x in values) and any(x.is_type(TYPE.DECIMAL) for x in values):
        return "a decimal is compared with a `real` differently than in Spark"
    if any(x.is_type(TYPE.CHAR) for x in values):
        return "Postgres can discard `char(n)` padding in a comparison"
    if isinstance(node, CHAR_SENSITIVE_FUNCS):
        if any(x.is_type(TYPE.CHAR) for x in node.iter_expressions()):
            return "`char(n)` strips trailing spaces on Postgres instead of padding like Spark"
    if isinstance(node, exp.Second) or (
        isinstance(node, exp.Extract) and node.name.lower() == "second"
    ):
        if not _is_whole(node) and not isinstance(node.parent, exp.Floor):
            return "`second` includes fractional seconds on Postgres instead of cutting them off"
    if isinstance(node, exp.Extract) and node.name.lower() == "isodow":
        return "`dayofweek` returns 8 for Sunday instead of 1"
    if isinstance(node, exp.Initcap) and not (
        node.this is not None
        and node.this.is_string
        and all(c.isascii() and (c.isalnum() or c == " ") for c in node.this.name)
    ):
        return "`initcap` capitalizes letters after `_` and `-` instead of only spaces"
    if isinstance(node, (exp.ToBase64, exp.Encode)) or name == "ENCODE":
        return "`base64` inserts line breaks every 76 characters on Postgres"
    if isinstance(node, (exp.FromBase64, exp.Decode)) or name == "DECODE":
        return "`unbase64` returns Postgres bytea text format differently than Spark"
    if isinstance(node, (exp.Concat, exp.DPipe)) and not node.is_type(*TEXTS):
        operands = list(node.flatten() if isinstance(node, exp.DPipe) else node.expressions)
        if not any(map(_is_text, operands)) and not all(isinstance(x, exp.Array) for x in operands):
            return "`concat` returns the other array instead of NULL if an array is NULL"
    if isinstance(node, exp.ConcatWs) and any(x.is_type(ARRAY) for x in node.expressions):
        return "`concat_ws` doesn't join the elements of an array"
    if _get_name(node) == "REGEXP_SPLIT_TO_ARRAY":
        pattern = node.expressions[1].name
        if any(re.search(r"\\[wW]", part) for part in PATTERN_PART.findall(pattern)):
            return "`\\w` in a pattern also matches letters such as `é`"
        if _can_match_longer(pattern):
            return "a pattern such as `a|ab` takes the longest match instead of the first"
    if isinstance(node, exp.ArrayRemove) and not _is_constant(node.expression):
        return "`array_remove` returns an array instead of NULL if the value is NULL"
    if isinstance(node, (exp.Max, exp.Min)) and _is_text(node.this):
        select = node.find_ancestor(exp.Select)
        from_ = select.args.get("from_") if select else None
        if from_ and isinstance(from_.this, exp.Unnest):
            return "`array_max` and `array_min` order texts by the locale of the database"
    if isinstance(node, exp.GenerateSeries) and not isinstance(node.parent, exp.Table):
        return "`sequence` returns rows instead of an array"
    if isinstance(node, exp.ArraySize) and SQLGLOT_VERSION < (30, 33):
        if not _has_element(node.this) and _can_change(node, condition, None, 0):
            return "`size` returns NULL for an empty array before SQLGlot 30.33"

    # Without a class in SQLGlot, SQLFrame writes array_contains() as `value = ANY(array)`.
    if isinstance(node, exp.EQ) and _get_name(node.expression) == "ANY":
        array = node.expression.expressions[0]
        if (array.type and any(t.is_type(TYPE.CHAR) for t in array.type.expressions)) or (
            isinstance(array, exp.Array) and any(x.is_type(TYPE.CHAR) for x in array.expressions)
        ):
            return "`array_contains` can discard `char(n)` padding when comparing elements"
        if _can_be_null(node.this) and not _has_element(array):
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
    compared = _get_compared_values(node)
    elements = _array_leaves(node)
    if any(x.is_type(TYPE.FLOAT) for x in elements) and not node.meta.get("widened_arrays"):
        # Before DuckDB 2 even a Python double in an array may be narrowed to REAL.
        old = _get_duckdb_version() < (2,)
        if any(
            x.is_type(TYPE.DECIMAL)
            or _is_rounded_float(x, include_double=old)
            or (old and x.is_type(TYPE.DOUBLE) and not x.is_number)
            for x in elements
        ):
            return "comparing arrays can round an element to a `float` before Spark would"
    for values in (compared, _float_operands(node)):
        if any(x.is_type(TYPE.FLOAT) for x in values) and any(
            x.is_type(TYPE.DECIMAL) or _is_rounded_float(x) for x in values
        ):
            return "a decimal can be rounded to a `float` before Spark would round it"
    if isinstance(node, _LOG_FUNCS) or name in ("LN", "LOG", "LOG2", "LOG10", "LOG1P"):
        return "`ln`/`log` returns `-Infinity` or `NaN` instead of NULL on DuckDB"
    if isinstance(node, _DAY_MONTH_NAME_FUNCS) or name in ("DAYNAME", "MONTHNAME"):
        return "`dayname`/`monthname` returns full names instead of three-letter abbreviations"
    if isinstance(node, getattr(exp, "BitCount", ())) or name == "BIT_COUNT":
        return "`bit_count` counts 32 bits instead of 64 for negative integers"
    if isinstance(node, getattr(exp, "Hash", ())) or name == "HASH":
        return "`hash` uses another hash function than Spark"
    if isinstance(node, exp.JSONFormat) or name == "TO_JSON":
        return "`to_json` includes NULL struct fields that Spark omits"
    if isinstance(node, exp.SplitPart):
        part = node.args.get("part_index")
        if part is None or not (part.is_int and part.to_py() != 0):
            return "`split_part` returns an empty text for part 0 instead of an error"
    if isinstance(node, _TRIM_FUNCS) or name in ("TRIM", "LTRIM", "RTRIM", "BTRIM"):
        has_chars = bool(node.args.get("expression")) or (
            isinstance(node, exp.Anonymous) and len(node.expressions) > 1
        )
        arg = (
            node.expressions[0]
            if isinstance(node, exp.Anonymous) and node.expressions
            else node.this
        )
        if not has_chars and not (arg is not None and arg.is_string and arg.name.isascii()):
            return "`trim` strips Unicode whitespace characters that Spark keeps"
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
    if isinstance(node, exp.RegexpSplit) and _get_duckdb_version() < (2,):
        if TEXT_START.search(node.expression.name):
            return "`split` takes the end of a match for the start of the text before DuckDB 2.0"
    if isinstance(node, exp.RegexpExtractAll):
        if _get_duckdb_version() < (2,) and node.expression.is_string:
            if "\\z" in PATTERN_PART.findall(node.expression.name):
                return "`\\z` in a pattern matches twice before DuckDB 2.0"
        if _can_have_empty_group(node) and _can_change(node, condition, [None], [""]):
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


def _is_rounded_float(value: exp.Expr, *, include_double: bool = False) -> bool:
    """Whether this is a number such as 0.1, which a `float` can't hold exactly."""
    value = value.unnest()
    value = value.this if isinstance(value, exp.Neg) else value
    if not value.is_number or value.is_int or (value.meta.get("is_double") and not include_double):
        return False
    number = float(value.name)
    return struct.unpack("f", struct.pack("f", number))[0] != number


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
    if isinstance(node, (exp.Array, exp.Struct, exp.Tuple)):
        return all(map(_is_constant, node.expressions))
    return _get_constant(node) is not None


def _get_compared_values(node: exp.Expr) -> t.List[exp.Expr]:
    """Get the values that a comparison, nullif() or `CASE value WHEN ...` compares."""
    if isinstance(node, exp.Case):
        return [node.this, *(case.this for case in node.args["ifs"])] if node.this else []
    return list(node.iter_expressions()) if isinstance(node, COMPARES_VALUES) else []


def _sorts(node: exp.Expr, dtype: exp.DataType.Type) -> bool:
    """Whether a comparison or function depends on the order of arrays or structs."""
    name = _get_name(node)
    if isinstance(node, SORTS_ELEMENTS) or name == "LIST_SORT":
        array = node.expressions[0] if name else node.this
        return bool(array.type) and any(x.is_type(dtype) for x in array.type.expressions)
    if not isinstance(node, SORTS_VALUES):
        return False
    return _is_struct(node.this) if dtype is TYPE.STRUCT else node.this.is_type(dtype)


def _is_struct(value: exp.Expr) -> bool:
    """Whether this is a struct or a row such as `(a, b)`, which Spark takes for one."""
    return value.is_type(TYPE.STRUCT) or isinstance(value.unnest(), exp.Tuple)


def _is_text(value: t.Optional[exp.Expr]) -> bool:
    return bool(value) and (value.is_type(*TEXTS) or isinstance(value, RETURNS_TEXT))


def _is_plain_text(value: t.Optional[exp.Expr]) -> bool:
    return bool(value) and value.is_string and bool(PLAIN_TEXT.match(value.name))


def _is_plain_decimal(value: t.Optional[exp.Expr]) -> bool:
    return bool(value) and value.is_string and bool(PLAIN_DECIMAL.match(value.name))


def _is_plain_float(value: t.Optional[exp.Expr]) -> bool:
    return bool(value) and value.is_string and bool(PLAIN_FLOAT.match(value.name.strip()))


def _is_ascii(value: t.Optional[exp.Expr]) -> bool:
    return bool(value) and (
        _get_name(value) == "ASCII" or (hasattr(exp, "Ascii") and isinstance(value, exp.Ascii))
    )


def _transform_source(value: exp.Expr) -> t.Optional[exp.Expr]:
    """Find the array bound to a transform element, excluding positions and table columns."""
    variable = _parameter_id(value)
    if not variable and (
        not isinstance(value, exp.Identifier) or isinstance(value.parent, exp.Column)
    ):
        return None
    scope = value.find_ancestor(exp.Lambda)
    while scope:
        for index, parameter in enumerate(scope.expressions):
            if variable == _parameter_id(parameter) if variable else value.name == parameter.name:
                if index == 0 and isinstance(scope.parent, exp.Transform):
                    return scope.parent.this
                return None
        scope = scope.find_ancestor(exp.Lambda)
    return None


def _array_inputs(array: exp.Expr) -> t.List[exp.Expr]:
    """Possible values of one element, before the engine picks a common type."""
    array = array.unnest()
    if isinstance(array, exp.Array):
        return array.expressions
    if isinstance(array, exp.Null):
        return [array]
    if isinstance(array, exp.Transform) and isinstance(array.expression, exp.Lambda):
        body = array.expression.this.unnest()
        if _transform_source(body) is array.this:
            return _array_inputs(array.this)
        return [body]
    if _get_name(array) == "LIST_SLICE" and array.expressions:
        return _array_inputs(array.expressions[0])
    # These operators can drop elements or replace the whole array with NULL.
    # NULLIF compares its second argument but only returns the first.
    if isinstance(
        array,
        (
            exp.ArraySort,
            SORT_ARRAY,
            exp.ArrayFilter,
            exp.Reverse,
            exp.ArraySlice,
            exp.ArrayCompact,
            exp.Nullif,
        ),
    ):
        return _array_inputs(array.this)
    # Spark coerces both operands to a common element type even for REMOVE.
    # Removing a DOUBLE from an array of LONGs widens the remaining elements.
    if isinstance(array, (exp.ArrayAppend, exp.ArrayPrepend, exp.ArrayRemove)):
        return [*_array_inputs(array.this), array.expression]
    if isinstance(array, exp.Bracket) and len(array.expressions) == 1:
        if isinstance(array.expressions[0], exp.Slice):
            return _array_inputs(array.this)
        arrays = _array_inputs(array.this)
    elif isinstance(array, (*CHOOSES, exp.Concat, exp.ArrayConcat)):
        arrays = _result_inputs(array)
    else:
        # A stored array contributes the element's declared type, not the
        # (possibly already widened) type of the conditional or constructor.
        dtype = array if isinstance(array, exp.DataType) else array.type
        if dtype and dtype.is_type(ARRAY) and dtype.expressions:
            return [dtype.expressions[0]]
        return []
    results = []
    for branch in arrays:
        items = _array_inputs(branch)
        if not items:
            return []
        results.extend(items)
    return results


def _aggregate_array(query: exp.Select) -> t.Optional[exp.Expr]:
    """Recognize the scalar MIN/MAX over an exploded array used on Postgres."""
    from_ = query.args.get("from_")
    if not from_ or query.args.get("joins") or len(query.expressions) != 1:
        return None
    aggregate = query.expressions[0].unalias()
    if not isinstance(aggregate, (exp.Min, exp.Max)) or aggregate.expressions:
        return None
    source, column = from_.this, aggregate.this
    if not isinstance(column, exp.Column) or (column.table and column.table != source.alias):
        return None
    if isinstance(source, exp.Alias) and isinstance(source.this, exp.Explode):
        return source.this.this if column.name == source.alias else None
    # Statement annotation turns EXPLODE(a) AS x into UNNEST(a) AS x(x).
    if (
        isinstance(source, exp.Unnest)
        and len(source.expressions) == 1
        and source.alias_column_names == [column.name]
    ):
        return source.expressions[0]
    return None


def _indexed_values(value: exp.Expr, *, include_coercions: bool = False) -> t.List[exp.Expr]:
    """Trace rounded inputs, plus common element types during numeric analysis."""
    if isinstance(value, exp.Bracket):
        if len(value.expressions) != 1 or isinstance(value.expressions[0], exp.Slice):
            return []
        array = value.this
    elif isinstance(value, (exp.ArrayMin, exp.ArrayMax)):
        array = value.this
    elif isinstance(value, exp.Select):
        array = _aggregate_array(value)
    elif isinstance(value, (exp.Column, exp.Identifier)):
        array = _transform_source(value)
    else:
        return []
    if array is None:
        return []
    # A transform can introduce a new element type in its body, or
    # consume one through its input array. ARRAY_REMOVE coerces every
    # survivor to the comparison type even if the list annotation still
    # says BIGINT. Use that information for numeric analysis without
    # turning a coercion alone into a reason to rewrite a lookup.
    tracked: t.Tuple[t.Type[exp.Expr], ...] = (exp.Floor, exp.Ceil, exp.Round)
    if include_coercions:
        tracked += (exp.ArrayRemove,)
    items = _array_inputs(array)
    for item in items:
        if (
            include_coercions
            and isinstance(item.parent, exp.ArrayRemove)
            and item.arg_key == "expression"
        ) or item.find(*tracked):
            return items
        # A captured column of the same name is independent.
        for ref in item.find_all(exp.Column, exp.Identifier):
            if (source := _transform_source(ref)) and source.find(*tracked):
                return items
    return []


def _get_cast_values(value: exp.Expr) -> t.List[exp.Expr]:
    """
    Get what a cast reads, which is the same with a cast to text in between.

    For createDataFrame(), these are all values of the column. SQLGlot only looks at the first one
    to find out the type, and that can be NULL.
    """
    value = value.unnest()
    while isinstance(value, exp.Cast) and value.is_type(*TEXTS):
        value = value.this.unnest()
    if isinstance(value, exp.Column):
        select = value.find_ancestor(exp.Select)
        from_ = select.args.get("from_") if select else None
        rows = from_.this if from_ else None
        if isinstance(rows, exp.Values) and value.table == rows.alias:
            if value.name in rows.alias_column_names:
                position = rows.alias_column_names.index(value.name)
                return [row.expressions[position] for row in rows.expressions]
    return [value]


def _get_operands(number: exp.Expr) -> t.Iterator[exp.Expr]:
    """Get a number and all numbers that it's calculated from."""
    number = number.unnest()
    yield number
    for item in _indexed_values(number, include_coercions=True):
        yield from _get_operands(item)
    types = (TYPE.DATE, TYPE.DECIMAL, *INTEGERS, *exp.DataType.FLOAT_TYPES, TYPE.UNKNOWN)
    if isinstance(number, RETURNS_OPERAND) and (not number.type or number.is_type(*types)):
        for operand in _result_inputs(number):
            yield from _get_operands(operand)


def _rounding_input(node: exp.Expr) -> exp.Expr:
    # SQLFrame implements PostgreSQL round(x) as ROUND(CAST(x AS NUMERIC)).
    if (
        isinstance(node, exp.Round)
        and type(node.this) is exp.Cast
        and node.this.to == exp.DataType.build("decimal")
    ):
        return node.this.this
    return node.this


def _is_integer_result(value: exp.Expr) -> bool:
    """Does Spark keep an integer type, even where the engine infers DOUBLE?"""
    value = value.unalias().unnest()
    if isinstance(value, (exp.Floor, exp.Ceil)):
        return _is_whole(value) and not _rounding_input(value).is_type(TYPE.DECIMAL)
    if isinstance(value, exp.Round):
        return _is_whole(value) and _is_integer_result(_rounding_input(value))
    if isinstance(value, exp.Nullif):
        # Spark coerces both sides for equality but returns the original left value or NULL.
        return _is_integer_result(value.this)
    if args := _indexed_values(value, include_coercions=True):
        return all(isinstance(x, exp.Null) or _is_integer_result(x) for x in args)
    if isinstance(value, (*CHOOSES, exp.Add, exp.Sub, exp.Mul, exp.Neg, exp.Abs)):
        args = _result_inputs(value)
        return bool(args) and all(isinstance(x, exp.Null) or _is_integer_result(x) for x in args)
    return value.is_type(*INTEGERS) and _is_whole(value) and not _is_double(value)


def _is_double(value: exp.Expr) -> bool:
    """Whether a number is a double, also where SQLGlot finds another type."""
    # For `(date - date) / 2` it finds a date, and for a decimal and a double it finds a decimal.
    return any(
        number.is_type(*exp.DataType.FLOAT_TYPES)
        or isinstance(number, RETURNS_DOUBLE)
        or (isinstance(number, exp.Div) and number.is_type(TYPE.DATE))
        for number in _get_operands(value)
    )


def _is_decimal(value: exp.Expr) -> bool:
    value = value.unnest()
    is_rounded = isinstance(value, (exp.Ceil, exp.Floor, exp.Round))
    return _is_decimal(value.this) if is_rounded else value.is_type(TYPE.DECIMAL)


def _keeps_digits(value: exp.Expr) -> bool:
    """Whether a decimal can come from an int, which has no digits after the point on Postgres."""
    return value.is_type(TYPE.DECIMAL) and any(
        isinstance(number, CHOOSES) and any(x.is_type(*INTEGERS) for x in number.iter_expressions())
        for number in _get_operands(value)
        if number.is_type(TYPE.DECIMAL)
    )


def _can_be_too_large(number: exp.Expr, target: exp.Expr) -> bool:
    """Whether a whole number can be too large for the type of a cast."""
    number = number.unnest()
    if not number.type or number.is_int or isinstance(number, COUNTS):
        return False
    return INTEGER_SIZES.get(number.type.this, 0) > INTEGER_SIZES.get(target.this, 8)


def _is_whole(value: t.Optional[exp.Expr]) -> bool:
    """Whether an expression returns a number without a fraction, or its text."""
    if value is None:
        return False
    value = value.unnest()
    if isinstance(value, exp.Div):
        return False
    if items := _indexed_values(value, include_coercions=True):
        return all(isinstance(x, exp.Null) or _is_whole(x) for x in items)
    if isinstance(value, (exp.Ceil, exp.Floor, exp.Round, exp.Sign)):
        return _get_constant(value.args.get("decimals") or exp.Literal.number(0)) == 0
    if isinstance(value, (exp.StrToTime, exp.StrToUnix)):
        return not SECOND_FRACTION.search(value.args["format"].sql())
    if _is_seconds(value) or isinstance(value, exp.TimeToUnix):
        inner = value.expression or value.this  # What unix_timestamp() counts the seconds for
        while isinstance(inner, exp.Cast) and not inner.is_type(TYPE.DATE):
            inner = inner.this
        return inner.is_type(TYPE.DATE) or (isinstance(inner, exp.StrToTime) and _is_whole(inner))
    has_fractional_seconds = any(
        _is_seconds(x) and not _is_whole(x) for x in value.find_all(exp.Extract, exp.Second)
    )
    if not has_fractional_seconds and (
        value.is_int or value.is_type(*INTEGERS) or isinstance(value, COUNTS) or _is_ascii(value)
    ):
        return True
    if isinstance(value, (exp.Add, exp.Sub, exp.Mul, exp.Neg, exp.Abs)):
        operands = list(value.iter_expressions())
        return bool(operands) and all(_is_whole(x) for x in operands)
    if isinstance(value, (exp.Coalesce, exp.Nullif, exp.Greatest, exp.Least)):
        operands = list(value.iter_expressions())
        return bool(operands) and all(isinstance(x, exp.Null) or _is_whole(x) for x in operands)
    if isinstance(value, exp.Case):
        results = [if_.args["true"] for if_ in value.args.get("ifs", ())]
        if value.args.get("default") is not None:
            results.append(value.args["default"])
        return bool(results) and all(isinstance(x, exp.Null) or _is_whole(x) for x in results)
    return isinstance(value, exp.TimeToStr) and "." not in value.args["format"].sql()


def _is_seconds(value: t.Optional[exp.Expr]) -> bool:
    """Whether this gets the seconds of a time, or those since 1970. Postgres adds the fraction."""
    is_part = isinstance(value, exp.Extract) and value.name.lower() in ("epoch", "second")
    return is_part or isinstance(value, exp.Second)


def _can_have_fraction(dtype: exp.Expr) -> bool:
    if dtype.is_type(TYPE.DECIMAL) and dtype.expressions:
        return len(dtype.expressions) > 1 and dtype.expressions[1].name != "0"
    return dtype.is_type(*exp.DataType.REAL_TYPES)


def _get_minimum(number: exp.Expr) -> float:
    """Get the lowest value that a whole number can have, as far as that's known."""
    number = number.unnest()
    if number.is_int:
        return number.to_py()
    if isinstance(number, COUNTS):
        return 0
    if isinstance(number, exp.Cast) and number.is_type(*INTEGERS):
        return _get_minimum(number.this)
    if isinstance(number, exp.Add):
        return _get_minimum(number.this) + _get_minimum(number.expression)
    if isinstance(number, exp.Greatest):
        return max(map(_get_minimum, (number.this, *number.expressions)))
    return -math.inf


def _can_be_zero(divisor: exp.Expr) -> bool:
    """Whether a divisor can be 0, and no check as in `y != 0 AND x / y > 1` prevents it."""
    child, value = divisor.parent, _get_number(divisor)
    if value.is_number:
        return value.to_py() == 0
    if _get_minimum(value) > 0:
        return False
    if isinstance(value, exp.Nullif) and _get_constant(value.expression) == 0:
        return False
    while child and child.parent and not isinstance(child, (exp.Lambda, exp.Query)):
        # If one of these checks has this result for 0, the division makes no difference.
        checks, result, parent = [], False, child.parent
        if isinstance(parent, (exp.And, exp.Or)):
            checks = [parent.expression if child is parent.this else parent.this]
            result = isinstance(parent, exp.Or)
        elif isinstance(parent, exp.If) and child.arg_key in ("true", "false"):
            checks, result = [parent.this], child.arg_key == "false"
        elif isinstance(parent, exp.Case) and child.arg_key == "default":
            checks, result = [case.this for case in parent.args["ifs"]], True
        elif (
            isinstance(parent, exp.Select)
            and child.arg_key == "expressions"
            and not parent.args.get("group")
            and parent.args.get("where")
        ):
            checks, result = [parent.args["where"].this], False
        if isinstance(parent, (exp.If, exp.Case)):
            checks = list(filter(_selects, checks))
        if any(_is_true_for_zero(check, value) is result for check in checks):
            return False
        child = parent
    return True


def _is_true_for_zero(condition: exp.Expr, value: exp.Expr) -> t.Optional[bool]:
    """Whether a condition is true if a value is 0, or None if that depends on something else."""
    condition = condition.unnest()
    if isinstance(condition, exp.Not):
        result = _is_true_for_zero(condition.this, value)
        return None if result is None else not result
    if isinstance(condition, (exp.And, exp.Or)):
        decides = isinstance(condition, exp.Or)
        results = [_is_true_for_zero(x, value) for x in (condition.this, condition.expression)]
        return decides if decides in results else None if None in results else not decides
    if type(condition) in COMPARISONS:
        sides = [_get_number(side) for side in (condition.this, condition.expression)]
        if value in sides and all(side == value or side.is_number for side in sides):
            numbers = [0 if side == value else side.to_py() for side in sides]
            return COMPARISONS[type(condition)](*numbers)
    return None


def _get_number(value: exp.Expr) -> exp.Expr:
    """Get a number without a cast to a double, which is 0 for the same numbers."""
    value = value.unnest()
    while isinstance(value, exp.Cast) and value.is_type(TYPE.DOUBLE):
        value = value.this.unnest()
    return value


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


def _has_escape_class(parts: t.List[str], escapes: t.Tuple[str, ...]) -> bool:
    """Whether a pattern uses any of `escapes`, including inside a character class `[...]`."""
    for part in parts:
        if part in escapes:
            return True
        if part.startswith("["):
            inner = re.findall(r"\\.|.", part[1:-1], re.DOTALL)
            if any(token in escapes for token in inner):
                return True
    return False


def has_whitespace_class(parts: t.List[str]) -> bool:
    """Whether a pattern uses `\\s` or `\\S`, including inside a character class `[...]`."""
    return _has_escape_class(parts, ("\\s", "\\S"))


def has_digit_class(parts: t.List[str]) -> bool:
    """Whether a pattern uses `\\d` or `\\D`, including inside a character class `[...]`."""
    return _has_escape_class(parts, ("\\d", "\\D"))


def _can_match_nothing(pattern: str) -> bool:
    """
    Whether a pattern such as `,?` can match an empty text at the end or right after a match.

    An empty pattern is an exception.
    """
    if not pattern:
        return False
    try:
        # What a pattern needs around a match can be there, so look at the rest of it.
        after_any = LOOKBEHIND.sub(r"\1", pattern)
        alone = LOOKAHEAD.sub(r"\1", after_any)
        return (
            bool(re.compile(after_any).match("a", 1))
            or (alone != "" and bool(re.match(alone, "")))
            or bool(re.search(r"\(\?<?[=!]", alone))
        )
    except re.error:
        return True


def _can_match_longer(pattern: str) -> bool:
    """
    Whether the longest match can be longer than the first one, as for `,|, `.

    Postgres takes the longest one, and Java the first alternative that matches. This tries the
    alternatives, and all texts with four characters of the pattern.
    """
    parts = PATTERN_PART.findall(pattern)
    operators = "".join(part for part in parts if len(part) == 1)
    if re.search(r"[*+?}]\?|\{.*\||\|.*\{", operators):
        return True
    plain = "".join(
        ESCAPES.get(part[1], part[1]) if part[0] == "\\" else part.strip("[^]")
        for part in parts
        if part not in "()*+?{}^"
    )
    characters = sorted({*plain, *" 1a"})[:8]  # More would take too long.
    texts = map("".join, itertools.product(characters, repeat=4))
    regex = re.compile(pattern)
    for text in itertools.chain(plain.split("|"), texts):
        match = regex.search(text)
        ends = range(match.end() + 1, len(text) + 1) if match else ()
        if match and any(regex.fullmatch(text, match.start(), end) for end in ends):
            return True
    return False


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

            def call(value: t.Any) -> bool:
                if isinstance(value, str) != isinstance(other, str):
                    raise TypeError("In SQL, `false = 'false'` is true.")
                return compare(value, other) if is_first else compare(other, value)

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


# Core SQL language constructs that inherit from `exp.Func` in SQLGlot (not ordinary functions, or
# already checked by the cast/struct/array/operator rules above).
_CORE_SQL_FUNCS: t.Tuple[t.Type[exp.Expr], ...] = (
    exp.And,
    exp.Or,
    exp.Case,
    exp.If,
    exp.Coalesce,
    exp.Nullif,
    exp.Greatest,
    exp.Least,
    exp.Cast,
    exp.TryCast,
    exp.Array,
    exp.Struct,
    exp.Unnest,
    exp.Explode,
    exp.Count,
    exp.Sum,
)

# Functions whose behavior in affected write conditions has been verified against PySpark 4.3.0
# (subject to the specific difference checks in `get_difference`).
_VERIFIED_SHARED_FUNCS: t.Tuple[t.Type[exp.Expr], ...] = tuple(
    cls
    for cls in (
        # List, array, map, JSON-keys, and regex functions covered by `get_difference`
        exp.ArraySize,
        getattr(exp, "Cardinality", None),
        exp.ArrayContains,
        exp.ArrayOverlaps,
        exp.ArrayPosition,
        exp.ArrayRemove,
        exp.ArrayAppend,
        exp.ArrayPrepend,
        exp.ArrayConcat,
        exp.ArrayToString,
        exp.ArrayAgg,
        exp.ArrayUniqueAgg,
        exp.ArrayFilter,
        exp.Exists,
        exp.Flatten,
        exp.GenerateSeries,
        getattr(exp, "ElementAt", None),
        # Verified scalar math functions (`exp.Round` float/scale differences checked above;
        # `exp.Floor`/`exp.Ceil` rewrite NaN -> 0 in `statements.py` and intentionally allow native
        # DuckDB/Postgres results on ±Infinity and out-of-BIGINT-range values, while scaled forms
        # remain refused).
        exp.Abs,
        exp.Floor,
        exp.Ceil,
        exp.Round,
        exp.SafeDivide,
        # Verified string functions (`upper`, `lower`, `trim`, `instr` checked per input below)
        exp.Length,
        getattr(exp, "Ascii", None),
        exp.Concat,
        exp.ConcatWs,
        exp.Substring,
        exp.Left,
        exp.Right,
    )
    if cls is not None
)

_VERIFIED_DUCKDB_ONLY_FUNCS: t.Tuple[t.Type[exp.Expr], ...] = tuple(
    cls
    for cls in (
        # These parsed Spark functions have no corresponding Postgres call.
        # ARRAY_UNION itself is unavailable on both engines. The DuckDB
        # API uses a separate expression, checked after lowering.
        # Check the expression that actually reaches the generator. In
        # particular the Postgres API lowers split to REGEXP_SPLIT_TO_ARRAY,
        # whereas Spark SQL parsed as RegexpSplit emits REGEXP_SPLIT.
        # Postgres cannot execute the lambda calls emitted for parsed
        # transform and aggregate, even when the input array is constant.
        exp.Transform,
        exp.Reduce,
        exp.Map,
        exp.VarMap,
        exp.MapKeys,
        getattr(exp, "MapConcat", None),
        exp.ArraysZip,
        exp.RegexpSplit,
        exp.RegexpExtractAll,
        exp.ArrayCompact,
        exp.ArrayDistinct,
        exp.ArrayExcept,
        exp.ArrayIntersect,
        exp.JSONKeys,
        exp.ArraySort,
        SORT_ARRAY,
        # The Postgres API lowers these to a subquery or a bracket. Parsed
        # calls that remain as ARRAY_MIN, ARRAY_MAX or ARRAY_SLICE do not.
        exp.ArrayMax,
        exp.ArrayMin,
        exp.ArraySlice,
        getattr(exp, "ArrayInsert", None),
        getattr(exp, "JSONArrayLength", None),
    )
    if cls is not None
)

_VERIFIED_ANONYMOUS_SHARED = frozenset(
    {
        "ANY",
        "ARRAY_POSITION",
        "ASCII",
        "CARDINALITY",
        "REGEXP_SPLIT_TO_ARRAY",
    }
)
_VERIFIED_ANONYMOUS_DUCKDB = frozenset(
    {"ARRAY_INTERSECT", "GENERATE_SERIES", "LIST_SLICE", "LIST_SORT", "MAP_CONCAT"}
)
_VERIFIED_DATE_EXTRACT_PARTS = frozenset({"YEAR", "MONTH", "DAY"})
# DuckDB counts boundary crossings for month/quarter/year; Postgres rounds week/quarter.
_VERIFIED_DUCKDB_DATEDIFF_UNITS = frozenset({"DAY", "WEEK", "HOUR", "MINUTE", "SECOND"})
_VERIFIED_POSTGRES_DATEDIFF_UNITS = frozenset({"DAY", "MONTH", "YEAR", "HOUR", "MINUTE", "SECOND"})
# Map internal SQLGlot AST names to actionable public PySpark/SQL function names in refusal messages.
_PUBLIC_FUNC_NAMES: t.Dict[str, str] = {
    "date_str_to_date": "to_date",
    "day_of_week": "dayofweek",
    "ends_with": "endswith",
    "json_extract": "get_json_object",
    "json_extract_scalar": "get_json_object",
    "pg_typeof": "typeof",
    "str_position": "locate",
    "str_to_date": "to_date",
    "str_to_time": "to_timestamp",
    "str_to_unix": "unix_timestamp",
    "time_str_to_time": "to_timestamp",
    "time_to_str": "date_format",
    "time_to_unix": "unix_timestamp",
    "timestamp_trunc": "date_trunc",
    "ts_or_ds_add": "date_add",
    "ts_or_ds_to_date": "to_date",
}
# ASCII characters that non-ASCII Unicode codepoints can map to under upper/lower across Spark,
# DuckDB, and Postgres locales: ß->SS, ı->I, ſ->S, ﬀ..ﬆ->FF/FI/FL/FFI/FFL/ST, İ->i, K->k.
_CASE_FOLD_UNSAFE_ASCII = frozenset("FIKSfiks")


def _is_date_value(expr: t.Optional[exp.Expr]) -> bool:
    """Whether `expr` is provably a DATE value (not a text string or timezone-bearing timestamp)."""
    if expr is None:
        return False
    if isinstance(expr, exp.DateStrToDate):
        return _is_plain_text(expr.this)
    if isinstance(expr, exp.TsOrDsToDate):
        return not expr.args.get("format") and (
            expr.this.is_type(TYPE.DATE) or _is_plain_text(expr.this)
        )
    if isinstance(expr, exp.Cast):
        return expr.is_type(TYPE.DATE) and (
            expr.this.is_type(TYPE.DATE) or _is_plain_text(expr.this)
        )
    if (
        isinstance(expr, exp.Coalesce)
        and len(expr.expressions) == 1
        and isinstance(expr.this, exp.Anonymous)
        and expr.this.name.upper() == "TRY_STRPTIME"
        and expr.this.expressions
        and isinstance(expr.this.expressions[0], exp.Cast)
    ):
        return _is_date_value(expr.expressions[0]) and _is_date_value(expr.this.expressions[0].this)
    return expr.is_type(TYPE.DATE)


def _is_verified_case_fold(node: exp.Expr, is_duckdb: bool) -> bool:
    """Whether `upper`/`lower` is provably identical to Spark for all Unicode inputs."""
    if node.this is not None and node.this.is_string and node.this.name.isascii():
        return True
    cur: exp.Expr = node
    while (parent := cur.parent) is not None and (
        isinstance(parent, (exp.Paren, exp.Upper, exp.Lower))
        or (not is_duckdb and isinstance(parent, exp.Trim))
    ):
        cur = parent
    parent = cur.parent
    if isinstance(parent, (exp.EQ, exp.NEQ, exp.NullSafeEQ)):
        other = parent.expression if cur.arg_key == "this" else parent.this
        literals = [other] if other is not None else []
    elif isinstance(parent, exp.In) and cur.arg_key == "this" and parent.expressions:
        literals = list(parent.expressions)
    else:
        return False
    return bool(literals) and all(
        lit.is_string and lit.name.isascii() and not (_CASE_FOLD_UNSAFE_ASCII & set(lit.name))
        for lit in literals
    )


def get_unverified_function_difference(
    node: exp.Expr, session: _BaseSession, is_condition: bool = True
) -> t.Optional[str]:
    """
    Positive allowlist check for functions in affected row-selection conditions and stored values
    of UPDATE, DELETE and MERGE. Returns a refusal reason if `node` is a function whose relevant
    behavior has not been verified against PySpark 4.3.0 on the target engine for its inputs.
    """
    is_duckdb = session._is_duckdb
    if not is_duckdb and not session._is_postgres:
        return None
    context = "for affected write conditions" if is_condition else "for affected stored values"
    if UNVERIFIED_FUNCTION in node.meta:
        engine_name = "DuckDB" if is_duckdb else "Postgres"
        return (
            f"SQLFrame has not verified that `{node.meta[UNVERIFIED_FUNCTION]}` matches Spark "
            f"on {engine_name} {context}"
        )
    if not isinstance(node, exp.Func):
        return None
    if (
        SQLGLOT_VERSION < (30, 32)
        and isinstance(node, exp.Exists)
        and isinstance(node.expression, exp.Lambda)
    ):
        return f"SQLGlot omits the lambda of `exists` {context} on this version"
    has_scale = isinstance(node, (exp.Ceil, exp.Floor)) and bool(node.args.get("decimals"))
    if (
        isinstance(node, _CORE_SQL_FUNCS) or isinstance(node, _VERIFIED_SHARED_FUNCS)
    ) and not has_scale:
        return None
    if is_duckdb and isinstance(node, _VERIFIED_DUCKDB_ONLY_FUNCS):
        return None
    if isinstance(node, exp.TsOrDsToDate) and not node.args.get("format"):
        return None
    if isinstance(node, exp.DateStrToDate) and _is_plain_text(node.this):
        return None
    if not is_duckdb and isinstance(node, exp.Collate):
        return None
    if isinstance(node, (exp.Min, exp.Max)) and not node.expressions:
        return None
    if isinstance(node, exp.StrPosition) and not node.args.get("position"):
        return None
    if isinstance(node, exp.Trim):
        if not is_duckdb or (
            node.this is not None and node.this.is_string and node.this.name.isascii()
        ):
            return None
    if isinstance(node, (exp.Upper, exp.Lower)) and _is_verified_case_fold(node, is_duckdb):
        return None
    if isinstance(node, (exp.Year, exp.Month, exp.Day, exp.DayOfMonth)) and _is_date_value(
        node.this
    ):
        return None
    if (
        isinstance(node, exp.Extract)
        and node.this is not None
        and (
            (
                node.this.name.upper() in _VERIFIED_DATE_EXTRACT_PARTS
                and _is_date_value(node.expression)
            )
            or (
                not is_duckdb
                and node.this.name.upper() == "SECOND"
                and isinstance(node.parent, exp.Floor)
                and node.expression is not None
                and node.expression.is_type(TYPE.TIMESTAMP, TYPE.TIMESTAMPNTZ)
            )
        )
    ):
        return None
    if isinstance(node, (exp.DateAdd, exp.DateSub)) and _is_date_value(node.this):
        return None
    if (
        isinstance(node, exp.TsOrDsAdd)
        and (node.text("unit") or "DAY").upper() == "DAY"
        and _is_date_value(node.this)
    ):
        return None
    if (
        isinstance(node, exp.DateDiff)
        and (node.text("unit") or "DAY").upper()
        in (_VERIFIED_DUCKDB_DATEDIFF_UNITS if is_duckdb else _VERIFIED_POSTGRES_DATEDIFF_UNITS)
        and _is_date_value(node.this)
        and _is_date_value(node.expression)
    ):
        return None
    if isinstance(node, exp.Anonymous):
        if isinstance(node.parent, exp.Table):
            return None
        upper = node.name.upper()
        if upper in _VERIFIED_ANONYMOUS_SHARED or (
            is_duckdb and upper in _VERIFIED_ANONYMOUS_DUCKDB
        ):
            return None
        if (
            is_duckdb
            and upper == "TRY_STRPTIME"
            and isinstance(node.parent, exp.Coalesce)
            and isinstance(node.parent.parent, exp.Day)
            and _is_date_value(node.parent)
        ):
            return None
        raw_name = node.name.lower()
        func_name = _PUBLIC_FUNC_NAMES.get(raw_name, raw_name)
    elif isinstance(node, exp.Extract) and node.this is not None:
        func_name = f"extract({node.this.name.lower()})"
    else:
        raw_name = node.sql_name().lower()
        func_name = _PUBLIC_FUNC_NAMES.get(raw_name, raw_name)
    engine_name = "DuckDB" if is_duckdb else "Postgres"
    return f"SQLFrame has not verified that `{func_name}` matches Spark on {engine_name} {context}"
