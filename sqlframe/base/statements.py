"""
Get an UPDATE, DELETE or MERGE ready for the engine, so that it writes the same rows as in Spark.

`x[1]` is the second element of an array, but the value for the key 1 in a map. DuckDB and Postgres
count array positions from 1, so SQLGlot has to write `x[2]` for the array. For that it needs the
type of `x`, and a wrong number makes a statement write other rows. That is why

- the types come from the database when a statement runs, not from an earlier read of the table,
- the lookups of a statement are only written in this way if that works for all of them, because
  one that is still wrong could now find a row together with the others, and
- a statement is refused if its lookups are written in another way than before and something else in
  it can still return another result than in Spark.
"""

from __future__ import annotations

import re
import typing as t

from sqlglot import exp, parse_one
from sqlglot.dialects.dialect import Dialect
from sqlglot.errors import OptimizeError, ParseError, SchemaError
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.qualify_tables import qualify_tables
from sqlglot.optimizer.resolver import Resolver
from sqlglot.optimizer.scope import traverse_scope
from sqlglot.schema import MappingSchema

from sqlframe.base.differences import (
    CASE_INSENSITIVE,
    CHOOSES,
    DIFFERENCE,
    IS_RIGHT,
    LONG_HEX,
    OTHER_FLAGS,
    PATTERN_PART,
    SQLGLOT_VERSION,
    _array_comparison,
    _array_inputs,
    _array_leaves,
    _get_cast_values,
    _get_duckdb_version,
    _get_operands,
    _indexed_values,
    _is_double,
    _is_integer_result,
    _is_rounded_float,
    _is_whole,
    _result_inputs,
    _rounding_input,
    get_difference,
    get_unverified_function_difference,
    has_digit_class,
    has_whitespace_class,
    mark_positions_of_lambdas,
)
from sqlframe.base.lambdas import (
    had_ambiguous_parameter,
    is_lambda_parameter,
    rename_ambiguous_parameters,
)
from sqlframe.base.transforms import (
    CONTAINER_TYPES,
    ContainerTypeAnnotator,
    _infer_type,
    add_parentheses,
    is_one_based_lookup,
)

if t.TYPE_CHECKING:
    from sqlframe.base.session import _BaseSession
    from sqlframe.duckdb.session import DuckDBSession

ARRAY = exp.DataType.Type.ARRAY
UNKNOWN = exp.DataType.Type.UNKNOWN
UNBOUND_UPDATE_COLUMN = "unbound_update_column"
BOUND_UPDATE_INPUT = "bound_update_input"
_SPARK_WHITESPACE = r" \t\n\x0b\f\r"
_SPARK_DIGITS = "0-9"
_INTERNAL_TABLE_ALIAS = re.compile(r"t\d{6,9}|r[0-9a-f]{32}")


def _clean_display_sql(expr: exp.Expr, dialect: t.Any) -> str:
    """Render an expression for error messages without internal generated table aliases."""
    copy = expr.copy()
    for col in copy.find_all(exp.Column):
        if col.table and _INTERNAL_TABLE_ALIAS.fullmatch(col.table):
            col.set("table", None)
    return copy.sql(dialect)


WAY_OUT = (
    " To run it anyway, use `F.element_at(array, position + 1)` or `F.element_at(map, key)` instead of "
    "`[...]`, which SQLFrame doesn't check."
)

# SQLGlot's DuckDB generator parses the arguments of these again before 30.41, and then changes the
# number in a lookup a second time.
PARSED_TWICE = (
    exp.Distinct,
    exp.Initcap,
    exp.ParseTime,
    exp.StrToDate,
    exp.TsOrDsToDate,
    exp.UnixSeconds,
)


class StatementTypeAnnotator(ContainerTypeAnnotator):
    """Only finds types that are certain, because a wrong guess would write wrong rows."""

    def __init__(self, schema: MappingSchema, session: _BaseSession) -> None:
        super().__init__(schema=schema)
        self._session = session
        texts = {"returns": exp.DataType.build("ARRAY<VARCHAR>")}
        like_argument = {
            "annotator": lambda annotator, function: annotator._infer_by_args(function, "this")
        }
        self.expression_metadata = {
            **self.expression_metadata,
            exp.ArrayDistinct: like_argument,
            exp.ArrayRemove: like_argument,
            exp.JSONKeys: texts,
            exp.MapKeys: {
                "annotator": lambda annotator, function: annotator._set_type(
                    function, _array_of(annotator._get_content_types(function)[0])
                )
            },
            exp.RegexpExtractAll: texts,
            exp.RegexpSplit: texts,
        }
        if session._is_duckdb:
            # An array extremum has the element type. ROUND of a DOUBLE
            # still needs the DOUBLE-to-DECIMAL conversion, including for NaN.
            for function in (exp.ArrayMin, exp.ArrayMax):
                self.expression_metadata[function] = {
                    "annotator": lambda annotator, expr: annotator._set_type(
                        expr, _infer_type(annotator._get_content_types(expr)[0])
                    )
                }
            # SQLGlot merges the types of `x` and `path` in `x -> path`. For any `x`, DuckDB returns
            # JSON or, if the path has a wildcard, an array.
            for function in (exp.JSONExtract, exp.JSONExtractScalar):
                self.expression_metadata[function] = {"returns": UNKNOWN}

    def _infer_anonymous_type(self, function: exp.Anonymous) -> t.Optional[exp.DataType]:
        name = function.name.upper()
        if name == "REGEXP_SPLIT_TO_ARRAY":
            return exp.DataType.build("ARRAY<VARCHAR>")
        if self._session._is_duckdb and name in ("GENERATE_SERIES", "LIST_SORT"):
            element = self._get_content_types(function)[0] if name == "LIST_SORT" else None
            return _array_of(element)
        return super()._infer_anonymous_type(function)

    def _annotate_by_args(self, expression: t.Any, *args: t.Any, **kwargs: t.Any) -> t.Any:
        super()._annotate_by_args(expression, *args, **kwargs)
        arguments = [expression.args.get(arg) if isinstance(arg, str) else arg for arg in args]
        types = {
            x.type.this
            for argument in arguments
            for x in (argument if isinstance(argument, list) else [argument])
            if x and x.is_type(*CONTAINER_TYPES)
        }
        if len(types) > 1 or (
            isinstance(expression, (exp.Max, exp.Min)) and expression.expressions
        ):
            # The engine decides what it makes of, for example, an array and JSON. DuckDB returns
            # an array for max(x, 2).
            self._set_type(expression, UNKNOWN)
        return expression

    def _annotate_array(self, expression: exp.Array) -> exp.Array:
        super()._annotate_array(expression)
        # Older SQLGlot can lose the constructor's type when its single
        # element has an unknown type. The lookup still reads an array.
        if not expression.is_type(ARRAY) and expression.find(*_ROUNDING):
            self._set_type(
                expression,
                _array_of(self._merge_data_types([item.type for item in expression.expressions])),
            )
        return expression

    def _annotate_bracket(self, expression: exp.Bracket) -> exp.Bracket:
        is_in_variant = expression.this.is_type(exp.DataType.Type.VARIANT)
        super()._annotate_bracket(expression)
        if is_in_variant:
            # A part of a VARIANT is one too.
            self._set_type(expression, exp.DataType.Type.VARIANT)
        return expression

    def _takes_for_array(self, container: exp.Expr) -> bool:
        return container.is_type(exp.DataType.Type.VARIANT)


def _array_of(element: t.Optional[exp.Expr]) -> exp.DataType:
    return exp.DataType(this=ARRAY, expressions=[element.copy()] if element else [], nested=True)


def _get_value_assignments(statement: exp.Expr) -> t.List[t.Tuple[t.Optional[str], exp.Expr]]:
    """Get `(target_column_name, value_expr)` pairs for every explicit UPDATE or MERGE assignment."""
    assignments: t.List[t.Tuple[t.Optional[str], exp.Expr]] = []
    for update in statement.find_all(exp.Update):
        for expr in update.expressions:
            if isinstance(expr, exp.EQ) and expr.expression is not None:
                name = expr.this.name if isinstance(expr.this, exp.Expr) else str(expr.this)
                assignments.append((name, expr.expression))
    for insert in statement.find_all(exp.Insert):
        if isinstance(insert.expression, exp.Star) or not insert.expression:
            continue
        cols = insert.this.expressions if isinstance(insert.this, exp.Tuple) else []
        for idx, value in enumerate(insert.expression.expressions):
            if value is not None:
                col_expr = cols[idx] if idx < len(cols) else None
                name = (
                    (col_expr.name if isinstance(col_expr, exp.Expr) else str(col_expr))
                    if col_expr is not None
                    else None
                )
                assignments.append((name, value))
    return assignments


def _get_values(statement: exp.Expr) -> t.List[exp.Expr]:
    """Get the values that an UPDATE or MERGE stores."""
    return [value for _, value in _get_value_assignments(statement)]


def _get_star_assignments(statement: exp.Expr) -> t.Tuple[bool, bool]:
    """Return `(has_update_all, has_insert_all)` for MERGE star clauses."""
    has_update_all = any(
        isinstance(expr, exp.Star)
        for update in statement.find_all(exp.Update)
        for expr in update.expressions
    )
    has_insert_all = any(
        isinstance(insert.expression, exp.Star) for insert in statement.find_all(exp.Insert)
    )
    return has_update_all, has_insert_all


def _get_conditions(statement: exp.Expr) -> t.List[exp.Expr]:
    """Get the parts that decide which rows a statement writes, with the source of a MERGE."""
    where = statement.args.get("where")
    conditions = [where and where.this, statement.args.get("using"), statement.args.get("on")]
    conditions += [clause.args.get("condition") for clause in statement.find_all(exp.When)]
    return [condition for condition in conditions if condition]


# The names in the copy that is used to find types are ready, so SQLGlot must not change them again.
_KEEP_NAMES = ", normalization_strategy=case_sensitive"


def _read_schema(
    query: exp.Expr, session: _BaseSession
) -> t.Tuple[MappingSchema, t.Dict[str, exp.DataType]]:
    """
    Read the types of the columns that a query uses, for exactly the tables that it reads.

    Each of these tables gets a name of its own in the query, because tables in several schemas can
    share a name. Its columns don't change, because they refer to the table's alias.
    Also returns the ordered parsed column types for the target table in `FROM`.
    """
    tables = {
        id(source): source
        for scope in traverse_scope(query)
        for source in scope.sources.values()
        if isinstance(source, exp.Table) and isinstance(source.this, exp.Identifier)
    }
    names = [
        session._to_sql(exp.table_(*(table.args.get(part) for part in ("this", "db", "catalog"))))
        for table in tables.values()
    ]
    types = {name: session.catalog._get_column_types(name) for name in dict.fromkeys(names)}

    engine = session.execution_dialect
    from_table = query.args.get("from_")
    target_source = from_table.this if from_table else None
    target_types: t.Dict[str, exp.DataType] = {}
    for table, name in zip(tables.values(), names):
        if table is target_source:
            target_types = {
                _normalize(column, engine): _parse_type(type_, engine)
                for column, type_ in types[name].items()
            }
            break

    for dialect in (session.input_dialect, engine):  # like session._to_sql()
        normalize_identifiers(query, dialect=dialect)

    schema = MappingSchema(dialect=_KEEP_NAMES)
    used_names = {identifier.name for identifier in query.find_all(exp.Identifier)}
    for number, (table, name) in enumerate(zip(tables.values(), names)):
        table.set("db", exp.to_identifier(str(number)))
        table.set("catalog", None)
        columns = {_normalize(column, engine): type_ for column, type_ in types[name].items()}
        aliases = table.alias_column_names  # In `FROM t AS a(x, y)`
        if aliases:
            columns = dict(zip([*aliases, *list(columns)[len(aliases) :]], columns.values()))
            table.args["alias"].set("columns", None)
        if columns:
            schema.add_table(
                table,
                {
                    x: _parse_type(y, engine) if x in used_names else UNKNOWN
                    for x, y in columns.items()
                },
            )
    return schema, target_types


def _normalize(name: str, engine: Dialect) -> str:
    return engine.normalize_identifier(exp.to_identifier(name, quoted=True)).name


def _parse_type(dtype: str, engine: Dialect) -> exp.DataType:
    try:
        result = exp.DataType.build(dtype, dialect=engine)
    except ParseError:  # such as an ENUM
        return exp.DataType(this=UNKNOWN)
    for field in result.find_all(exp.Identifier):
        field.set("this", _normalize(field.name, engine))
    return result


def _name_tables_of_columns(query: exp.Expr, schema: MappingSchema) -> None:
    """
    Add the table to the columns of a statement and its subqueries, in the copy used to find types.

    In a subquery over a table function, a column that no other table there has can be from that
    function or from the statement. SQLGlot before 30.25 takes it for the statement's, with a type
    that can be wrong, and later versions raise an error. With the name of the function, whichever
    it is, the type is unknown.
    """
    for scope in traverse_scope(query):  # Subqueries come before the query around them.
        resolver = Resolver(scope, schema)
        known: t.Dict[str, str] = {}
        unread = []
        for table, source in scope.references:
            columns = resolver.get_source_columns(table)
            if not columns or "*" in columns:
                unread.append((table, source))
            for column_name in columns:
                known.setdefault(column_name, table)

        visible, parent = set(scope.sources), scope.parent
        while parent:
            visible.update(parent.sources)
            parent = parent.parent
        for column in scope.columns:
            if column.table and column.table in visible:
                continue
            # In `s.f` and `t.s.f`, `s` is a struct and `t` its table.
            parts = column.parts
            if len(parts) > 2 and parts[0].name in visible:
                table, parts = parts[0].name, parts[1:]
            else:
                # A function doesn't return the columns in its own arguments.
                others = (x for x, y in unread if column.find_ancestor(type(y)) is not y)
                table = known.get(parts[0].name) or next(others, None)
            if table and len(parts) > 1:
                column.replace(exp.Dot.build([exp.column(parts[0], table=table), *parts[1:]]))
            elif table:
                column.set("table", exp.to_identifier(table))


def _annotate(
    statement: exp.Expr, session: _BaseSession
) -> t.Tuple[MappingSchema, t.Dict[str, exp.DataType]]:
    """
    Find the types in a copy of a statement.

    SQLGlot only finds the types of columns in queries, so this moves the values and conditions to a
    query with the same tables.
    """
    source = statement.args.get("using")
    clauses = [clause.args.get("condition") for clause in statement.find_all(exp.When)]
    query = exp.Select(
        expressions=[*_get_values(statement), *(x for x in clauses if x)],
        from_=exp.From(this=statement.this),
        joins=[exp.Join(this=source, on=statement.args["on"])] if source else None,
        where=statement.args.get("where"),
    )
    schema = MappingSchema(dialect=_KEEP_NAMES)
    target_types: t.Dict[str, exp.DataType] = {}
    try:
        qualify_tables(query, dialect=session.input_dialect)
        schema, target_types = _read_schema(query, session)
        _name_tables_of_columns(query, schema)
        qualify(
            query,
            dialect=_KEEP_NAMES,
            schema=schema,
            expand_alias_refs=False,
            validate_qualify_columns=False,
            quote_identifiers=False,
            identify=False,
            # A statement can use columns that aren't in the schema, such as `rowid`.
            allow_partial_qualification=True,
        )
    except (OptimizeError, SchemaError):
        pass  # The types that depend on the rest stay unknown.
    StatementTypeAnnotator(schema, session).annotate(query)
    return schema, target_types


def _depends_on_type(
    lookup: exp.Bracket, engine: Dialect, index: t.Optional[exp.Expr] = None
) -> bool:
    """Whether SQLGlot writes a lookup, or the same with another `index`, differently for a map."""
    if is_one_based_lookup(lookup):
        return False
    texts = set()
    for dtype in (ARRAY, exp.DataType.Type.MAP):
        container = exp.column("x")
        container.type = dtype
        expressions = [(index or lookup.expressions[0]).copy()]
        args = {**lookup.args, "this": container, "expressions": expressions}
        texts.add(exp.Bracket(**args).sql(dialect=engine))
    return len(texts) > 1


def _has_number(lookup: exp.Bracket) -> bool:
    index = lookup.expressions[0]
    return not (
        index.is_string or isinstance(index, exp.Slice) or index.is_type(*exp.DataType.TEXT_TYPES)
    )


def _needs_offset(lookup: exp.Bracket, engine: Dialect) -> bool:
    """Whether the engine needs another number than Spark if this is a position in an array."""
    return _has_number(lookup) and _depends_on_type(lookup, engine, exp.Literal.number(1))


def _set_type(lookup: exp.Bracket, typed: exp.Bracket, session: _BaseSession) -> t.Optional[str]:
    """Tell SQLGlot what a lookup reads from. Returns the reason if the lookup would stay wrong."""
    if not _has_number(typed):
        return None
    function = lookup.find_ancestor(*PARSED_TWICE) if session._is_duckdb else None
    # element_at already counts from one. It must not hide an unverified unix_seconds
    # behind the double index shift in older SQLGlot versions.
    if isinstance(function, exp.UnixSeconds) and lookup.args.get("offset") == 1:
        return None
    if function and not (isinstance(function, exp.Distinct) and len(function.expressions) < 2):
        if SQLGLOT_VERSION < (30, 41):
            return (
                f"`{function.sql(session.input_dialect)}` needs SQLGlot 30.41, because older "
                "versions change the number in its lookup twice."
            )
    if not _needs_offset(lookup, session.execution_dialect):
        return None

    container = typed.this
    if not container.is_type(*CONTAINER_TYPES):
        return (
            f"Can't tell if `{lookup.sql(session.input_dialect)}` reads a map key or an array "
            f"position, because the type of `{lookup.this.sql(session.input_dialect)}` is "
            f"{str(container.type or 'unknown').lower()}. Cast it to its type first, for example "
            "with `.cast('map<int,string>')`."
        )
    lookup.this.type = container.type
    return None


def _has_wrong_position(lookup: exp.Bracket, typed: exp.Bracket, session: _BaseSession) -> bool:
    """Whether the engine reads another element than Spark with what SQLGlot writes."""
    engine, index = session.execution_dialect, lookup.expressions[0]
    if (
        not typed.this.is_type(ARRAY)
        or not _has_number(typed)
        or not _needs_offset(lookup, engine)
        or IS_RIGHT in typed.meta
    ):
        return False
    if not _depends_on_type(lookup, engine):
        return True  # SQLGlot only adds 1 if it knows that this is a whole number.
    if not session._is_duckdb or (index.is_int and index.to_py() >= -1):
        return False
    # DuckDB counts a position below 0 from the end of the array, where Spark has no element. That
    # can't happen with the last position.
    is_last = isinstance(index, exp.Sub) and isinstance(index.this, exp.ArraySize)
    return not (is_last and index.expression == exp.Literal.number(1))


def _count_from_one(lookup: exp.Bracket, session: _BaseSession) -> None:
    """Write a position for the engine, so that SQLGlot doesn't have to."""
    offset = session.execution_dialect.INDEX_OFFSET
    position: exp.Expr = exp.Add(
        this=exp.paren(lookup.expressions[0].unnest(), copy=False),
        expression=exp.Literal.number(offset - (lookup.args.get("offset") or 0)),
    )
    if session._is_duckdb:
        position = exp.Anonymous(this="GREATEST", expressions=[position, exp.Literal.number(0)])
    lookup.set("expressions", [position])
    lookup.set("offset", offset)


def _rewrite_char_class(
    inner: t.List[str], escape: str, neg_escape: str, chars: str
) -> t.Optional[t.List[str]]:
    if neg_escape in inner:
        if inner == [neg_escape]:
            return ["^", chars]
        if inner == ["^", neg_escape]:
            return [chars]
        return None
    if escape not in inner:
        return inner
    for idx, token in enumerate(inner):
        if token != escape:
            continue
        is_range_end = idx >= 2 and inner[idx - 1] == "-" and not (idx == 2 and inner[0] == "^")
        is_range_start = idx + 2 < len(inner) and inner[idx + 1] == "-"
        if is_range_end or is_range_start:
            return None
    return [chars if tok == escape else tok for tok in inner]


def _normalize_regex_pattern(pattern: str, is_duckdb: bool) -> t.Optional[str]:
    """
    Rewrite `\\s`/`\\S` (both engines) and `\\d`/`\\D` (Postgres) to Spark's exact ASCII classes
    `[ \\t\\n\\x0b\\f\\r]` and `[0-9]` so DuckDB and Postgres match Spark across locales.
    Returns None if the pattern needs no rewrite or uses constructs that can't be safely rewritten.
    """
    parts = PATTERN_PART.findall(pattern)
    needs_ws = has_whitespace_class(parts)
    needs_digit = not is_duckdb and has_digit_class(parts)
    if not (needs_ws or needs_digit):
        return None
    if any(part in ("\\Q", "[]", "[^]") for part in parts):
        return None
    unclassed = "".join(part for part in parts if not part.startswith(("[", "\\")))
    if CASE_INSENSITIVE.search(unclassed) or OTHER_FLAGS.search(unclassed):
        return None
    if not is_duckdb and LONG_HEX.search(pattern):
        return None

    rewritten: t.List[str] = []
    for part in parts:
        if part == "\\s":
            rewritten.append(f"[{_SPARK_WHITESPACE}]")
        elif part == "\\S":
            rewritten.append(f"[^{_SPARK_WHITESPACE}]")
        elif not is_duckdb and part == "\\d":
            rewritten.append(f"[{_SPARK_DIGITS}]")
        elif not is_duckdb and part == "\\D":
            rewritten.append(f"[^{_SPARK_DIGITS}]")
        elif part.startswith("["):
            inner: t.Optional[t.List[str]] = re.findall(r"\\.|.", part[1:-1], re.DOTALL)
            if inner is not None and needs_ws:
                inner = _rewrite_char_class(inner, "\\s", "\\S", _SPARK_WHITESPACE)
            if inner is not None and needs_digit:
                inner = _rewrite_char_class(inner, "\\d", "\\D", _SPARK_DIGITS)
            if inner is None:
                return None
            rewritten.append("[" + "".join(inner) + "]")
        else:
            rewritten.append(part)
    return "".join(rewritten)


def _get_source_columns(
    using: t.Optional[exp.Expr], schema: MappingSchema, engine: Dialect
) -> t.List[t.Tuple[str, exp.Expr]]:
    """Extract `(normalized_col_name, annotated_expr)` pairs from a MERGE USING source."""
    if using is None:
        return []
    inner = using.this if isinstance(using, exp.Subquery) else using
    if isinstance(inner, exp.Query):
        return [
            (_normalize(sel.alias_or_name, engine), sel.unalias())
            for sel in inner.selects
            if sel.alias_or_name
        ]
    if isinstance(inner, exp.Table):
        cols = []
        for col_name in schema.column_names(inner):
            col_expr = exp.column(col_name)
            col_expr.type = schema.get_column_type(inner, col_name)
            cols.append((_normalize(col_name, engine), col_expr))
        return cols
    return []


def _check_destination_type(
    col_name: str,
    target_type: t.Optional[exp.DataType],
    typed_val: exp.Expr,
    display_val: exp.Expr,
    session: _BaseSession,
    is_new: bool,
    has_unknown_lookup: bool = False,
) -> None:
    if not target_type or target_type.is_type(UNKNOWN):
        return
    typed_val = typed_val.unalias()
    if has_unknown_lookup and (not typed_val.type or typed_val.is_type(UNKNOWN)):
        return
    engine = session.execution_dialect
    # Postgres raises an error for text exceeding `varchar(n)`/`char(n)` (matching Spark INSERT),
    # rather than silently cutting it off like an explicit `CAST(... AS VARCHAR(n))`.
    check_type = (
        exp.DataType(this=target_type.this)
        if target_type.is_type(*exp.DataType.TEXT_TYPES) and target_type.expressions
        else target_type.copy()
    )
    stored = exp.Cast(this=typed_val.copy(), to=check_type)
    difference = get_difference(stored, session)
    if difference:
        rendered = _clean_display_sql(display_val.unalias(), session.input_dialect)
        raise _refuse(
            f"Storing `{rendered}` into column `{col_name}` of type "
            f"`{target_type.sql(engine)}` can have another result on {type(engine).__name__} than "
            f"in Spark: {difference}. The statement could then write other rows or values."
            + ("" if is_new else WAY_OUT)
        )


_ROUNDING = (exp.Floor, exp.Ceil, exp.Round)
_LONG_ARITHMETIC = (exp.Add, exp.Sub, exp.Mul, exp.Neg, exp.Abs)


def _uses_rounded_long(node: exp.Expr) -> bool:
    """Trace rounded values independently of the enclosing operation's result type."""
    node = node.unnest()
    if isinstance(node, (exp.Floor, exp.Ceil)):
        # FLOOR and CEIL on a DECIMAL return DECIMAL, but a later
        # BIGINT cast can feed LONG arithmetic. The caller checks the
        # width of the consuming operation before deciding to wrap.
        return True
    if isinstance(node, exp.Round):
        return _uses_rounded_long(_rounding_input(node))
    if isinstance(node, exp.Nullif):
        return _uses_rounded_long(node.this)
    if isinstance(node, exp.Cast):
        # A DECIMAL can carry the rounded value back to BIGINT. Only
        # integer arithmetic wraps, never arithmetic on that DECIMAL.
        return node.to.is_type(
            exp.DataType.Type.BIGINT, exp.DataType.Type.DECIMAL
        ) and _uses_rounded_long(node.this)
    if isinstance(node, (*CHOOSES, *_LONG_ARITHMETIC)):
        return any(_uses_rounded_long(item) for item in _result_inputs(node))
    return any(_uses_rounded_long(item) for item in _indexed_values(node, include_coercions=True))


def _wrap_long(node: exp.Expr) -> exp.Expr:
    """Evaluate one LONG operation in an exact wider type, then wrap as in non-ANSI Spark."""
    # A product of two signed 64-bit values fits DECIMAL(38, 0). Widen
    # before the operation so even a predicate can't overflow or be
    # simplified as if subtraction always preserved the ordering.
    calculation = node.copy()
    calculation.set("this", exp.cast(calculation.this, "decimal(38,0)"))
    half = exp.Literal.number(2**63)
    width = exp.Literal.number(2**64)
    shifted = exp.Add(this=calculation, expression=half.copy())
    # Both engines give a negative remainder for negative dividends.
    remainder = exp.Mod(this=exp.paren(shifted, copy=False), expression=width.copy())
    positive = exp.Add(this=remainder, expression=width.copy())
    residue = exp.Mod(this=exp.paren(positive, copy=False), expression=width)
    return exp.cast(exp.Sub(this=residue, expression=half), "bigint")


def _rounded_float_result(value: exp.Expr) -> t.Optional[bool]:
    """Return the common result kind (DOUBLE or LONG) of all rounded value arms."""
    for result in _get_cast_values(value.unalias()):
        if _is_whole(result) and any(
            isinstance(part, _ROUNDING) and _is_double(_rounding_input(part))
            for part in _get_operands(result)
        ):
            return not _is_integer_result(result)
    return None


def _widen_real_arrays(node: exp.Expr, node_map: t.Dict[int, exp.Expr]) -> None:
    """Promote the REAL side explicitly before DuckDB resolves a common array type."""
    elements = _array_leaves(node)
    if not elements or _get_duckdb_version() >= (2,):
        return
    if not any(x.is_type(exp.DataType.Type.FLOAT) for x in elements):
        return
    if not any(x.is_type(exp.DataType.Type.DOUBLE) or x.meta.get("is_double") for x in elements):
        return
    # Unmarked decimal literals, unlike Python doubles, have Spark decimal semantics.
    if any(x.is_type(exp.DataType.Type.DECIMAL) or _is_rounded_float(x) for x in elements):
        return

    def leaves(value: exp.Expr) -> t.Iterator[exp.Expr]:
        value = value.unnest()
        if isinstance(value, exp.Array):
            for member in value.expressions:
                yield from leaves(member)
        else:
            yield value

    for operand in _array_comparison(node):
        for part in leaves(operand):
            source = part.type
            depth = 0
            while source and source.is_type(ARRAY) and source.expressions:
                source = source.expressions[0]
                depth += 1
            if source and source.is_type(exp.DataType.Type.FLOAT):
                original = node_map.get(id(part))
                if original is None:
                    return
                target = exp.DataType.build("double")
                if depth:
                    # DuckDB may push a cast of the entire array to the other
                    # side of equality, narrowing a DOUBLE constant back to REAL.
                    for _ in range(depth - 1):
                        target = exp.DataType(this=ARRAY, expressions=[target], nested=True)
                    item = exp.to_identifier("element")
                    widen = exp.Lambda(
                        this=exp.Cast(this=item.copy(), to=target), expressions=[item]
                    )
                    original.replace(exp.Transform(this=original.copy(), expression=widen))
                else:
                    original.replace(exp.Cast(this=original.copy(), to=target))
    node.meta["widened_arrays"] = True


def _needs_integer_elements(value: exp.Expr) -> bool:
    """Whether the array resolves a common type before a scalar lookup can restore LONG."""
    depth = 0
    while isinstance(parent := value.parent, (exp.Paren, exp.Array, exp.Lambda, exp.Transform)):
        if isinstance(parent, (exp.Array, exp.Transform)):
            depth += 1
        # A DOUBLE here could round a BIGINT in a sibling element (even
        # another subarray) before we select it.
        if isinstance(parent, exp.Array) and len(parent.expressions) > 1:
            return True
        if isinstance(parent, exp.Transform) and parent.this is value:
            return True
        value = parent
    if isinstance(parent, exp.EQ) and isinstance(parent.parent, exp.Update):
        return False
    # Only scalar indexing can defer the cast. A slice or an index into
    # nested arrays leaves an array for the next operation (e.g. LIST_MIN).
    if isinstance(parent, exp.Bracket):
        return depth > 1 or any(isinstance(e, exp.Slice) for e in parent.expressions)
    return isinstance(parent, (exp.Predicate, exp.Func, exp.DPipe))


def _outside_long(value: exp.Expr) -> exp.Expr:
    return exp.or_(
        exp.LT(this=value.copy(), expression=exp.Literal.number(-(2**63))),
        exp.GTE(this=value.copy(), expression=exp.Literal.number(2**63)),
    )


def _wide_rounded_double(value: exp.Expr) -> exp.Expr:
    """Convert a whole DOUBLE outside BIGINT using the PySpark 4.3 / Java 17 reference.

    The predecessor of 1 is 1 - 2**-53. Multiplying by it steps a normal
    binary64 magnitude down by one representable value, including at powers
    of two. Find the coarsest decimal rounding strictly inside half that gap.
    Only two steps are needed: the powers of ten above and below the gap.

    At a gap of 2**32 the Java 17 reference sometimes picks the lower
    billion instead of the nearest one. Typed Spark inserts over a full
    decimal period (10**10 / gcd(10**10, 2**32) consecutive significands)
    give 947366400 as the last residue rounding up and 947366912 as the
    first rounding down. Apply that boundary only after trying 10 billion.
    """
    measure = """
        SELECT x, ABS(x - x * CAST('0.9999999999999999' AS DOUBLE PRECISION)) AS spacing
        FROM (SELECT :amount AS x) AS input_value
    """
    # DuckDB 1.2 rounds HUGEINT through DOUBLE with a variable scale.
    # Use integer remainders at both scales instead.
    conversion = """
        SELECT CAST(SIGN(x) AS BIGINT) * (n +
            CASE WHEN r * 2 < spacing THEN -r
                 WHEN (10 * step - r) * 2 < spacing THEN 10 * step - r
                 WHEN (r % step) * 2 < step OR
                      (spacing = 4294967296 AND n % 1000000000 >= 947366912) THEN -(r % step)
                 ELSE step - (r % step) END)
        FROM (
            SELECT x, n, spacing, step, n % (step * 10) AS r
            FROM (
                SELECT x, CAST(ABS(x) AS HUGEINT) AS n, spacing,
                    CAST(POWER(10, FLOOR(LOG10(spacing))) AS HUGEINT) AS step
                FROM ({measure}) AS measured
            ) AS whole
        ) AS parts
    """
    # A correlated scalar subquery evaluates the operand in its own scope
    # and lets the arithmetic reuse it without copying the user's expression.
    query = parse_one(conversion.format(measure=measure), read="duckdb")
    # DuckDB can bind a column in :amount to its own SELECT alias.
    names = {item.name.lower() for item in value.find_all(exp.Identifier)}
    alias = "x"
    while alias in names:
        alias += "_"
    if alias != "x":
        for item in query.find_all(exp.Identifier):
            if item.name == "x":
                item.set("this", alias)
    return exp.Subquery(this=exp.replace_placeholders(query, amount=value))


def _as_decimal(
    value: exp.Expr, target: exp.DataType, as_double: bool, *, safe: bool = False
) -> exp.Expr:
    """Bridge whole floats through BIGINT before scaling or losing significant digits."""
    convert = exp.TryCast if safe else exp.Cast
    amount = exp.paren(value.copy(), copy=False)
    in_range = exp.and_(
        exp.GTE(this=amount.copy(), expression=exp.Literal.number(-(2**63))),
        exp.LT(this=amount.copy(), expression=exp.Literal.number(2**63)),
    )
    whole = exp.cast(amount.copy(), "bigint")
    if as_double:
        # Spark ROUND(double) returns DOUBLE, unlike FLOOR/CEIL's LONG. On
        # PySpark 4.3.0 / Java 17 the decimal conversion drops insignificant
        # digits at these binary exponents. Round the exact integer in decimal
        # arithmetic so this doesn't depend on the engine's float formatting.
        exact = exp.cast(whole.copy(), "decimal(38,0)")
        whole = exp.Case(
            ifs=[
                exp.If(
                    this=exp.GTE(
                        this=exp.Abs(this=amount.copy()), expression=exp.Literal.number(2**power)
                    ),
                    true=exp.Round(this=exact.copy(), decimals=exp.Literal.number(-digits)),
                )
                for power, digits in ((63, 3), (61, 2), (58, 1))
            ],
            default=exact,
        )
    wide: exp.Expr = amount.copy()
    precision, *scale = (int(arg.name) for arg in target.expressions)
    if as_double and precision - (scale[0] if scale else 0) >= 19:
        # DuckDB can evaluate scalar subqueries on rows outside the CASE arm.
        # Only let the subquery see finite, wide values that fit HUGEINT.
        finite = exp.LT(
            this=exp.Abs(this=amount.copy()),
            expression=exp.cast(exp.Literal.string("1e38"), "double"),
        )
        operand = exp.Case(
            ifs=[exp.If(this=exp.and_(finite.copy(), _outside_long(amount)), true=amount.copy())]
        )
        rounded = _wide_rounded_double(operand)
        wide = exp.Case(
            ifs=[exp.If(this=finite, true=convert(this=rounded, to=target.copy()))],
            default=convert(this=amount.copy(), to=target.copy()),
        )
    # Spark stores NULL for a non-finite rounded DOUBLE. Only FLOOR
    # and CEIL keep the native conversion for infinite inputs.
    special: exp.Expr = exp.EQ(
        this=amount.copy(), expression=exp.cast(exp.Literal.string("NaN"), "double")
    )
    if as_double:
        special = exp.or_(
            special,
            exp.EQ(
                this=exp.Abs(this=amount.copy()),
                expression=exp.cast(exp.Literal.string("Infinity"), "double"),
            ),
        )
    return exp.Case(
        ifs=[
            exp.If(this=in_range, true=convert(this=whole, to=target.copy())),
            exp.If(this=special, true=exp.Null()),
        ],
        default=convert(this=wide, to=target.copy()),
    )


def _rewrite_floor_ceil(node: exp.Expr, *, direct: bool) -> exp.Expr:
    """Only a direct write keeps the native extreme. Consumers read Spark's LONG."""
    arg = exp.paren(node.this.copy(), copy=False)
    branches = [
        exp.If(
            this=exp.EQ(this=arg.copy(), expression=exp.cast(exp.Literal.string("NaN"), "double")),
            true=exp.Literal.number(0),
        )
    ]
    result = node.copy()
    if not direct:
        # No DOUBLE reaches this CASE's result type. In particular, the
        # largest LONG cannot be represented by a DOUBLE. Check NaN first
        # because both engines order it above positive infinity.
        branches.extend(
            [
                exp.If(
                    this=exp.GTE(this=arg.copy(), expression=exp.Literal.number(2**63)),
                    true=exp.cast(exp.Literal.number(2**63 - 1), "bigint"),
                ),
                exp.If(
                    this=exp.LT(this=arg, expression=exp.Literal.number(-(2**63))),
                    true=exp.cast(exp.Literal.number(-(2**63)), "bigint"),
                ),
            ]
        )
        result = exp.cast(result, "bigint")
    return exp.Case(ifs=branches, default=result)


def _is_regex_list_function(node: exp.Expr) -> bool:
    return isinstance(node, (exp.RegexpSplit, exp.RegexpExtractAll)) or (
        isinstance(node, exp.Anonymous) and node.name.upper() == "REGEXP_SPLIT_TO_ARRAY"
    )


def prepare_statement(statement: exp.Expr, session: _BaseSession) -> exp.Expr:
    """
    Get an UPDATE, DELETE or MERGE ready for SQLGlot's generator.

    Raises an error if the statement could now write other rows or values than in Spark. If SQLFrame
    can't find the type for one of the lookups, the statement stays as it was.
    """
    if not session._is_duckdb:
        return statement  # Postgres counts from 1 too, but SQLFrame doesn't read its types yet.

    engine, to_sql = session.execution_dialect, session._to_sql
    prepared = statement.copy()
    for lambda_ in prepared.find_all(exp.Lambda):
        rename_ambiguous_parameters(lambda_, are_columns_qualified=True)
    lookups = list(prepared.find_all(exp.Bracket))
    if session._is_duckdb and lookups and isinstance(prepared, exp.Merge):
        # A MERGE qualifies stored columns against USING. A lambda variable
        # still belongs to its binder, even if the source has the same name.
        for value in _get_values(prepared):
            for column in value.find_all(exp.Column):
                if column.table and is_lambda_parameter(column):
                    if any(len(fn.expressions) > 1 for fn in value.find_all(exp.Lambda)):
                        raise _refuse(
                            "DuckDB counts lambda positions from one. Cannot verify a stored "
                            "lambda with several parameters against Spark."
                        )
                    column.set("table", None)
    for lookup in lookups:
        # DuckDB doesn't need them for these.
        if not (session._is_duckdb and isinstance(lookup.this, (exp.Case, exp.Cast))):
            add_parentheses(lookup)
    # Older generators can already emit the right index for an array,
    # while still comparing its LONG elements as DOUBLE. Include those
    # lookups even when the rendered position doesn't change.
    rounded_elements = bool(lookups) and (
        any(_indexed_values(lookup) for lookup in lookups)
        or any(
            _needs_integer_elements(array) and array.find(exp.Floor, exp.Ceil)
            for array in prepared.find_all(exp.Array, exp.Transform)
        )
    )
    # These statements failed or were wrong before, so there is no earlier result to keep.
    is_new = (
        rounded_elements
        # Binding a local SQL input requires checking that write. It
        # cannot resolve a different, still unbound column in the UPDATE.
        or (
            UNBOUND_UPDATE_COLUMN not in statement.meta
            and any(BOUND_UPDATE_INPUT in col.meta for col in prepared.find_all(exp.Column))
        )
        or had_ambiguous_parameter(prepared, session.input_dialect)
        or (prepared != statement and to_sql(prepared) != to_sql(statement))
    )

    unbound = statement.meta.get(UNBOUND_UPDATE_COLUMN)
    if not (unbound or is_new or any(_depends_on_type(lookup, engine) for lookup in lookups)):
        return statement

    # `_annotate` moves the parts of this copy, so find out before which ones belong together. That
    # only works for equal trees: `lookups` is in the order from before the parentheses.
    typed = prepared.copy()
    typed_nodes = list(zip(typed.walk(), prepared.walk()))
    typed_lookups = [
        (lookup, typed_lookup)
        for typed_lookup, lookup in typed_nodes
        if isinstance(lookup, exp.Bracket)
    ]
    conditions = list(zip(*map(_get_conditions, (statement, prepared, typed))))
    value_targets = [col_name for col_name, _ in _get_value_assignments(statement)]
    values = list(zip(*map(_get_values, (statement, prepared, typed))))
    typed_using = typed.args.get("using")
    schema, target_types = _annotate(typed, session)

    problems = [_set_type(lookup, typed_lookup, session) for lookup, typed_lookup in typed_lookups]
    if session._is_duckdb:
        for *_, part in (*conditions, *values):
            mark_positions_of_lambdas(part)
    for lookup, typed_lookup in typed_lookups:
        if _has_wrong_position(lookup, typed_lookup, session):
            if is_new or _depends_on_type(lookup, engine):
                _count_from_one(lookup, session)
            else:
                typed_lookup.meta[DIFFERENCE] = (
                    "positions start at 1 there, and SQLFrame only converts plain numbers"
                )

    def is_changed(part: t.Tuple[exp.Expr, exp.Expr, exp.Expr]) -> bool:
        return to_sql(part[0]) != to_sql(part[1])

    # A write is atomic. A corrected lookup in one assignment or clause requires
    # checking the functions in every other assignment before submitting any of it.
    affected = is_new or any(map(is_changed, conditions)) or any(map(is_changed, values))
    if unbound and (not affected or any(problems)):
        raise ValueError(f"Column `{unbound}` does not exist in the table.")
    checked_values = values if affected else []
    checks = [(part, part) for *_, part in conditions if affected]
    checks += [(part, None) for *_, part in checked_values]
    node_map = {id(typed_node): node for typed_node, node in typed_nodes}
    json_keys: t.List[t.Tuple[exp.JSONKeys, exp.Expr]] = []
    pattern_rewrites: t.List[t.Tuple[exp.Expr, str]] = []
    float_rewrites: t.Dict[int, exp.Expr] = {}
    rounding_rewrites: t.Dict[int, t.Tuple[exp.Expr, bool]] = {}
    decimal_casts: t.Dict[int, t.Tuple[exp.Cast, bool]] = {}
    decimal_targets: t.Dict[int, t.Tuple[exp.DataType, bool]] = {}
    for part, condition in checks:
        for node in part.walk():
            if _is_regex_list_function(node):
                pattern = node.expression or node.expressions[1]
                if pattern.is_string:
                    normalized = _normalize_regex_pattern(pattern.name, session._is_duckdb)
                    if normalized is not None:
                        prepared_pattern = node_map.get(id(pattern))
                        if prepared_pattern is not None:
                            pattern_rewrites.append((prepared_pattern, normalized))
                            pattern.meta[IS_RIGHT] = True
            if node.meta.get("is_double"):
                prepared_node = node_map.get(id(node))
                if prepared_node is not None and not isinstance(prepared_node.parent, exp.Cast):
                    float_rewrites[id(prepared_node)] = prepared_node
            if (
                isinstance(node, _LONG_ARITHMETIC)
                and _is_integer_result(node)
                and _uses_rounded_long(node)
                and (calculation := node_map.get(id(node))) is not None
            ):
                calculation.meta["wrap_long"] = True
            if isinstance(node, _ROUNDING) and _is_whole(node):
                keep_integer = _is_integer_result(_rounding_input(node))
                handle_nan = (
                    isinstance(node, (exp.Floor, exp.Ceil))
                    and _is_double(node.this)
                    and not node.this.is_type(
                        *exp.DataType.INTEGER_TYPES,
                        exp.DataType.Type.DECIMAL,
                        *exp.DataType.TEXT_TYPES,
                    )
                )
                prepared_node = node_map.get(id(node))
                if prepared_node is not None and (keep_integer or handle_nan):
                    rounding_rewrites[id(prepared_node)] = (prepared_node, keep_integer)
            if (
                isinstance(node, exp.Cast)
                and node.to.is_type(exp.DataType.Type.DECIMAL)
                and node.to.expressions
                and (rounded := _rounded_float_result(node.this)) is not None
                and isinstance(cast := node_map.get(id(node)), exp.Cast)
            ):
                decimal_casts[id(cast)] = (cast, rounded)
            if session._is_duckdb:
                _widen_real_arrays(node, node_map)
                if isinstance(node, exp.JSONKeys) and (keys := node_map.get(id(node))) is not None:
                    json_keys.append((node, keys))
                if (
                    isinstance(node, exp.ArrayRemove)
                    and (
                        node.expression.is_type(*exp.DataType.FLOAT_TYPES)
                        or node.expression.meta.get("is_double")
                    )
                    and (elements := _array_inputs(node.this))
                    and all(isinstance(x, exp.Null) or _is_integer_result(x) for x in elements)
                    and (remove := node_map.get(id(node))) is not None
                ):
                    # LIST_FILTER otherwise keeps the original LONG elements.
                    # Coerce before comparing as Spark also rounds to FLOAT
                    # before removal when that is the common element type.
                    target = (
                        "array<float>"
                        if node.expression.is_type(exp.DataType.Type.FLOAT)
                        else "array<double>"
                    )
                    remove.set("this", exp.Cast(this=remove.this, to=exp.DataType.build(target)))
            if (
                isinstance(node, exp.ArrayContains)
                and isinstance(node.this, exp.Array)
                and len(node.this.expressions) == 1
                and _is_integer_result(item := node.this.expressions[0])
                and item.find(exp.Floor, exp.Ceil)
                and _is_integer_result(node.expression)
                and isinstance(original := node_map.get(id(node)), exp.ArrayContains)
            ):
                # For one element Spark uses nullable equality. DuckDB's
                # array_contains would return false for [NULL] instead.
                original.replace(
                    exp.EQ(this=original.this.expressions[0], expression=original.expression)
                )
                node = exp.EQ(this=item.copy(), expression=node.expression.copy())
            difference = get_difference(node, session, condition)
            if difference:
                display = node_map.get(id(node), node)
                raise _refuse(
                    f"`{_clean_display_sql(display, session.input_dialect)}` can have another "
                    f"result on {type(engine).__name__} than in Spark: {difference}. The "
                    "statement could then write other rows or values." + ("" if is_new else WAY_OUT)
                )

    problem = next(filter(None, problems), None)
    # If we have to leave every lookup unchanged, keep the existing destination checks
    # but don't apply the verified-function rule to a write we won't change.
    if not problem:
        for part, condition in checks:
            for node in part.walk():
                unverified = get_unverified_function_difference(
                    node, session, is_condition=condition is not None
                )
                if unverified:
                    display = node_map.get(id(node), node)
                    raise _refuse(
                        f"`{_clean_display_sql(display, session.input_dialect)}` can have another "
                        f"result on {type(engine).__name__} than in Spark: {unverified}. The "
                        "statement could then write other rows or values."
                        + ("" if is_new else WAY_OUT)
                    )
    if target_types:
        has_unknown_lookup = bool(problem)
        for index, (col_name, (_, prepared_val, typed_val)) in enumerate(
            zip(value_targets, checked_values)
        ):
            if col_name is not None:
                target_type = target_types.get(_normalize(col_name, engine))
                # DuckDB rounds the exact literal 1.005 to 1.01 for DECIMAL. Forcing
                # it through binary DOUBLE first would store 1.00 instead.
                if target_type and target_type.is_type(exp.DataType.Type.DECIMAL):
                    if (rounded := _rounded_float_result(typed_val)) is not None:
                        decimal_targets[index] = (target_type, rounded)
                    literal = prepared_val.unalias().unnest()
                    if isinstance(literal, exp.Neg):
                        literal = literal.this
                    if literal.is_number:
                        float_rewrites.pop(id(literal), None)
                _check_destination_type(
                    col_name,
                    target_type,
                    typed_val,
                    prepared_val,
                    session,
                    is_new,
                    has_unknown_lookup,
                )
        has_update_all, has_insert_all = _get_star_assignments(statement)
        if affected and (has_update_all or has_insert_all):
            src_cols = _get_source_columns(typed_using, schema, engine)
            if has_update_all:
                for src_name, src_expr in src_cols:
                    _check_destination_type(
                        src_name,
                        target_types.get(src_name),
                        src_expr,
                        node_map.get(id(src_expr), src_expr),
                        session,
                        is_new,
                        has_unknown_lookup,
                    )
            if has_insert_all:
                target_items = list(target_types.items())
                by_name = all(src_name in target_types for src_name, _ in src_cols)
                pairs = (
                    [
                        (src_name, target_types[src_name], src_expr)
                        for src_name, src_expr in src_cols
                    ]
                    if by_name
                    else [
                        (t_name, t_type, src_expr)
                        for (t_name, t_type), (_, src_expr) in zip(target_items, src_cols)
                    ]
                )
                for col_name, target_type, src_expr in pairs:
                    _check_destination_type(
                        col_name,
                        target_type,
                        src_expr,
                        node_map.get(id(src_expr), src_expr),
                        session,
                        is_new,
                        has_unknown_lookup,
                    )

    if problem and is_new:
        raise _refuse(problem)
    if problem:
        return statement
    if json_keys:
        # DuckDB accepts trailing commas and rejects trailing content. A
        # tolerant cast to JSON can therefore silently change the selected rows.
        for node, keys in json_keys:
            if not node.this.is_type(
                *exp.DataType.TEXT_TYPES, exp.DataType.Type.JSON, exp.DataType.Type.NULL
            ):
                raise _refuse(
                    f"Cannot verify json_object_keys in `{_clean_display_sql(keys, session.input_dialect)}` "
                    "against Spark because its input is not known to be text or JSON."
                )
        duckdb = t.cast("DuckDBSession", session)
        parser = duckdb._json_keys_function
        # The connection may have been passed to SQLFrame with an active
        # transaction that predates registration.
        if (
            parser is None
            or not duckdb._conn.execute(
                "SELECT 1 FROM duckdb_functions() WHERE function_name = ?", [parser]
            ).fetchone()
        ):
            raise _refuse(
                f"Cannot verify json_object_keys in `{_clean_display_sql(json_keys[0][1], session.input_dialect)}` "
                "against Spark because the DuckDB "
                "connection cannot see the Spark JSON parser."
            )
        for _, keys in json_keys:
            keys.replace(exp.Anonymous(this=parser, expressions=[keys.this]))
    for prepared_pattern, normalized in pattern_rewrites:
        prepared_pattern.set("this", normalized)
    for prepared_float in float_rewrites.values():
        prepared_float.replace(exp.cast(prepared_float.copy(), "double"))
    # Rewrite inside out. A surrounding function or cast copies its input.
    direct = {id(value.unalias().unnest()) for value in _get_values(prepared)}
    for rounding, keep_integer in reversed(rounding_rewrites.values()):
        if keep_integer:
            rounding.replace(exp.paren(rounding.this.copy(), copy=False))
        else:
            rounding.replace(_rewrite_floor_ceil(rounding, direct=id(rounding) in direct))
    # A DECIMAL input can use native rounding and still have a BIGINT
    # consumer. Apply the arithmetic check even when rounding was unchanged.
    if checks:
        for operation in reversed(list(prepared.find_all(*_LONG_ARITHMETIC))):
            if operation.meta.get("wrap_long"):
                operation.replace(_wrap_long(operation))
    for cast, rounded in reversed(decimal_casts.values()):
        cast.replace(_as_decimal(cast.this, cast.to, rounded, safe=isinstance(cast, exp.TryCast)))
    # A function's output name belongs in SELECT, never on the RHS of SET or in VALUES.
    for _, value, _ in checked_values:
        if isinstance(value, exp.Alias):
            value.replace(value.unalias())
    if decimal_targets:
        assignments = _get_values(prepared)
        for index, (target, rounded) in decimal_targets.items():
            value = assignments[index]
            value.replace(_as_decimal(value, target, rounded))
    return prepared


def _refuse(reason: str) -> ValueError:
    return ValueError(f"SQLFrame didn't run this statement, so no rows were changed. {reason}")
