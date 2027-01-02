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
    COMPARISONS,
    DIFFERENCE,
    INTEGER_SIZES,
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
    _get_offset,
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
JSONS = (exp.DataType.Type.JSON, exp.DataType.Type.JSONB)
UNKNOWN = exp.DataType.Type.UNKNOWN
UNBOUND_UPDATE_COLUMN = "unbound_update_column"
MERGE_INNER_COLUMN = "merge_inner_column"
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
        if hasattr(exp, "Cardinality"):
            self.expression_metadata[exp.Cardinality] = {"returns": exp.DataType.Type.INT}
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
        if name == "CARDINALITY":
            return exp.DataType.build("INT")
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
        inner = expression.this
        if (
            self._session._is_postgres
            and isinstance(inner, exp.Bracket)
            and inner.this.is_type(ARRAY)
            and not inner.is_type(ARRAY, *JSONS)
        ):
            # Postgres reports `text[][]` as `text[]`, and `v[1][2]` is always one position in `v`.
            self._set_type(expression, inner.type.copy() if inner.type else None)
            self._set_type(inner, ARRAY)
            return expression
        is_in_variant = inner.is_type(exp.DataType.Type.VARIANT)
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
    # A PostgreSQL subquery can compare every array projected by a star. Its
    # column names only become visible when qualify() expands it.
    has_star = session._is_postgres and any(
        _is_star_projection(proj)
        for select in query.find_all(exp.Select)
        for proj in select.expressions
    )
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
                    x: _parse_type(y, engine) if has_star or x in used_names else UNKNOWN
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
            if not table:
                continue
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
    for function in list(query.find_all(exp.Explode)):
        parent = function.parent
        if isinstance(parent, exp.Alias) and isinstance(parent.parent, exp.From):
            # SQLFrame's array_max() and array_min() have this on Postgres. SQLGlot needs the same as
            # for `FROM UNNEST(a) AS x(x)` to find out which columns are from the function.
            name = parent.args["alias"]
            alias = exp.TableAlias(this=name, columns=[name.copy()])
            parent.replace(exp.Unnest(expressions=[function.this], alias=alias))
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
    index, number = lookup.expressions[0].unnest(), offset - (lookup.args.get("offset") or 0)
    position: exp.Expr = (
        exp.Literal.number(index.to_py() + number)
        if index.is_int
        else exp.Add(this=exp.paren(index, copy=False), expression=exp.Literal.number(number))
    )
    if session._is_duckdb:
        position = exp.Anonymous(this="GREATEST", expressions=[position, exp.Literal.number(0)])
    lookup.set("expressions", [position])
    lookup.set("offset", offset)


def _get_chain(lookup: exp.Bracket) -> t.List[exp.Bracket]:
    """Get the lookups in `x[1][2]`, starting with `x[1]`."""
    chain = [lookup]
    while isinstance(chain[0].this.unnest(), exp.Bracket):
        chain.insert(0, chain[0].this.unnest())
    return chain


def _is_in_json_of_array(chain: t.List[exp.Bracket]) -> bool:
    """Whether these lookups can read a part of the JSON in an array."""
    dtype = chain[0].this.type
    if len(chain) < 2 or not dtype or not dtype.is_type(ARRAY) or not _has_number(chain[0]):
        return False
    while dtype.is_type(ARRAY) and dtype.expressions:
        dtype = dtype.expressions[0]
    return dtype.is_type(*JSONS) and not any(
        is_one_based_lookup(lookup) or isinstance(lookup.expressions[0], exp.Slice)
        for lookup in chain
    )


def _look_up_json_in_array(
    chain: t.List[exp.Bracket], typed: t.List[exp.Bracket], session: _BaseSession
) -> t.Tuple[exp.Expr, t.List[exp.Bracket], t.List[t.List[exp.Bracket]], int]:
    """
    Write lookups such as `js[0][1]` for Postgres.

    In an array of JSON that's `(js[1])[1]`, and `js[1][2]` in one with two dimensions. Postgres has
    the same type for both, but only the right one isn't NULL.
    """
    is_json = typed[-1].is_type(exp.DataType.Type.JSON)
    # Only JSON has keys.
    keys = (number for number, lookup in enumerate(typed) if not _has_number(lookup))
    max_dimensions = next(keys, len(typed))
    results: t.List[exp.Expr] = []
    first_array_brackets: t.List[exp.Bracket] = []
    all_array_brackets: t.List[t.List[exp.Bracket]] = []
    for dimensions in range(max_dimensions, 0, -1):
        result = chain[-1].copy()
        branch_chain = _get_chain(result)
        array_brackets = branch_chain[:dimensions]
        if not first_array_brackets:
            first_array_brackets = array_brackets
        all_array_brackets.append(array_brackets)
        for number, lookup in enumerate(branch_chain):
            if number < dimensions:
                _count_from_one(lookup, session)
            else:
                lookup.set("offset", 1)  # JSON counts from 0, so this keeps the number.
            if number == dimensions:
                # Only JSONB has positions.
                part = (
                    exp.cast(lookup.this.unnest(), "jsonb", copy=False)
                    if is_json
                    else lookup.this.unnest()
                )
                lookup.set("this", exp.paren(part, copy=False))
            elif number:
                lookup.set("this", lookup.this.unnest())
        is_cast = is_json and dimensions < len(chain)
        results.append(exp.cast(result, "json", copy=False) if is_cast else result)
    replacement = (
        exp.func("COALESCE", *results, copy=False)
        if len(results) > 1
        else exp.paren(results[0], copy=False)
    )
    chain[-1].replace(replacement)
    return replacement, first_array_brackets, all_array_brackets, max_dimensions


def _unwrap_parens(expr: exp.Expr) -> exp.Expr:
    """Strip explicit parentheses without unwrapping subqueries."""
    while isinstance(expr, exp.Paren):
        expr = expr.this
    return expr


def _is_known_1d_array(expr: exp.Expr) -> bool:
    """Whether a Postgres array expression is guaranteed to have at most one dimension."""
    expr = _unwrap_parens(expr)
    if isinstance(expr, exp.Array):
        return not any(x.is_type(ARRAY) or isinstance(x, exp.Array) for x in expr.expressions)
    if isinstance(expr, (exp.RegexpSplit, exp.JSONKeys, exp.MapKeys, exp.GenerateSeries)):
        return True
    return isinstance(expr, exp.Anonymous) and expr.name.upper() == "REGEXP_SPLIT_TO_ARRAY"


def _ensure_one_based(lookup: exp.Bracket, session: _BaseSession) -> None:
    """Make a Postgres array lookup explicitly 1-based so SQLGlot won't adjust its index again."""
    if not (lookup.args.get("offset") or lookup.args.get("source_offset")):
        _count_from_one(lookup, session)
    lookup.set("offset", session.execution_dialect.INDEX_OFFSET)
    lookup.set("source_offset", None)


def _postgres_lower_position(array: exp.Expr, dim: int, one_based_pos: exp.Expr) -> exp.Expr:
    """Offset a 1-based Spark position by `ARRAY_LOWER(array, dim)` for custom lower bounds."""
    lower = exp.Anonymous(this="ARRAY_LOWER", expressions=[array.copy(), exp.Literal.number(dim)])
    if one_based_pos.is_int:
        delta = one_based_pos.to_py() - 1
        if delta == 0:
            return lower
        return exp.Add(this=lower, expression=exp.Literal.number(delta))
    delta_expr = exp.Sub(
        this=exp.paren(one_based_pos.copy(), copy=False),
        expression=exp.Literal.number(1),
    )
    return exp.Add(this=lower, expression=delta_expr)


def _multidim_runtime_error(
    array: exp.Expr, detail: str, ndims_expr: exp.Expr, session: _BaseSession
) -> exp.Expr:
    """Build a Postgres runtime error message for multidimensional arrays with unreliable attndims."""
    col = _clean_display_sql(array, session.input_dialect)
    prefix = (
        f"SQLFrame Postgres runtime guard stopped this statement because `{col}` {detail} (ndims="
    )
    suffix = (
        "). Rows from this statement were rolled back; if inside an open transaction, roll back "
        "the transaction. Declare array dimensions explicitly (for example, `INT[][]`), index all "
        "dimensions (for example, `v[0][0]`), or normalize to 1D arrays before running the write."
    )
    return exp.DPipe(
        this=exp.DPipe(this=exp.Literal.string(prefix), expression=ndims_expr.copy()),
        expression=exp.Literal.string(suffix),
    )


def _get_size_array(node: exp.Expr) -> t.Optional[exp.Expr]:
    """Return the array argument of `size(v)` or `cardinality(v)` across SQLGlot versions."""
    if isinstance(node, exp.ArraySize) or (
        hasattr(exp, "Cardinality") and isinstance(node, exp.Cardinality)
    ):
        return node.this
    if isinstance(node, exp.Anonymous) and node.name.upper() == "CARDINALITY" and node.expressions:
        return node.expressions[0]
    return None


def _get_null_check(node: exp.Expr) -> t.Optional[t.Tuple[exp.Expr, bool]]:
    """If `node` is directly tested against NULL, return `(check_node, is_null)`."""
    outer = node
    parent = outer.parent
    while isinstance(parent, exp.Paren):
        outer = parent
        parent = outer.parent
    if (
        isinstance(parent, exp.Is)
        and outer.arg_key == "this"
        and isinstance(parent.expression, exp.Null)
    ):
        return parent, True
    if isinstance(parent, (exp.NullSafeEQ, exp.NullSafeNEQ)):
        other = parent.expression if outer is parent.this else parent.this
        if isinstance(other, exp.Null):
            return parent, isinstance(parent, exp.NullSafeEQ)
    return None


def _wrap_multidim_null_check(
    check_node: exp.Expr,
    is_null: bool,
    array: exp.Expr,
    positions: t.List[exp.Expr],
) -> None:
    """
    Give `v[p1]...[pk] IS NULL` exact Spark semantics even when Postgres metadata (`attndims`)
    doesn't report that `v` has more than `k` dimensions (e.g. CTAS, saveAsTable, LIKE, or 2D
    values stored in `int[]`). Postgres multidimensional arrays are rectangular and cannot hold
    NULL sub-arrays, so a row exists iff every `p_d` is in `1..ARRAY_LENGTH(v, d)`.
    """
    dims = len(positions)
    ndims_gt = exp.GT(
        this=exp.Anonymous(this="ARRAY_NDIMS", expressions=[array.copy()]),
        expression=exp.Literal.number(dims),
    )
    in_bounds: t.Optional[exp.Expr] = None
    for dim, pos in enumerate(positions, 1):
        bound = exp.Between(
            this=pos.copy(),
            low=exp.Literal.number(1),
            high=exp.Anonymous(
                this="ARRAY_LENGTH",
                expressions=[array.copy(), exp.Literal.number(dim)],
            ),
        )
        in_bounds = bound if in_bounds is None else exp.And(this=in_bounds, expression=bound)
    exists = exp.func("COALESCE", in_bounds, exp.Boolean(this=False))
    when_multi: exp.Expr = exp.Not(this=exists) if is_null else exists
    case = exp.Case(ifs=[exp.If(this=ndims_gt, true=when_multi)], default=check_node.copy())
    check_node.replace(exp.paren(case, copy=False))


def _guard_multidim_subscript(
    lookup: exp.Bracket, array: exp.Expr, dims: int, session: _BaseSession
) -> None:
    """
    Abort the statement atomically with 0 rows changed if a Postgres array with unreliable
    `attndims` actually has more than `dims` dimensions at runtime, while leaving 1D (or `dims`-D)
    arrays, NULL arrays, and empty arrays untouched.
    """
    ndims = exp.Anonymous(this="ARRAY_NDIMS", expressions=[array.copy()])
    error_msg = _multidim_runtime_error(array, f"has more than {dims} dimension(s)", ndims, session)
    guarded = exp.Case(
        ifs=[
            exp.If(
                this=exp.GT(this=ndims, expression=exp.Literal.number(dims)),
                true=exp.cast(error_msg, "int"),
            )
        ],
        default=lookup.expressions[0].copy(),
    )
    lookup.set("expressions", [guarded])


_EXPLODE_FUNCS: t.Tuple[t.Type[exp.Expr], ...] = tuple(
    c
    for c in (
        exp.Explode,
        getattr(exp, "ExplodeOuter", None),
        getattr(exp, "Posexplode", None),
        getattr(exp, "PosexplodeOuter", None),
    )
    if c is not None
)
_ARRAY_LAMBDA_FUNCS: t.Tuple[t.Type[exp.Expr], ...] = tuple(
    c
    for c in (
        exp.Exists,
        exp.ArrayFilter,
        exp.Transform,
        getattr(exp, "ArrayAny", None),
    )
    if c is not None
)
_ARRAY_CMP_OPS: t.Tuple[t.Type[exp.Expr], ...] = (
    exp.EQ,
    exp.NEQ,
    exp.NullSafeEQ,
    exp.NullSafeNEQ,
    exp.LT,
    exp.LTE,
    exp.GT,
    exp.GTE,
    exp.Between,
    exp.In,
    exp.Nullif,
    exp.Greatest,
    exp.Least,
)
# append, prepend, concat and remove can inherit a nonstandard lower bound.
_ONE_BASED_ARRAY_FUNCS: t.Tuple[t.Type[exp.Expr], ...] = (
    exp.Array,
    exp.RegexpSplit,
    exp.JSONKeys,
    exp.MapKeys,
    exp.GenerateSeries,
    exp.ArrayFilter,
    exp.Transform,
    exp.ArrayDistinct,
)


def _is_one_based_array(expr: exp.Expr) -> bool:
    """Whether a Postgres array expression is guaranteed to have 1-based lower bounds."""
    expr = _unwrap_parens(expr)
    if isinstance(expr, _ONE_BASED_ARRAY_FUNCS):
        return True
    if isinstance(expr, exp.Bracket) and any(isinstance(e, exp.Slice) for e in expr.expressions):
        return True
    return isinstance(expr, exp.Anonymous) and expr.name.upper() == "REGEXP_SPLIT_TO_ARRAY"


def _rebase_pg_array(expr: exp.Expr) -> exp.Expr:
    """Normalize a Postgres array's lower bounds to 1 via `(expr)[:]`."""
    return exp.Bracket(this=exp.paren(expr.copy(), copy=False), expressions=[exp.Slice()])


def _rebase_select_projection(proj: exp.Expr) -> None:
    """Rebase a `SELECT` projection containing a Postgres array while keeping its column name."""
    if isinstance(proj, exp.Alias):
        proj.set("this", _rebase_pg_array(proj.this))
    elif isinstance(proj, exp.Column):
        proj.replace(exp.alias_(_rebase_pg_array(proj), proj.name, copy=False))
    else:
        proj.replace(_rebase_pg_array(proj))


def _guard_multidim_array_arg(arr: exp.Expr, detail: str, session: _BaseSession) -> exp.Expr:
    """Type-preserving runtime guard: aborts if `ARRAY_NDIMS(arr) > 1`, else returns `arr`."""
    ndims = exp.Anonymous(this="ARRAY_NDIMS", expressions=[arr.copy()])
    err = _multidim_runtime_error(arr, detail, ndims, session)
    return exp.paren(
        exp.Case(
            ifs=[
                exp.If(
                    this=exp.GT(this=ndims, expression=exp.Literal.number(1)),
                    true=exp.Case(ifs=[exp.If(this=exp.cast(err, "boolean"), true=arr.copy())]),
                )
            ],
            default=arr.copy(),
        ),
        copy=False,
    )


def _is_star_projection(expr: exp.Expr) -> bool:
    return isinstance(expr, exp.Star) or (
        isinstance(expr, exp.Column) and isinstance(expr.this, exp.Star)
    )


def _get_unnest_arrays(select: exp.Select) -> t.List[exp.Expr]:
    """Return array expressions passed to `UNNEST`/`explode` in `FROM`, `JOIN`, or `SELECT`."""
    arrays: t.List[exp.Expr] = []
    sources: t.List[exp.Expr] = list(select.expressions)
    if select.args.get("from_"):
        sources.append(select.args["from_"])
    sources.extend(select.args.get("joins") or [])
    for source in sources:
        for node in source.walk(prune=lambda n: isinstance(n, exp.Select)):
            if isinstance(node, _EXPLODE_FUNCS) and node.this is not None:
                arrays.append(node.this)
            elif isinstance(node, exp.Unnest) and node.expressions:
                arrays.extend(node.expressions)
            elif (
                isinstance(node, exp.Anonymous)
                and node.name.upper() == "UNNEST"
                and node.expressions
            ):
                arrays.extend(node.expressions)
    return arrays


def _integer_constant(value: exp.Expr) -> t.Optional[int]:
    """Fold exact integer arithmetic only when even an INT would not overflow."""
    value = value.unnest()
    if value.is_int:
        return int(value.to_py())
    if isinstance(value, exp.Cast) and value.to.is_type(
        exp.DataType.Type.SMALLINT, exp.DataType.Type.INT, exp.DataType.Type.BIGINT
    ):
        number = _integer_constant(value.this)
        return number if number is not None and -(2**15) <= number < 2**15 else None
    if not isinstance(value, (exp.Add, exp.Sub, exp.Mul)):
        return None
    left, right = _integer_constant(value.this), _integer_constant(value.expression)
    if left is None or right is None:
        return None
    if isinstance(value, exp.Add):
        result = left + right
    elif isinstance(value, exp.Sub):
        result = left - right
    else:
        result = left * right
    return result if -(2**31) <= result < 2**31 else None


def _boolean_constant(value: exp.Expr) -> t.Optional[bool]:
    """Fold only predicates whose truth is independent of types and rows."""
    value = value.unnest()
    if isinstance(value, exp.Boolean):
        return value.this
    if isinstance(value, exp.Not):
        test = _boolean_constant(value.this)
        return None if test is None else not test
    if isinstance(value, exp.Cast) and value.to.is_type(exp.DataType.Type.BOOLEAN):
        inner = value.this.unnest()
        if inner.is_string:
            text = inner.name.strip().lower()
            if text in ("true", "t", "yes", "y", "1"):
                return True
            if text in ("false", "f", "no", "n", "0"):
                return False
        if (integer := _integer_constant(inner)) is not None:
            return integer != 0
        return _boolean_constant(inner)
    if isinstance(value, exp.Nullif):
        first = _boolean_constant(value.this)
        second = _boolean_constant(value.expression)
        if first is not None and (
            _null_operand(value.expression) or (second is not None and second is not first)
        ):
            return first
    if isinstance(value, exp.Is) and isinstance(value.expression, exp.Null):
        if _null_operand(value.this):
            return True
        if _boolean_constant(value.this) is not None:
            return False
    if isinstance(value, exp.Coalesce):
        # A non-null constant makes every following argument unreachable.
        # A row-dependent argument can still be NULL, so don't skip it.
        for arg in value.iter_expressions():
            if not _null_operand(arg):
                return _boolean_constant(arg)
    if isinstance(value, (exp.Case, exp.If)) and (part := _predicate_input(value)):
        return _boolean_constant(part[0])
    if compare := COMPARISONS.get(type(value)):
        lhs, rhs = value.this.unnest(), value.expression.unnest()
        if lhs.is_number and rhs.is_number:
            return compare(lhs.to_py(), rhs.to_py())
        # Only fold text equality. Ordering belongs to PostgreSQL's collation.
        if lhs.is_string and rhs.is_string and isinstance(value, (exp.EQ, exp.NEQ)):
            return compare(lhs.name, rhs.name)
        left, right = _integer_constant(lhs), _integer_constant(rhs)
        if left is not None and right is not None:
            return compare(left, right)
        a, b = _boolean_constant(value.this), _boolean_constant(value.expression)
        if a is not None and b is not None:
            return compare(a, b)
    if isinstance(value, (exp.And, exp.Or)):
        # An absorbing operand decides the result even if the other side
        # is NULL or depends on a row, including inside COALESCE and CASE.
        absorbing = isinstance(value, exp.Or)
        a, b = _boolean_constant(value.this), _boolean_constant(value.expression)
        if a is absorbing or b is absorbing:
            return absorbing
        if a is not None and b is not None:
            return not absorbing
    return None


def _row_independent(expr: exp.Expr) -> bool:
    return expr.find(exp.Column, exp.Query, exp.AggFunc, exp.Window, exp.Lambda) is None


def _same_boolean_result(left: exp.Expr, right: exp.Expr) -> bool:
    if left == right:
        return True
    known = _boolean_constant(left)
    return known is not None and known is _boolean_constant(right)


def _discard_when(condition: exp.Expr, case: exp.Case) -> bool:
    # In a projection Spark drops an impossible WHEN even when NULL AND
    # a row predicate is not constant during filter simplification.
    return _null_operand(condition) or (
        case.this is None
        and _filter_of(case) is None
        and isinstance(condition.unnest(), exp.And)
        and any(_null_operand(term) for term in condition.unnest().flatten())
    )


def _predicate_input(node: exp.Expr) -> t.Optional[t.Tuple[exp.Expr, bool]]:
    """If Spark can reduce a boolean expression to one input, return it and its polarity."""
    if isinstance(node, exp.Not):
        return node.this, True
    if isinstance(node, exp.Paren) or (
        isinstance(node, exp.Cast) and node.to.is_type(exp.DataType.Type.BOOLEAN)
    ):
        return node.this, False
    if isinstance(node, (exp.And, exp.Or)):
        identity = isinstance(node, exp.And)
        for left, right in ((node.this, node.expression), (node.expression, node.this)):
            if _boolean_constant(right) is identity:
                return left, False
    if isinstance(node, (exp.EQ, exp.NEQ)) and not isinstance(node.parent, exp.Update):
        for left, right in ((node.this, node.expression), (node.expression, node.this)):
            if (test := _boolean_constant(right)) is not None:
                return left, test == isinstance(node, exp.NEQ)
    if isinstance(node, exp.Coalesce):
        args = [arg for arg in node.iter_expressions() if not _null_operand(arg)]
        if len(args) == 1:
            return args[0], False
    if isinstance(node, exp.If):
        if (other := node.args.get("false")) and _same_boolean_result(node.args["true"], other):
            return node.args["true"], False
        test = False if _null_operand(node.this) else _boolean_constant(node.this)
        if test is not None and (arm := node.args.get("true" if test else "false")):
            return arm, False
    if isinstance(node, exp.Case):
        default = node.args.get("default")
        arms = []
        for branch in node.args["ifs"]:
            condition = branch.this
            if _discard_when(condition, node) or (
                node.this is not None and _null_operand(node.this)
            ):
                continue
            if node.this is not None:
                condition = exp.EQ(this=node.this.copy(), expression=condition.copy())
            test = _boolean_constant(condition)
            if test is True:
                # A terminating WHEN after a dynamic test leaves a CASE
                # without an ELSE in Spark. It still depends on the row.
                return None if arms else (branch.args["true"], False)
            if test is None:
                if arms and _row_independent(condition):
                    # A later constant TRUE terminates the CASE. Leave its
                    # truth to the verified SQL expression if still unknown.
                    return None
                arms.append(branch.args["true"])
        if default is not None and all(_same_boolean_result(arm, default) for arm in arms):
            return default, False
    return None


def _predicate_key(node: exp.Expr) -> t.Tuple[exp.Expr, bool]:
    inverted = False
    while part := _predicate_input(node):
        node, reverse = part
        inverted ^= reverse
    if isinstance(node, exp.In) and (query := node.args.get("query")):
        # A local alias does not change a simple, single-source membership
        # test. Never strip qualifiers across joins or nested query scopes.
        select = query.unnest()
        source = select.args.get("from_")
        if (
            isinstance(select, exp.Select)
            and source
            and isinstance(source.this, exp.Table)
            and source.this.alias
            and not source.this.alias_column_names
            and not select.args.get("joins")
            and not select.find(exp.Subquery)
        ):
            alias = source.this.alias
            node = node.copy()
            inner = node.args["query"].unnest()
            inner.args["from_"].this.set("alias", None)
            for col in inner.find_all(exp.Column):
                if col.table == alias:
                    col.set("table", None)
    return node, inverted


def _complements(parent: exp.Expr, membership: exp.Expr) -> bool:
    """Spark can factor common terms before it simplifies a pair of complements."""
    lhs, rhs = parent.this.unnest(), parent.expression.unnest()
    a, reverse_a = _predicate_key(lhs)
    b, reverse_b = _predicate_key(rhs)
    if a == b and reverse_a != reverse_b:
        return True
    # (p OR q) AND (q OR NOT p) reduces to q. Only p and its
    # complement disappear. The polarity of q still matters.
    operation = exp.Or if isinstance(parent, exp.And) else exp.And
    if not isinstance(lhs, operation) or not isinstance(rhs, operation):
        return False
    left = {_predicate_key(term) for term in lhs.flatten()}
    right = {_predicate_key(term) for term in rhs.flatten()}
    if len(left - right) != 1 or len(right - left) != 1:
        return False
    key, inverted = next(iter(left - right))
    return (key, not inverted) in right - left and key == _predicate_key(membership)[0]


def _null_operand(node: exp.Expr) -> bool:
    node = node.unnest()
    while isinstance(node, exp.Cast):
        node = node.this.unnest()
    if type(node) in COMPARISONS:
        return _null_operand(node.this) or _null_operand(node.expression)
    if isinstance(node, exp.Not):
        return _null_operand(node.this)
    if isinstance(node, (exp.And, exp.Or)):
        identity = isinstance(node, exp.And)
        return any(
            _null_operand(a) and (_null_operand(b) or _boolean_constant(b) is identity)
            for a, b in ((node.this, node.expression), (node.expression, node.this))
        )
    if isinstance(node, exp.Nullif):
        return (
            _null_operand(node.this)
            or _boolean_constant(exp.EQ(this=node.this.copy(), expression=node.expression.copy()))
            is True
        )
    if isinstance(node, exp.Case):
        arms = [branch.args["true"] for branch in node.args["ifs"]]
        if default := node.args.get("default"):
            arms.append(default)
        return all(_null_operand(arm) for arm in arms)
    if isinstance(node, exp.If):
        other = node.args.get("false")
        return _null_operand(node.args["true"]) and (other is None or _null_operand(other))
    if isinstance(node, exp.Coalesce):
        return all(_null_operand(arg) for arg in node.iter_expressions())
    return isinstance(node, exp.Null)


def _filter_of(node: exp.Expr) -> t.Optional[exp.Expr]:
    """Return this filter only. Never take a constraint from another clause or query."""
    while (parent := node.parent) is not None:
        if isinstance(parent, (exp.Where, exp.Having)):
            return node
        if isinstance(parent, (exp.Join, exp.Merge, exp.When)):
            return node if node.arg_key in ("on", "condition") else None
        if isinstance(parent, (exp.Query, exp.Update, exp.Insert)):
            break
        node = parent
    return None


def _integer_width(value: exp.Expr) -> int:
    """Width of a folded integer literal, retaining explicit cast types."""
    value = value.unnest()
    if isinstance(value, exp.Cast):
        return INTEGER_SIZES[value.to.this]
    if value.is_int:
        return 4 if -(2**31) <= value.to_py() < 2**31 else 8
    return max(_integer_width(x) for x in value.iter_expressions())


def _identity_column(
    key: exp.Expr, typed_columns: t.Dict[int, exp.Column], *, binding: bool = False
) -> t.Optional[exp.Column]:
    """Strip integer identities, preserving type changes in self-comparisons."""
    key = key.unnest()
    if isinstance(key, exp.Column):
        return typed_columns.get(id(key), key)
    if (isinstance(key, exp.If) and key.args.get("false")) or (
        isinstance(key, exp.Case) and key.args.get("default")
    ):
        arms = [_identity_column(arm, typed_columns) for arm in _result_inputs(key)]
        return arms[0] if arms and all(arm == arms[0] for arm in arms) else None
    # Spark removes neutral addends and factors in a filter. It
    # retains subtraction and arithmetic that promotes the column.
    if isinstance(key, (exp.Add, exp.Mul)) or (binding and isinstance(key, exp.Sub)):
        identity = 1 if isinstance(key, exp.Mul) else 0
        for expr, literal in ((key.this, key.expression), (key.expression, key.this)):
            if _integer_constant(literal) == identity:
                column = _identity_column(expr, typed_columns, binding=binding)
                if binding or column is None or not column.type:
                    return column
                # A typed zero is neutral only if it does not promote the column.
                size = INTEGER_SIZES.get(column.type.this, 0)
                if size >= _integer_width(literal):
                    return column
            if isinstance(key, exp.Sub):
                break
    if isinstance(key, exp.Cast) and (column := _identity_column(key.this, typed_columns)):
        if column.is_type(key.to):
            return column
        # Only a lossless widening can expose the input equality. A
        # widening is still a distinct operand for Spark's x >= x fold.
        if (
            binding
            and column.is_type(exp.DataType.Type.SMALLINT, exp.DataType.Type.INT)
            and key.to.is_type(
                exp.DataType.Type.INT, exp.DataType.Type.BIGINT, exp.DataType.Type.DOUBLE
            )
        ):
            return column
    return None


def _filter_self_comparison(
    test: exp.Expr, typed_columns: t.Dict[int, exp.Column], non_null: t.Set[exp.Column]
) -> bool:
    """Recognize comparisons Spark can simplify only in a filter."""
    needs_non_null = False
    while True:
        if part := _predicate_input(test):
            test = part[0]
        elif isinstance(test, exp.Coalesce):
            # A comparison of the same column may be simplified under
            # COALESCE when Spark infers it cannot be NULL in this filter.
            needs_non_null = True
            test = test.this
        elif (
            isinstance(test, exp.Case)
            and test.this is None
            and len(test.args["ifs"]) == 1
            and (default := test.args.get("default")) is not None
            and _boolean_constant(default) is False
            and _boolean_constant(test.args["ifs"][0].args["true"]) is True
        ):
            needs_non_null = True
            test = test.args["ifs"][0].this
        elif (
            isinstance(test, exp.If)
            and _boolean_constant(test.args["true"]) is True
            and (other := test.args.get("false")) is not None
            and _boolean_constant(other) is False
        ):
            needs_non_null = True
            test = test.this
        else:
            break
    if isinstance(test, exp.Between):
        others = [test.args["low"], test.args["high"]]
        needs_non_null = True
    elif type(test) in COMPARISONS:
        others = [test.expression]
    else:
        return False
    left = _identity_column(test.this, typed_columns)
    return (
        left is not None
        and (not needs_non_null or left in non_null)
        and all(left == _identity_column(x, typed_columns) for x in others)
    )


# Keep the proving comparison with a non-null fact. Two alternatives
# can require the same comparison, or bind the same value. Unrelated
# comparisons of a column do not give Spark a common filter term.
_FilterFact = t.Tuple[exp.Column, t.Optional[exp.Expr], t.Optional[exp.Expr]]
# A fact can depend on the truth of a row-independent alternative.
_FilterFacts = t.Dict[_FilterFact, exp.Expr]


def _combine_guards(guards: t.Iterable[exp.Expr], *, either: bool) -> exp.Expr:
    terms = []
    for guard in guards:
        if isinstance(guard, exp.Boolean):
            if guard.this == either:
                return guard
        else:
            terms.append(guard)
    if not terms:
        return exp.false() if either else exp.true()
    return exp.or_(*terms) if either else exp.and_(*terms)


def _cannot_pass(test: exp.Expr, negated: bool = False) -> exp.Expr:
    # NULL also fails a filter, regardless of the polarity.
    return exp.not_(
        exp.Is(this=exp.Paren(this=test.copy()), expression=exp.false() if negated else exp.true())
    )


def _required_columns(
    value: exp.Expr, typed_columns: t.Dict[int, exp.Column]
) -> t.Iterator[exp.Column]:
    """Inputs that must be present for a strict expression to be non-null."""
    value = value.unnest()
    if isinstance(value, exp.Column):
        yield typed_columns.get(id(value), value)
    elif isinstance(value, (exp.Cast, exp.Neg, exp.Abs, exp.Floor, exp.Ceil)):
        yield from _required_columns(value.this, typed_columns)
    elif isinstance(value, (exp.Add, exp.Sub, exp.Mul, exp.Div, exp.Mod)):
        yield from _required_columns(value.this, typed_columns)
        yield from _required_columns(value.expression, typed_columns)
    elif (
        isinstance(value, exp.Bracket)
        and isinstance(array := value.this.unnest(), exp.Array)
        and len(value.expressions) == 1
        and (index := _integer_constant(value.expressions[0])) is not None
    ):
        # Spark simplifies a literal lookup to the selected expression.
        # Other elements may be NULL even when the comparison passes.
        position = index - _get_offset(value)
        if 0 <= position < len(array.expressions):
            yield from _required_columns(array.expressions[position], typed_columns)


def _constant_operand(
    operand: exp.Expr,
    typed_columns: t.Dict[int, exp.Column],
    guards: t.Optional[t.List[exp.Expr]] = None,
) -> bool:
    """Spark can propagate a required equality to other terms of the same filter.

    NOT (i <> 1 OR p = (i > 0)) filters on i = 1 AND NOT p. The same
    expression in a stored value still compares p with a row-dependent value.
    """
    operand = operand.unnest()
    if operand.find(exp.Query, exp.AggFunc, exp.Window, exp.Lambda):
        return False
    # Qualification on the copy makes a bare name and its visible qualified
    # form agree, without conflating equal names in different relations.
    columns = {typed_columns.get(id(c), c) for c in operand.find_all(exp.Column)}
    if not columns or _boolean_constant(operand) is not None:
        return True
    if isinstance(operand, (exp.NullSafeEQ, exp.NullSafeNEQ)) and (
        operand.this == operand.expression
        or (
            (left := _identity_column(operand.this, typed_columns)) is not None
            and left == _identity_column(operand.expression, typed_columns)
        )
    ):
        return True
    condition = _filter_of(operand)
    if condition is None:
        return False

    # An alternative containing the actual occurrence can constrain it
    # locally. Other alternatives constrain it only if they agree on a
    # value, not just the column name.
    path = set()
    current = operand
    while current is not condition and current.parent is not None:
        path.add(id(current))
        current = current.parent

    def bind(key: exp.Expr, value: exp.Expr) -> _FilterFacts:
        if not _row_independent(value):
            return {}
        if (column := _identity_column(key, typed_columns, binding=True)) is None:
            return {}
        if (number := _integer_constant(value)) is not None:
            value = exp.Literal.number(number)
        return {(column, value.unnest(), None): exp.true()}

    def required(test: exp.Expr, negated: bool = False) -> t.Tuple[_FilterFacts, exp.Expr]:
        # Also track when this branch cannot pass, independently of the row.
        # A single impossible conjunct rules out an entire alternative.
        test = test.unnest()
        if isinstance(test, exp.Not):
            return required(test.this, not negated)
        if isinstance(test, (exp.Or, exp.And)):
            alternative = isinstance(test, exp.Or) != negated
            if alternative:
                for branch in (test.this, test.expression):
                    if id(branch) in path:
                        return required(branch, negated)
            a, absent_a = required(test.this, negated)
            b, absent_b = required(test.expression, negated)
            combined = {}
            for key in a | b:
                left, right = a.get(key, exp.false()), b.get(key, exp.false())
                if alternative:
                    # Every viable alternative must prove this same fact.
                    left = _combine_guards((left, absent_a), either=True)
                    right = _combine_guards((right, absent_b), either=True)
                guard = _combine_guards((left, right), either=not alternative)
                if not isinstance(guard, exp.Boolean) or guard.this:
                    combined[key] = guard
            return combined, _combine_guards((absent_a, absent_b), either=not alternative)
        if _null_operand(test) or _boolean_constant(test) is negated:
            return {}, exp.true()
        facts: _FilterFacts = {}
        # A comparison with NULL never passes. Track this separately
        # from knowing which value the column must have.
        # BETWEEN becomes a pair of required comparisons. NOT BETWEEN
        # becomes alternatives, just as a list of possible values does.
        if (
            type(test) in COMPARISONS
            or (isinstance(test, exp.Between) and not negated)
            or (negated and isinstance(test, exp.Is) and isinstance(test.expression, exp.Null))
        ):
            for value in test.iter_expressions():
                facts.update(
                    {(c, None, test): exp.true() for c in _required_columns(value, typed_columns)}
                )
        if isinstance(test, (exp.NEQ, exp.NullSafeNEQ) if negated else (exp.EQ, exp.NullSafeEQ)):
            facts |= bind(test.this, test.expression) | bind(test.expression, test.this)
        if not negated and isinstance(test, exp.In) and len(set(test.expressions)) == 1:
            facts |= bind(test.this, test.expressions[0])
        # An otherwise mixed alternative can depend on a folded CASE or
        # COALESCE. Only a row-independent result may rule it out.
        if not facts:
            folded = _fold_condition(test)
            if not isinstance(folded, exp.Boolean) or folded.this:
                return {}, _combine_guards((folded, _cannot_pass(test, negated)), either=False)
        return facts, exp.false()

    if _filter_self_comparison(operand, typed_columns, set()):
        return True
    facts, _ = required(condition)
    # Each referenced column must be bound. A self-comparison may instead
    # need only the non-null proof for its input.
    per_column = []
    for column in columns:
        needs_presence = _filter_self_comparison(operand, typed_columns, {column})
        per_column.append(
            _combine_guards(
                (
                    guard
                    for (c, bound, _), guard in facts.items()
                    if c == column and (bound is not None or needs_presence)
                ),
                either=True,
            )
        )
    proof = _combine_guards(per_column, either=False)
    if isinstance(proof, exp.Boolean):
        return bool(proof.this)
    if guards is not None:
        guards.append(proof)
        return True
    return False


def _constant_branch(
    node: exp.Expr, parent: exp.Expr, typed_columns: t.Dict[int, exp.Column]
) -> bool:
    """A chosen result arm inherits NOT if every test up to it is constant."""
    if isinstance(parent, exp.If):
        return node is not parent.this and _constant_operand(parent.this, typed_columns)
    if not isinstance(parent, exp.Case) or (
        parent.this is not None and not _constant_operand(parent.this, typed_columns)
    ):
        return False
    for branch in parent.args["ifs"]:
        if not _constant_operand(branch.this, typed_columns):
            return False
        if node is branch.args["true"]:
            return True
    return node is parent.args.get("default")


def _fold_condition(value: exp.Expr) -> exp.Expr:
    """Guard for Spark folding a Boolean operand to a constant.

    The statement has already passed the function checks. Ask PostgreSQL
    about the constant results, including through nested CASE or COALESCE.
    Never treat a value that happens to be true on this row as a proof.
    """
    value = value.unnest()
    if value.find(exp.Query, exp.AggFunc, exp.Window, exp.Lambda):
        return exp.false()
    if _row_independent(value) or _boolean_constant(value) is not None:
        return exp.true()
    if part := _predicate_input(value):
        return _fold_condition(part[0])
    if isinstance(value, (exp.And, exp.Or)):
        # Either both sides fold or one side absorbs the other.
        both, absorbing = [], []
        for term in (value.this, value.expression):
            guard = _fold_condition(term)
            both.append(guard)
            if not isinstance(guard, exp.Boolean) or guard.this:
                decisive = exp.Is(
                    this=exp.Paren(this=term.copy()),
                    expression=exp.true() if isinstance(value, exp.Or) else exp.false(),
                )
                absorbing.append(_combine_guards((guard, decisive), either=False))
        return _combine_guards([*absorbing, _combine_guards(both, either=False)], either=True)
    if isinstance(value, exp.Coalesce):
        # A proven non-null prefix makes the remaining arguments irrelevant.
        guard: exp.Expr = exp.true()
        for arg in reversed(list(value.iter_expressions())):
            if not isinstance(guard, exp.Boolean) or not guard.this:
                nonnull = exp.not_(exp.Is(this=exp.Paren(this=arg.copy()), expression=exp.Null()))
                guard = _combine_guards((nonnull, guard), either=True)
            guard = _combine_guards((_fold_condition(arg), guard), either=False)
        return guard

    if isinstance(value, exp.Case) and value.this is None:
        branches = [b for b in value.args["ifs"] if not _discard_when(b.this, value)]
        default = value.args.get("default")
    elif isinstance(value, exp.If):
        branches, default = [value], value.args.get("false")
    else:
        return exp.false()

    # Spark can choose a leading constant WHEN outright. Once it encounters
    # a row-dependent test, every possible result must fold to the ELSE
    # value. A terminating constant TRUE then removes the ELSE and prevents
    # that simplification. Test the conditions recursively, just like results.
    choices, checks = [], []
    prefix: exp.Expr = exp.true()
    for branch in branches:
        test, arm = branch.this, branch.args["true"]
        known, result = _fold_condition(test), _fold_condition(arm)
        prefix = _combine_guards((prefix, known), either=False)
        if not isinstance(prefix, exp.Boolean) or prefix.this:
            choices.append(exp.If(this=exp.and_(prefix, test), true=result.copy()))

        # A constant WHEN that doesn't fire is discarded. A dynamic WHEN
        # stays in the CASE, so its result has to agree with the default.
        matches: exp.Expr = exp.false()
        if default is not None:
            equal = exp.NullSafeEQ(
                this=exp.Paren(this=arm.copy()), expression=exp.Paren(this=default.copy())
            )
            matches = _combine_guards((result, equal), either=False)
        if isinstance(known, exp.Boolean):
            checks.append(_cannot_pass(test) if known.this else matches)
        else:
            checks.append(exp.If(this=known, true=_cannot_pass(test), false=matches))

    if default is not None:
        checks.append(_fold_condition(default))
    same_result = _combine_guards(checks, either=False)
    return exp.Case(ifs=choices, default=same_result) if choices else same_result


def _comparison_result(negated: bool, comparisons: t.List[exp.Expr]) -> exp.Expr:
    fallback: exp.Expr = exp.true() if negated else exp.false()
    for other in comparisons:
        if isinstance(fallback, exp.Boolean):
            fallback = exp.not_(other) if fallback.this else other.copy()
        else:
            fallback = exp.NEQ(
                this=exp.Paren(this=fallback), expression=exp.Paren(this=other.copy())
            )
    return fallback


def _membership_fallback(node: exp.Expr, typed_columns: t.Dict[int, exp.Column]) -> exp.Expr:
    """Preserve Spark's polarity for an IN subquery with a NULL match.

    Neither IN nor NOT IN succeeds for that match. Spark folds constant
    branches and comparisons before pushing NOT through AND and OR. A
    comparison with a row value, by contrast, observes the result of IN.
    """
    membership = node
    negated = False
    comparisons: t.List[exp.Expr] = []
    guards: t.List[t.Tuple[exp.Expr, exp.Expr]] = []
    while (parent := node.parent) is not None:
        if isinstance(parent, exp.If) and isinstance(parent.parent, exp.Case):
            parent = parent.parent
        if isinstance(parent, (exp.And, exp.Or)):
            if _complements(parent, membership):
                return exp.false()
        elif isinstance(parent, (exp.EQ, exp.NEQ)) and not isinstance(parent.parent, exp.Update):
            other = parent.expression if node is parent.this else parent.this
            proof: t.List[exp.Expr] = []
            if not _constant_operand(other, typed_columns, proof):
                fold = _fold_condition(other)
                if isinstance(fold, exp.Boolean) and not fold.this:
                    break
                proof.append(fold)
            if proof:
                # If the operand still depends on a row, polarity stops here.
                guards.append((proof[0], _comparison_result(negated, comparisons)))
            # For p = TRUE use p, for p = FALSE use NOT p. Let PostgreSQL
            # evaluate the verified operand instead of emulating arithmetic,
            # casts and SQL null propagation here.
            comparisons.append(other)
            negated ^= isinstance(parent, exp.EQ)
        elif not _constant_branch(node, parent, typed_columns):
            part = _predicate_input(parent)
            if not part or part[0] != node:
                break
            negated ^= part[1]
        node = parent

    result = _comparison_result(negated, comparisons)
    for guard, unchanged in reversed(guards):
        result = exp.If(this=guard, true=result, false=unchanged)
    return result


def _type_null_projections(
    query: exp.Expr, dtype: exp.DataType, node_map: t.Dict[int, exp.Expr]
) -> None:
    """Keep untyped NULLs from becoming text on either side of a set operation."""
    query = query.unnest()
    if isinstance(query, exp.SetOperation):
        _type_null_projections(query.this, dtype, node_map)
        _type_null_projections(query.expression, dtype, node_map)
    elif isinstance(query, exp.Select) and len(query.expressions) == 1:
        item = query.expressions[0].unalias()
        if isinstance(item, exp.Null) or item.is_type(exp.DataType.Type.NULL):
            original = node_map.get(id(item))
            if original is None or _is_star_projection(original):
                raise _refuse(
                    "Postgres cannot verify the array type of a NULL projection in IN. "
                    "Cast the subquery value to the array type explicitly."
                )
            original.replace(exp.Cast(this=original.copy(), to=dtype.copy()))
        elif isinstance(item, exp.Column) and not query.args.get("joins"):
            from_ = query.args.get("from_")
            if from_ and isinstance(from_.this, exp.Subquery):
                source = from_.this
                if not item.table or item.table == source.alias:
                    inner = source.unnest()
                    if len(inner.selects) == 1 and inner.selects[0].alias_or_name == item.name:
                        _type_null_projections(inner, dtype, node_map)


def _mixed_rounded_arrays(comparison: exp.Expr) -> bool:
    """A DOUBLE result arm widens the whole array comparison in Spark."""
    if not comparison.find(exp.Floor, exp.Ceil):
        return False
    groups = [_array_inputs(op) for op in _array_comparison(comparison)]
    if len(groups) < 2 or not all(groups):
        return False
    integer = floating = False
    for group in groups:
        for item in group:
            if isinstance(item, exp.Null):
                continue
            if _is_integer_result(item):
                integer = True
            elif item.is_type(exp.DataType.Type.DOUBLE):
                floating = True
            else:
                return False
    return integer and floating


def _protect_postgres_multidimensional(
    checks: t.List[t.Tuple[exp.Expr, t.Optional[exp.Expr]]],
    json_chains: t.Dict[
        int,
        t.Tuple[
            exp.Expr, t.List[exp.Bracket], t.List[t.List[exp.Bracket]], int, t.List[exp.Bracket]
        ],
    ],
    node_map: t.Dict[int, exp.Expr],
    session: _BaseSession,
) -> None:
    """
    Protect checked Postgres statements against arrays whose runtime dimensionality exceeds what
    `pg_attribute.attndims` reports (CTAS, saveAsTable, LIKE, or 2D values inserted into `T[]`),
    and adjust Postgres array subscripts for non-default lower bounds (`ARRAY_LOWER`).
    """
    size_nodes: t.List[exp.Expr] = []
    overlap_nodes: t.List[t.Tuple[exp.Expr, t.List[exp.Expr]]] = []
    unnest_selects: t.List[t.Tuple[exp.Select, t.List[exp.Expr]]] = []
    lambda_array_nodes: t.List[t.Tuple[exp.Expr, str]] = []
    contains_nodes: t.List[t.Tuple[exp.Expr, exp.Expr]] = []
    join_nodes: t.List[t.Tuple[exp.Expr, exp.Expr]] = []
    bracket_entries: t.List[
        t.Tuple[str, t.Any]
    ] = []  # ("json", ...) or ("array", (prepared_chain, typed_chain))
    memberships: t.List[exp.Expr] = []
    typed_columns: t.Dict[int, exp.Column] = {}
    widen: t.List[exp.Expr] = []
    rebase_exprs: t.List[exp.Expr] = []
    seen_rebase: t.Set[int] = set()
    rebase_projs: t.List[exp.Expr] = []
    seen_rebase_projs: t.Set[int] = set()
    seen_brackets: t.Set[int] = set()
    seen_selects: t.Set[int] = set()

    def _add_rebase(typed_op: t.Optional[exp.Expr]) -> None:
        if typed_op is None or not typed_op.is_type(ARRAY) or _is_one_based_array(typed_op):
            return
        prep = node_map.get(id(typed_op))
        if prep is not None and id(prep) not in seen_rebase:
            seen_rebase.add(id(prep))
            rebase_exprs.append(prep)

    def _add_rebase_proj(prep_proj: exp.Expr) -> None:
        if id(prep_proj) not in seen_rebase_projs:
            seen_rebase_projs.add(id(prep_proj))
            rebase_projs.append(prep_proj)

    def _add_typed_projection(proj: exp.Expr) -> None:
        inner = proj.unalias()
        if inner.is_type(ARRAY) and not _is_one_based_array(inner):
            original = node_map.get(id(proj)) or node_map.get(id(inner))
            if original is not None:
                _add_rebase_proj(
                    original.parent if isinstance(original.parent, exp.Alias) else original
                )

    for part, _ in checks:
        for node in part.walk():
            if (
                isinstance(node, _ARRAY_LAMBDA_FUNCS)
                and node.this is not None
                and node.this.is_type(ARRAY)
                and not _is_known_1d_array(node.this)
                and (not isinstance(node, exp.Exists) or isinstance(node.expression, exp.Lambda))
            ):
                prepared_node = node_map.get(id(node))
                if prepared_node is not None and prepared_node.this is not None:
                    fn_name = node.sql_name().lower() if isinstance(node, exp.Func) else node.key
                    lambda_array_nodes.append((prepared_node, fn_name))
            size_arr = _get_size_array(node)
            if (
                size_arr is not None
                and size_arr.is_type(ARRAY)
                and not _is_known_1d_array(size_arr)
            ):
                prepared_node = node_map.get(id(node))
                if prepared_node is not None:
                    size_nodes.append(prepared_node)
            elif isinstance(node, exp.ArrayOverlaps):
                prepared_node = node_map.get(id(node))
                if prepared_node is not None:
                    ops = [
                        op
                        for op, top in (
                            (prepared_node.this, node.this),
                            (prepared_node.expression, node.expression),
                        )
                        if top.is_type(ARRAY) and not _is_known_1d_array(top)
                    ]
                    if ops:
                        overlap_nodes.append((prepared_node, ops))
            elif isinstance(node, exp.Select) and id(node) not in seen_selects:
                seen_selects.add(id(node))
                prepared_select = node_map.get(id(node))
                if isinstance(prepared_select, exp.Select):
                    typed_arrs = [
                        arr
                        for arr in _get_unnest_arrays(node)
                        if arr.is_type(ARRAY) and not _is_known_1d_array(arr)
                    ]
                    if typed_arrs:
                        prep_arrs = [
                            p for arr in typed_arrs if (p := node_map.get(id(arr))) is not None
                        ]
                        if prep_arrs:
                            unnest_selects.append((prepared_select, prep_arrs))
                    distinct = node.args.get("distinct")
                    # Both sides of an IN (SELECT ...) compare by value in Spark.
                    parent = node.parent
                    if isinstance(parent, exp.Subquery):
                        parent = parent.parent
                    if distinct is not None or isinstance(parent, (exp.In, exp.SetOperation)):
                        # A set operation can compare arrays itself or feed an IN
                        # subquery. Normalize the projections in each branch.
                        for typed_proj in node.expressions:
                            _add_typed_projection(typed_proj)
                        stars = [p for p in prepared_select.expressions if _is_star_projection(p)]
                        if stars and any(
                            not p.unalias().type or p.unalias().is_type(ARRAY, UNKNOWN)
                            for p in node.expressions
                        ):
                            # Expanded stars only exist in the typed copy. Restore
                            # the real column name without any synthetic table alias.
                            inner = node.expressions[0].unalias()
                            if not (
                                len(node.expressions) == len(prepared_select.expressions) == 1
                                and isinstance(inner, exp.Column)
                                and inner.is_type(ARRAY)
                            ):
                                raise _refuse(
                                    "Postgres may compare array lower bounds in a subquery with "
                                    "`*`. List the columns explicitly so their bounds can be normalized."
                                )
                            star = stars[0]
                            column = exp.Column(
                                this=inner.this.copy(), table=star.args.get("table")
                            )
                            star.replace(column)
                            _add_rebase_proj(column)
                    if distinct is not None and (on_expr := distinct.args.get("on")) is not None:
                        for on_item in on_expr.expressions:
                            _add_rebase(on_item)
                    group = node.args.get("group")
                    original_group = prepared_select.args.get("group")
                    if group is not None and original_group is not None:
                        # qualify() expands GROUP BY 1 into a new column in the typed
                        # copy. Use the original ordinal to normalize its projection.
                        for g, original in zip(group.expressions, original_group.expressions):
                            if original.is_int:
                                idx = original.to_py() - 1
                                if 0 <= idx < len(node.expressions):
                                    _add_typed_projection(node.expressions[idx])
                            elif (
                                isinstance(original, exp.Column)
                                and not original.table
                                and not g.is_type(ARRAY)
                            ):
                                # GROUP BY an output alias has no independent input
                                # type. The SELECT expression is the grouping key.
                                for projection in node.expressions:
                                    if projection.alias == original.name:
                                        _add_typed_projection(projection)
                            elif g.is_type(ARRAY) and not _is_one_based_array(g):
                                _add_rebase(g)
                                for prep_proj in prepared_select.expressions:
                                    if prep_proj.unalias() == original:
                                        _add_rebase_proj(prep_proj)
            elif (
                isinstance(node, exp.ArrayContains)
                and node.this.is_type(ARRAY)
                and not _is_known_1d_array(node.this)
            ):
                prepared_node = node_map.get(id(node))
                if isinstance(prepared_node, exp.ArrayContains):
                    contains_nodes.append((prepared_node, prepared_node.this))
            elif (
                isinstance(node, exp.EQ)
                and isinstance(node.expression, exp.Anonymous)
                and node.expression.name.upper() == "ANY"
                and node.expression.expressions
                and node.expression.expressions[0].is_type(ARRAY)
                and not _is_known_1d_array(node.expression.expressions[0])
            ):
                prepared_node = node_map.get(id(node))
                if (
                    isinstance(prepared_node, exp.EQ)
                    and isinstance(prepared_node.expression, exp.Anonymous)
                    and prepared_node.expression.expressions
                ):
                    contains_nodes.append((prepared_node, prepared_node.expression.expressions[0]))
            elif (
                isinstance(node, exp.ArrayToString)
                and node.this.is_type(ARRAY)
                and not _is_known_1d_array(node.this)
            ):
                prepared_node = node_map.get(id(node))
                if isinstance(prepared_node, exp.ArrayToString):
                    join_nodes.append((prepared_node, prepared_node.this))
            elif isinstance(node, exp.Bracket) and id(node) not in seen_brackets:
                typed_chain = _get_chain(node)
                seen_brackets.update(id(b) for b in typed_chain)
                if id(node) in json_chains:
                    bracket_entries.append(("json", json_chains[id(node)]))
                elif (
                    typed_chain[0].this.is_type(ARRAY)
                    and not _is_known_1d_array(typed_chain[0].this)
                    and all(_has_number(b) for b in typed_chain)
                    and not any(isinstance(b.expressions[0], exp.Slice) for b in typed_chain)
                ):
                    prepared_chain = [node_map.get(id(b)) for b in typed_chain]
                    if all(isinstance(b, exp.Bracket) for b in prepared_chain):
                        bracket_entries.append(
                            ("array", (t.cast(t.List[exp.Bracket], prepared_chain), typed_chain))
                        )

            if isinstance(node, exp.Count) and isinstance(node.this, exp.Distinct):
                for op in node.this.expressions:
                    _add_rebase(op)
            if isinstance(node, exp.Column) and (original := node_map.get(id(node))) is not None:
                typed_columns[id(original)] = node
            if isinstance(node, exp.In) and node.args.get("query") and node.this.is_type(ARRAY):
                membership = node_map.get(id(node))
                if membership is not None:
                    if node.this.type:
                        _type_null_projections(node.args["query"], node.this.type, node_map)
                    memberships.append(membership)

            # Collect Postgres array operands needing `(arr)[:]` rebasing for non-1 lower bounds.
            if isinstance(node, _ARRAY_CMP_OPS) and not isinstance(node.parent, exp.Update):
                if _mixed_rounded_arrays(node) and (comparison := node_map.get(id(node))):
                    widen.append(comparison)
                if isinstance(node, exp.Between):
                    for op in (node.this, node.args.get("low"), node.args.get("high")):
                        _add_rebase(op)
                elif isinstance(node, (exp.In, exp.Greatest, exp.Least)):
                    _add_rebase(node.this)
                    for op in node.expressions:
                        _add_rebase(op)
                else:
                    _add_rebase(node.this)
                    _add_rebase(node.expression)
            elif isinstance(node, exp.Case) and node.this is not None:
                _add_rebase(node.this)
                for branch in node.args["ifs"]:
                    _add_rebase(branch.this)
            elif isinstance(node, exp.ArrayPosition):
                _add_rebase(node.this)
            elif (
                isinstance(node, exp.Anonymous)
                and node.name.upper() == "ARRAY_POSITION"
                and node.expressions
            ):
                _add_rebase(node.expressions[0])

    # Guard array-lambda functions (`exists`, `filter`, `transform`, `array_any`) first so outer
    # `size(...)` / `cardinality(...)` rewrites copy the already-guarded expression.
    for prepared_lambda, fn_name in reversed(lambda_array_nodes):
        if prepared_lambda.this is not None:
            prepared_lambda.set(
                "this",
                _guard_multidim_array_arg(
                    prepared_lambda.this,
                    f"has more than 1 dimension(s) in `{fn_name}`",
                    session,
                ),
            )

    # Rewrite size/cardinality, overlaps, unnest, contains, and join (innermost first).
    for prepared_size in reversed(size_nodes):
        arr = _get_size_array(prepared_size)
        if arr is None:
            continue
        exact_size = exp.func(
            "COALESCE",
            exp.Anonymous(this="ARRAY_LENGTH", expressions=[arr.copy(), exp.Literal.number(1)]),
            exp.Anonymous(this="CARDINALITY", expressions=[arr.copy()]),
        )
        prepared_size.replace(exact_size)

    for prepared_overlap, ops in reversed(overlap_nodes):
        cond: t.Optional[exp.Expr] = None
        ndims_exprs = [exp.Anonymous(this="ARRAY_NDIMS", expressions=[op.copy()]) for op in ops]
        for nd in ndims_exprs:
            gt = exp.GT(this=nd, expression=exp.Literal.number(1))
            cond = gt if cond is None else exp.Or(this=cond, expression=gt)
        ndims_any = (
            ndims_exprs[0].copy()
            if len(ndims_exprs) == 1
            else exp.func("COALESCE", *(nd.copy() for nd in ndims_exprs))
        )
        err = _multidim_runtime_error(
            ops[0], "has more than 1 dimension(s) in `arrays_overlap`", ndims_any, session
        )
        guarded_overlap = exp.Case(
            ifs=[exp.If(this=cond, true=exp.cast(err, "boolean"))],
            default=prepared_overlap.copy(),
        )
        prepared_overlap.replace(exp.paren(guarded_overlap, copy=False))

    for prepared_select, prep_arrs in reversed(unnest_selects):
        cond = None
        ndims_exprs = [exp.Anonymous(this="ARRAY_NDIMS", expressions=[a.copy()]) for a in prep_arrs]
        for nd in ndims_exprs:
            gt = exp.GT(this=nd, expression=exp.Literal.number(1))
            cond = gt if cond is None else exp.Or(this=cond, expression=gt)
        ndims_any = (
            ndims_exprs[0].copy()
            if len(ndims_exprs) == 1
            else exp.func("COALESCE", *(nd.copy() for nd in ndims_exprs))
        )
        err = _multidim_runtime_error(
            prep_arrs[0], "has more than 1 dimension(s) in `UNNEST`", ndims_any, session
        )
        guard_pred = exp.Case(
            ifs=[exp.If(this=cond, true=exp.cast(err, "boolean"))],
            default=exp.Boolean(this=True),
        )
        existing_where = prepared_select.args.get("where")
        if existing_where is not None and existing_where.this is not None:
            # Gate the guard behind a CASE boundary so Postgres does not reorder it ahead of
            # filters that exclude unrelated rows.
            gated = exp.Case(
                ifs=[exp.If(this=existing_where.this.copy(), true=guard_pred)],
                default=exp.Boolean(this=False),
            )
            existing_where.set("this", gated)
        else:
            prepared_select.set("where", exp.Where(this=guard_pred))

    for prepared_contains, arr in reversed(contains_nodes):
        ndims = exp.Anonymous(this="ARRAY_NDIMS", expressions=[arr.copy()])
        err = _multidim_runtime_error(
            arr, "has more than 1 dimension(s) in `array_contains`", ndims, session
        )
        guarded_contains = exp.Case(
            ifs=[
                exp.If(
                    this=exp.GT(this=ndims, expression=exp.Literal.number(1)),
                    true=exp.cast(err, "boolean"),
                )
            ],
            default=prepared_contains.copy(),
        )
        prepared_contains.replace(exp.paren(guarded_contains, copy=False))

    for prepared_join, arr in reversed(join_nodes):
        ndims = exp.Anonymous(this="ARRAY_NDIMS", expressions=[arr.copy()])
        err = _multidim_runtime_error(
            arr, "has more than 1 dimension(s) in `array_join`", ndims, session
        )
        guarded_join = exp.Case(
            ifs=[
                exp.If(
                    this=exp.GT(this=ndims, expression=exp.Literal.number(1)),
                    true=exp.cast(exp.cast(err, "int"), "text"),
                )
            ],
            default=prepared_join.copy(),
        )
        prepared_join.replace(exp.paren(guarded_join, copy=False))

    # Process bracket chains innermost first so nested lookups (e.g. a[v[0]]) compose cleanly.
    for kind, payload in reversed(bracket_entries):
        if kind == "json":
            replacement, first_array_brackets, all_array_brackets, max_dims, typed_chain = payload
            if _is_known_1d_array(typed_chain[0].this):
                continue
            array = _unwrap_parens(first_array_brackets[0].this)
            positions = [b.expressions[0].copy() for b in first_array_brackets]
            for branch_brackets in all_array_brackets:
                branch_arr = _unwrap_parens(branch_brackets[0].this)
                for dim, bracket in enumerate(branch_brackets, 1):
                    bracket.set(
                        "expressions",
                        [_postgres_lower_position(branch_arr, dim, bracket.expressions[0])],
                    )
            null_check = (
                _get_null_check(replacement) if all(_has_number(b) for b in typed_chain) else None
            )
            if null_check is not None:
                check_node, is_null = null_check
                _wrap_multidim_null_check(check_node, is_null, array, positions)
            else:
                _guard_multidim_subscript(
                    first_array_brackets[max_dims - 1], array, max_dims, session
                )
        else:
            prepared_chain, _ = payload
            for bracket in prepared_chain:
                _ensure_one_based(bracket, session)
            array = _unwrap_parens(prepared_chain[0].this)
            positions = [b.expressions[0].copy() for b in prepared_chain]
            for dim, bracket in enumerate(prepared_chain, 1):
                bracket.set(
                    "expressions",
                    [_postgres_lower_position(array, dim, bracket.expressions[0])],
                )
            null_check = _get_null_check(prepared_chain[-1])
            if null_check is not None:
                check_node, is_null = null_check
                _wrap_multidim_null_check(check_node, is_null, array, positions)
            else:
                _guard_multidim_subscript(prepared_chain[-1], array, len(prepared_chain), session)

    # Rebase Postgres array expressions to 1-based lower bounds in comparisons, array_position,
    # DISTINCT, and GROUP BY (innermost first so nested array expressions stay valid).
    for prep_proj in reversed(rebase_projs):
        _rebase_select_projection(prep_proj)
    for prep_expr in reversed(rebase_exprs):
        prep_expr.replace(_rebase_pg_array(prep_expr))
    for comparison in reversed(widen):
        for operand in _array_comparison(comparison):
            operand.replace(
                exp.Cast(this=operand.copy(), to=_array_of(exp.DataType.build("double")))
            )
    predicates = [
        (predicate, _membership_fallback(predicate, typed_columns)) for predicate in memberships
    ]
    for predicate, fallback in reversed(predicates):
        predicate.replace(exp.Coalesce(this=predicate.copy(), expressions=[fallback]))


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


def _rewrite_postgres_round_double(node: exp.Round) -> exp.Expr:
    """Round a Postgres float/double half-away-from-zero without 15-digit NUMERIC truncation."""
    inner = node.this.this if isinstance(node.this, exp.Cast) else node.this
    val = exp.cast(exp.paren(inner.copy(), copy=False), "double")
    trunc = exp.Anonymous(this="TRUNC", expressions=[val.copy()])
    frac = exp.Abs(this=exp.Sub(this=val.copy(), expression=trunc.copy()))
    half_step = exp.Case(
        ifs=[
            exp.If(
                this=exp.GTE(this=frac, expression=exp.Literal.number(0.5)),
                true=exp.Sign(this=val.copy()),
            )
        ],
        default=exp.Literal.number(0),
    )
    return exp.paren(exp.Add(this=trunc, expression=half_step), copy=False)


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


def _wide_rounded_double(value: exp.Expr, postgres: bool) -> exp.Expr:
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
    lower_billion = "spacing = 4294967296 AND ABS(n) % 1000000000 >= 947366912"
    if postgres:
        # The significand fits BIGINT. Rebuild the power-of-two factor in
        # NUMERIC without passing through extra_float_digits or a float cast.
        conversion = """
            SELECT CASE WHEN ABS(n - ROUND(n, -digits)) < spacing / 2
                        THEN ROUND(n, -digits)
                        WHEN {lower_billion} THEN TRUNC(n, 1 - digits)
                        ELSE ROUND(n, 1 - digits) END
            FROM (
                SELECT CAST(x / spacing AS BIGINT)
                           * POWER(CAST(2 AS NUMERIC), CAST(ROUND(LN(spacing) / LN(2)) AS INT)) AS n,
                       CAST(FLOOR(LN(spacing) / LN(10)) AS INT) + 1 AS digits, spacing
                FROM ({measure}) AS measured
            ) AS parts
        """
    else:
        # DuckDB 1.2 rounds HUGEINT through DOUBLE with a variable scale.
        # Use integer remainders at both scales instead.
        conversion = """
            SELECT CAST(SIGN(x) AS BIGINT) * (n +
                CASE WHEN r * 2 < spacing THEN -r
                     WHEN (10 * step - r) * 2 < spacing THEN 10 * step - r
                     WHEN (r % step) * 2 < step OR ({lower_billion}) THEN -(r % step)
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
    query = parse_one(
        conversion.format(measure=measure, lower_billion=lower_billion),
        read="postgres" if postgres else "duckdb",
    )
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
    value: exp.Expr,
    target: exp.DataType,
    as_double: bool,
    *,
    safe: bool = False,
    postgres: bool = False,
) -> exp.Expr:
    """Bridge whole floats through BIGINT before scaling or losing significant digits."""
    convert = exp.TryCast if safe and not postgres else exp.Cast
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
        rounded = _wide_rounded_double(operand, postgres)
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
    converted = exp.Case(
        ifs=[
            exp.If(this=in_range, true=convert(this=whole, to=target.copy())),
            exp.If(this=special, true=exp.Null()),
        ],
        default=convert(this=wide, to=target.copy()),
    )
    if safe and postgres:
        # Postgres renders TRY_CAST as CAST. Whole values need no fractional
        # rounding, so guard the open precision interval before attempting it.
        limit = 10 ** (precision - (scale[0] if scale else 0))
        fits = exp.and_(
            exp.GT(this=amount.copy(), expression=exp.Literal.number(-limit)),
            exp.LT(this=amount.copy(), expression=exp.Literal.number(limit)),
        )
        return exp.Case(ifs=[exp.If(this=fits, true=converted)])
    return converted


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
    engine, to_sql = session.execution_dialect, session._to_sql
    prepared = statement.copy()
    for lambda_ in prepared.find_all(exp.Lambda):
        rename_ambiguous_parameters(lambda_, are_columns_qualified=True)
    if not engine.INDEX_OFFSET:
        return prepared  # It counts from 0 like Spark.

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
    inner_columns = [c for c in prepared.find_all(exp.Column) if MERGE_INNER_COLUMN in c.meta]
    unknown = next((c for c in inner_columns if not c.meta[MERGE_INNER_COLUMN]), None)
    if unknown is not None:
        unbound = unknown.alias_or_name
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
    typed_parts = [get_parts(typed) for get_parts in (_get_conditions, _get_values)]
    value_targets = [col_name for col_name, _ in _get_value_assignments(statement)]
    typed_using = typed.args.get("using")
    if inner_columns:
        for column in typed.find_all(exp.Column):
            if column.meta.get(MERGE_INNER_COLUMN):
                column.set("table", None)
    schema, target_types = _annotate(typed, session)

    problems = [_set_type(lookup, typed_lookup, session) for lookup, typed_lookup in typed_lookups]
    if session._is_duckdb:
        for part in (*typed_parts[0], *typed_parts[1]):
            mark_positions_of_lambdas(part)
    chains: t.List[t.Tuple[t.List[exp.Bracket], t.List[exp.Bracket]]] = []
    for lookup, typed_lookup in typed_lookups:  # `x[1][2]` comes before `x[1]`.
        if any(lookup is other for chain, _ in chains for other in chain):
            continue
        typed_chain = _get_chain(typed_lookup)
        if session._is_postgres and _is_in_json_of_array(typed_chain):
            chains.append((_get_chain(lookup), typed_chain))
        elif _has_wrong_position(lookup, typed_lookup, session):
            if is_new or _depends_on_type(lookup, engine):
                _count_from_one(lookup, session)
            else:
                typed_lookup.meta[DIFFERENCE] = (
                    "positions start at 1 there, and SQLFrame only converts plain numbers"
                )
    json_chains: t.Dict[
        int,
        t.Tuple[
            exp.Expr, t.List[exp.Bracket], t.List[t.List[exp.Bracket]], int, t.List[exp.Bracket]
        ],
    ] = {}
    for chain, typed_chain in reversed(chains):
        replacement, first_brackets, all_brackets, max_dims = _look_up_json_in_array(
            chain, typed_chain, session
        )
        json_chains[id(typed_chain[-1])] = (
            replacement,
            first_brackets,
            all_brackets,
            max_dims,
            typed_chain,
        )
    conditions, values = (
        list(zip(get_parts(statement), get_parts(prepared), parts))
        for get_parts, parts in zip((_get_conditions, _get_values), typed_parts)
    )

    def is_changed(part: t.Tuple[exp.Expr, exp.Expr, exp.Expr]) -> bool:
        return to_sql(part[0]) != to_sql(part[1])

    # A write is atomic. A corrected lookup in one assignment or clause requires
    # checking the functions in every other assignment before submitting any of it.
    affected = is_new or any(map(is_changed, conditions)) or any(map(is_changed, values))
    if unbound and (not affected or any(problems)):
        if unknown is not None:
            raise ValueError(f"Column `{unbound}` does not exist in any of the tables.")
        raise ValueError(f"Column `{unbound}` does not exist in the table.")
    if affected:
        for column in inner_columns:
            if column.meta[MERGE_INNER_COLUMN]:
                column.set("table", None)
    checked_values = values if affected else []
    checks = [(part, part) for *_, part in conditions if affected]
    checks += [(part, None) for *_, part in checked_values]
    node_map = {id(typed_node): node for typed_node, node in typed_nodes}
    json_keys: t.List[t.Tuple[exp.JSONKeys, exp.Expr]] = []
    pattern_rewrites: t.List[t.Tuple[exp.Expr, str]] = []
    float_rewrites: t.Dict[int, exp.Expr] = {}
    rewrite_rounding = False
    decimal_casts: t.Dict[int, t.Tuple[exp.Cast, bool]] = {}
    decimal_targets: t.Dict[int, t.Tuple[exp.DataType, bool]] = {}
    for part, condition in checks:
        for node in part.walk():
            if (
                session._is_postgres
                and isinstance(node, exp.Cast)
                and node.to.is_type(exp.DataType.Type.BOOLEAN)
                and (node.this.is_number or node.this.is_type(*exp.DataType.NUMERIC_TYPES))
                and (cast_node := node_map.get(id(node))) is not None
            ):
                cast_node.meta["numeric_boolean"] = True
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
                operand = _rounding_input(node)
                handle_float = (
                    (
                        isinstance(node, (exp.Floor, exp.Ceil))
                        or (session._is_postgres and operand is not node.this)
                    )
                    and _is_double(operand)
                    and not operand.is_type(
                        *exp.DataType.INTEGER_TYPES,
                        exp.DataType.Type.DECIMAL,
                        *exp.DataType.TEXT_TYPES,
                    )
                )
                prepared_node = node_map.get(id(node))
                if prepared_node is not None and (keep_integer or handle_float):
                    # A Postgres origin check may copy this operand into
                    # several branches. Carry the decision with each copy.
                    prepared_node.meta["keep_integer"] = keep_integer
                    rewrite_rounding = True
            if (
                isinstance(node, exp.Cast)
                and node.to.is_type(exp.DataType.Type.DECIMAL)
                and node.to.expressions
                and isinstance(cast := node_map.get(id(node)), exp.Cast)
            ):
                rounded = _rounded_float_result(node.this)
                if rounded is not None:
                    decimal_casts[id(cast)] = (cast, rounded)
                elif (
                    session._is_postgres
                    and isinstance(cast, exp.TryCast)
                    and cast.args.get("safe")
                    and _is_integer_result(node.this)
                ):
                    # An exact BIGINT can still overflow a narrow TRY_CAST.
                    decimal_casts[id(cast)] = (cast, False)
            if (
                session._is_postgres
                and isinstance(node, exp.Column)
                and node.table
                and not node.is_star
                and node.is_type(UNKNOWN)
                and node.find_ancestor(exp.Select)
                and isinstance(orig := node_map.get(id(node)), exp.Column)
                and orig.table
                and (
                    orig.find_ancestor(exp.Subquery, exp.Exists)
                    or (
                        isinstance(prepared, exp.Merge)
                        and condition is not None
                        and not orig.find_ancestor(exp.Select)
                        and orig.table
                        not in (prepared.this.alias_or_name, prepared.args["using"].alias_or_name)
                    )
                )
            ):
                raise _refuse(
                    f"Cannot verify the binding of `{orig.sql()}` in this Postgres statement. "
                    "Qualify it with a visible relation or project it in the MERGE source."
                )
            if session._is_postgres and isinstance(node, exp.Select):
                prepared_sel = node_map.get(id(node))
                if isinstance(prepared_sel, exp.Select):
                    if node.args.get("distinct") and any(
                        _is_star_projection(e) for e in prepared_sel.expressions
                    ):
                        has_array_or_unknown = any(
                            not e.unalias().type or e.unalias().is_type(ARRAY, UNKNOWN)
                            for e in node.expressions
                        )
                        if has_array_or_unknown:
                            raise _refuse(
                                "`SELECT DISTINCT *` on Postgres can distinguish arrays with "
                                "different lower bounds that Spark treats as equal. List the "
                                "columns explicitly instead of `*`." + ("" if is_new else WAY_OUT)
                            )
                    group = node.args.get("group")
                    if group is not None:
                        for g in group.expressions:
                            if g.is_int:
                                idx = g.to_py() - 1
                                if not (0 <= idx < len(prepared_sel.expressions)) or (
                                    _is_star_projection(prepared_sel.expressions[idx])
                                ):
                                    raise _refuse(
                                        "Ordinal `GROUP BY` with `*` on Postgres can distinguish "
                                        "arrays with different lower bounds that Spark treats as "
                                        "equal. Group by explicit column names instead."
                                        + ("" if is_new else WAY_OUT)
                                    )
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
                    if session._is_duckdb and literal.is_number:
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
    if session._is_postgres and checks:
        # Postgres requires parentheses around a function result before
        # subscripting it, including calls copied into lower-bound guards.
        for lookup in lookups:
            if (
                rewrite_rounding
                and isinstance(lookup.this, exp.Func)
                and not isinstance(lookup.this, exp.Array)
            ):
                lookup.set("this", exp.Paren(this=lookup.this))
        _protect_postgres_multidimensional(checks, json_chains, node_map, session)
    # Rewrite inside out. A surrounding function or cast copies its input.
    direct = {id(value.unalias().unnest()) for value in _get_values(prepared)}
    for rounding in reversed(list(prepared.find_all(*_ROUNDING)) if rewrite_rounding else []):
        if "keep_integer" not in rounding.meta:
            continue
        if rounding.meta["keep_integer"]:
            rounding.replace(exp.paren(_rounding_input(rounding).copy(), copy=False))
        elif isinstance(rounding, exp.Round):
            rounding.replace(_rewrite_postgres_round_double(rounding))
        else:
            rounding.replace(_rewrite_floor_ceil(rounding, direct=id(rounding) in direct))
    # A DECIMAL input can use native rounding and still have a BIGINT
    # consumer. Apply the arithmetic check even when rounding was unchanged.
    if checks:
        for operation in reversed(list(prepared.find_all(*_LONG_ARITHMETIC))):
            if operation.meta.get("wrap_long"):
                operation.replace(_wrap_long(operation))
    for cast, rounded in reversed(decimal_casts.values()):
        cast.replace(
            _as_decimal(
                cast.this,
                cast.to,
                rounded,
                safe=isinstance(cast, exp.TryCast)
                and bool(cast.args.get("safe") or session._is_duckdb),
                postgres=session._is_postgres,
            )
        )
    # A function's output name belongs in SELECT, never on the RHS of SET or in VALUES.
    for _, value, _ in checked_values:
        if isinstance(value, exp.Alias):
            value.replace(value.unalias())
    if decimal_targets:
        assignments = _get_values(prepared)
        for index, (target, rounded) in decimal_targets.items():
            value = assignments[index]
            value.replace(_as_decimal(value, target, rounded, postgres=session._is_postgres))
    if session._is_postgres and checks:
        # PostgreSQL type-checks even unreachable CASE arms and has no
        # NUMERIC-to-BOOLEAN cast. The comparison also preserves NULL.
        for cast in reversed(list(prepared.find_all(exp.Cast))):
            if cast.meta.get("numeric_boolean"):
                cast.replace(
                    exp.paren(exp.NEQ(this=cast.this.copy(), expression=exp.Literal.number(0)))
                )
    return prepared


def _refuse(reason: str) -> ValueError:
    return ValueError(f"SQLFrame didn't run this statement, so no rows were changed. {reason}")
