"""
Keep the parameters of a Python lambda apart from the columns of a DataFrame.

In `F.transform("a", lambda x: x + F.col("x"))` the parameter and the column share a name, but Spark
treats them as different things. The references that the Python function receives are therefore
marked, so that only real columns are resolved to a table, and a parameter gets a new name when SQL
could not tell the two apart.
"""

from __future__ import annotations

import typing as t
from uuid import uuid4

from sqlglot import exp, parse_one
from sqlglot.dialects.dialect import Dialect
from sqlglot.errors import ParseError
from sqlglot.schema import MappingSchema

# Set on the identifiers of a parameter, where the lambda declares it and where its body uses it.
# The value is unique to the parameter, because nested lambdas can use the same name.
_PARAMETER = "lambda_parameter"
_WAS_AMBIGUOUS = "was_ambiguous"
_NO_INITIAL_VALUE = "no_initial_value"


def _parameter_id(expression: t.Optional[exp.Expr]) -> t.Optional[str]:
    if isinstance(expression, exp.Column):
        expression = expression.this
    return expression._meta.get(_PARAMETER) if expression and expression._meta else None


def is_lambda_parameter(expression: exp.Expr) -> bool:
    """Whether a column or identifier refers to the parameter of a Python lambda."""
    return _parameter_id(expression) is not None


def has_lambda_parameter(expression: exp.Expr) -> bool:
    """Whether an expression uses the parameter of a Python lambda."""
    return any(is_lambda_parameter(column) for column in expression.find_all(exp.Column))


def had_ambiguous_parameter(expression: exp.Expr, dialect: Dialect) -> bool:
    """Whether a Python lambda would mean something else in SQL without new or quoted names."""
    return any(
        _WAS_AMBIGUOUS in lambda_.meta
        or any(
            is_lambda_parameter(x) and not _is_column(x.name, dialect) for x in lambda_.expressions
        )
        for lambda_ in expression.find_all(exp.Lambda)
    )


def _is_column(name: str, dialect: Dialect) -> bool:
    """Whether SQL takes a name for a column, unlike `null` or `case`."""
    try:
        return isinstance(parse_one(name, dialect=dialect), exp.Column)
    except ParseError:
        return False


def lambda_parameter(variable: exp.Identifier) -> exp.Pseudocolumn:
    """
    Create the reference to a lambda's variable that is passed to the Python function.

    SQLGlot writes a pseudocolumn like any other column, but doesn't look for the table that it
    belongs to. A plain identifier would change automatic names such as `greatest__b__`, because
    these use the first identifier that a search from the top finds.
    """
    reference = exp.to_identifier(variable.name, quoted=False)
    variable.meta[_PARAMETER] = reference.meta[_PARAMETER] = uuid4().hex
    return exp.Pseudocolumn(this=reference)


def rename_ambiguous_parameters(
    expression: exp.Lambda,
    other_names: t.Iterable[str] = (),
    are_columns_qualified: bool = False,
) -> exp.Lambda:
    """
    Rename the parameters of a Python lambda that share a name with a column, a table or an outer
    lambda's parameter that its body uses. In SQL these would all refer to the parameter.

    Also rename the parameters that have one of the `other_names`. If the columns already have the
    name of their table, only that part can refer to the parameter.
    """
    nested = [
        variable for child in expression.this.find_all(exp.Lambda) for variable in child.expressions
    ]
    local_ids = {_parameter_id(variable) for variable in (*expression.expressions, *nested)}
    references = [x for x in expression.this.find_all(exp.Identifier) if is_lambda_parameter(x)]
    # SQL takes these for the parameter. The name of a column can only be one if its table is missing.
    ambiguous_names = {x.name.lower() for x in references if _parameter_id(x) not in local_ids}
    used_names = {name.lower() for name in other_names}
    for column in expression.this.find_all(exp.Column):
        if not is_lambda_parameter(column):
            names = [part.name.lower() for part in column.parts]
            ambiguous_names.add(names[0])
            used_names.update(names[:1] if are_columns_qualified else names)
    used_names |= ambiguous_names
    reserved_names = {variable.name.lower() for variable in (*expression.expressions, *nested)}

    for variable in expression.expressions:
        name = variable.name
        if is_lambda_parameter(variable) and name.lower() in used_names:
            if name.lower() in ambiguous_names:
                expression.meta[_WAS_AMBIGUOUS] = True
            suffix = 1
            while f"{name}_{suffix}".lower() in used_names | reserved_names:
                suffix += 1
            name = f"{name}_{suffix}"
            for identifier in (variable, *references):
                if _parameter_id(identifier) == _parameter_id(variable):
                    identifier.set("this", name)
        used_names.add(name.lower())
    return expression


def _get_readable_names(
    lambda_: exp.Lambda, query: exp.Query, schema: MappingSchema
) -> t.List[str]:
    """
    Get the names of the columns and tables that a lambda could read once the optimizer has merged
    the CTEs. The lambda's own CTE and those that read its result don't add any.
    """
    own_cte = lambda_.find_ancestor(exp.CTE)
    results: t.Set[str] = set()
    names: t.List[str] = []
    for cte in query.ctes:
        tables = list(cte.find_all(exp.Table))
        if cte is own_cte or any(table.name in results for table in tables):
            results.add(cte.alias)
            continue
        names.extend(cte.this.named_selects)
        names.extend(source.alias_or_name for source in cte.find_all(exp.Table, exp.DerivedTable))
        for table in tables:
            names.extend(schema.find(table, raise_on_missing=False) or ())
    return names


def prepare_lambdas(expression: exp.Query, schema: MappingSchema) -> None:
    """
    Get the lambdas of a query ready for SQLGlot's optimizer and type annotator. `restore_lambdas`
    reverts this.

    The optimizer also replaces references to an alias, such as `v` in `SELECT x AS v, v + 1`. It
    leaves the parameters of a lambda alone when these are plain identifiers, which is how SQLGlot
    parses them.
    """
    for lambda_ in list(expression.find_all(exp.Lambda)):
        for column in list(lambda_.this.find_all(exp.Pseudocolumn)):
            if is_lambda_parameter(column):
                column.replace(column.this)
        if lambda_.this.find(exp.Struct):
            # In `x -> {'f': x}`, DuckDB before 2.0.1 reads a column or table that is called `x`.
            names = _get_readable_names(lambda_, expression, schema)
            rename_ambiguous_parameters(lambda_, names)
        function = lambda_.parent
        if isinstance(function, exp.Reduce) and not function.args.get("initial"):
            # SQLGlot 30.41 reads the type of the initial value, which DuckDB's aggregate omits.
            placeholder = exp.Placeholder()
            placeholder.meta[_NO_INITIAL_VALUE] = True
            function.set("initial", placeholder)


def restore_lambdas(expression: exp.Expr) -> None:
    """Turn the parameters of Python lambdas into columns, so that they are quoted like columns."""
    for lambda_ in list(expression.find_all(exp.Lambda)):
        initial = lambda_.parent.args.get("initial") if lambda_.parent else None
        if initial and initial._meta and _NO_INITIAL_VALUE in initial._meta:
            initial.pop()
        # Columns can have a table name by now, and Spark reads `item.price` as a field of the
        # parameter when that is called `item`.
        rename_ambiguous_parameters(lambda_)
        variables = {_parameter_id(x): x for x in lambda_.expressions if is_lambda_parameter(x)}
        for identifier in list(lambda_.this.find_all(exp.Identifier)):
            variable = variables.get(_parameter_id(identifier))
            if variable:
                # Copy the variable, because the optimizer doesn't quote a function's arguments.
                column = exp.Column(this=variable.copy())
                column.type = identifier.type
                identifier.replace(column)
