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

from sqlglot import exp

# Set on the identifiers of a parameter, where the lambda declares it and where its body uses it.
# The value is unique to the parameter, because nested lambdas can use the same name.
_PARAMETER = "lambda_parameter"
_NO_INITIAL_VALUE = "no_initial_value"


def _parameter_id(expression: t.Optional[exp.Expr]) -> t.Optional[str]:
    if isinstance(expression, exp.Column):
        expression = expression.this
    return expression._meta.get(_PARAMETER) if expression and expression._meta else None


def is_lambda_parameter(expression: exp.Expr) -> bool:
    """Whether a column or identifier refers to the parameter of a Python lambda."""
    return _parameter_id(expression) is not None


def lambda_parameter(variable: exp.Identifier) -> exp.Pseudocolumn:
    """
    Create the reference to a lambda's variable that is passed to the Python function.

    SQLGlot writes a pseudocolumn like any other column, but doesn't look for the table that it
    belongs to.
    """
    reference = exp.to_identifier(variable.name, quoted=False)
    variable.meta[_PARAMETER] = reference.meta[_PARAMETER] = uuid4().hex
    return exp.Pseudocolumn(this=reference)


def rename_ambiguous_parameters(expression: exp.Lambda) -> exp.Lambda:
    """
    Rename the parameters of a Python lambda that share a name with a column, a table or an outer
    lambda's parameter that its body uses. In SQL these would all refer to the parameter.
    """
    nested = [
        variable for child in expression.this.find_all(exp.Lambda) for variable in child.expressions
    ]
    local_ids = {_parameter_id(variable) for variable in (*expression.expressions, *nested)}
    references = [x for x in expression.this.find_all(exp.Identifier) if is_lambda_parameter(x)]
    used_names = {x.name.lower() for x in references if _parameter_id(x) not in local_ids}
    for column in expression.this.find_all(exp.Column):
        if not is_lambda_parameter(column):
            used_names.update(part.name.lower() for part in column.parts)
    reserved_names = {variable.name.lower() for variable in (*expression.expressions, *nested)}

    for variable in expression.expressions:
        name = variable.name
        if is_lambda_parameter(variable) and name.lower() in used_names:
            suffix = 1
            while f"{name}_{suffix}".lower() in used_names | reserved_names:
                suffix += 1
            name = f"{name}_{suffix}"
            for identifier in (variable, *references):
                if _parameter_id(identifier) == _parameter_id(variable):
                    identifier.set("this", name)
        used_names.add(name.lower())
    return expression


def prepare_lambdas(expression: exp.Expr, resolve_names: bool) -> None:
    """
    Get the lambdas of a query ready for SQLGlot's optimizer and type annotator. `restore_lambdas`
    reverts this.

    Rules that resolve names also replace references to an alias, such as `v` in
    `SELECT x AS v, v + 1`. They leave the parameters of a lambda alone when these are plain
    identifiers, which is how SQLGlot parses them. Other queries keep the pseudocolumns, because
    newer SQLGlot releases give such an identifier a type, which changes the SQL of `v[1]`.
    """
    for lambda_ in list(expression.find_all(exp.Lambda)):
        if resolve_names:
            for column in list(lambda_.this.find_all(exp.Pseudocolumn)):
                if is_lambda_parameter(column):
                    column.replace(column.this)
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
        for identifier in list(lambda_.this.find_all(exp.Identifier)):
            node = identifier.parent if isinstance(identifier.parent, exp.Column) else identifier
            declared = isinstance(node.parent, exp.Lambda) and node.arg_key == "expressions"
            if is_lambda_parameter(identifier) and type(node) is not exp.Column and not declared:
                column = exp.Column(this=identifier.copy())
                column.type = node.type
                node.replace(column)
