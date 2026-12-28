import functools
import re
import typing as t
from collections import deque

from sqlglot import exp
from sqlglot.helper import ensure_list
from typing_extensions import ParamSpec

from sqlframe.base.column import Column

P = ParamSpec("P")
T = t.TypeVar("T")


class _NamedCallable(t.Protocol[P, T]):
    __name__: str

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> T: ...


def _auto_alias_source(expression: exp.Expr) -> exp.Expr:
    source = expression._meta and expression._meta.get("sqlframe_auto_alias_source")
    return source if isinstance(source, exp.Expr) else expression


def _with_auto_alias_source(column: Column, source: exp.Expr) -> Column:
    # Store the original expression for naming, without retaining nested rewrites.
    column.column_expression.meta["sqlframe_auto_alias_source"] = source.transform(
        _auto_alias_source
    )
    return column


def _auto_alias_name(expression: exp.Expr) -> str:
    queue = deque([expression])
    literal: t.Optional[exp.Literal] = None
    while queue:
        node = _auto_alias_source(queue.popleft())
        if isinstance(node, exp.Identifier):
            return node.name
        if literal is None and isinstance(node, exp.Literal):
            literal = node
        queue.extend(node.iter_expressions())
    return literal.this if literal is not None else ""


def func_metadata(
    unsupported_engines: t.Optional[t.Union[str, t.List[str]]] = None,
) -> t.Callable[[t.Callable[P, T]], t.Callable[P, T]]:
    def _metadata(func: t.Callable[P, T]) -> t.Callable[P, T]:
        named_func = t.cast(_NamedCallable[P, T], func)

        @functools.wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> T:
            funcs_to_not_auto_alias = [
                "posexplode",
                "explode_outer",
                "json_tuple",
                "posexplode_outer",
                "stack",
                "inline",
                "inline_outer",
                "window",
                "session_window",
                "window_time",
            ]

            result = named_func(*args, **kwargs)
            if (
                isinstance(result, Column)
                and isinstance(_auto_alias_source(result.column_expression), exp.Func)
                and not isinstance(result.expression, exp.Alias)
                and named_func.__name__ not in funcs_to_not_auto_alias
            ):
                col_name = _auto_alias_name(result.column_expression)
                alias_name = f"{named_func.__name__}__{col_name}__"
                # BigQuery has restrictions on alias names so we constrain it to alphanumeric characters and underscores
                return result.alias(re.sub(r"\W", "_", alias_name))  # type: ignore[return-value]
            return result

        wrapper.unsupported_engines = (  # type: ignore[attr-defined]
            ensure_list(unsupported_engines) if unsupported_engines else []
        )
        return wrapper

    return _metadata
