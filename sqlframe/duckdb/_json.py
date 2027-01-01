import json
import typing as t


def _quote_json_strings(doc: str) -> str:
    """Normalize the single-quoted strings Spark accepts, including escaped apostrophes."""
    result: t.List[str] = []
    quote = ""
    chars = iter(doc)
    for char in chars:
        if not quote and char in ("'", '"'):
            quote = char
            char = '"'
        elif char == quote:
            quote = ""
            char = '"'
        elif quote and char == "\\":
            char = next(chars, "")
            if char != "'":
                result.append("\\")
        elif quote == "'" and char == '"':
            result.append("\\")
        result.append(char)
    return "".join(result)


def _reject_nonfinite(number: str) -> t.NoReturn:
    raise ValueError(number)


# Spark's JSON_OBJECT_KEYS preserves duplicate keys and reads just the first
# complete object. Validate nested values without converting numbers to Python
# integers or allowing NaN and Infinity as JSON numbers.
_DECODER = json.JSONDecoder(
    object_pairs_hook=lambda pairs: [name for name, _ in pairs],
    parse_constant=_reject_nonfinite,
    parse_int=str,
    parse_float=str,
    strict=False,
)


def json_object_keys(doc: t.Optional[str]) -> t.Optional[t.List[str]]:
    if doc is None:
        return None
    doc = doc.lstrip(" \t\n\r")
    if not doc.startswith("{"):
        return None
    if "'" in doc:
        doc = _quote_json_strings(doc)
    try:
        keys, _ = _DECODER.raw_decode(doc)
    except (ValueError, RecursionError):
        return None
    # Spark's UTF-8 strings replace an unpaired UTF-16 surrogate with '?'.
    return [key.encode("utf-8", errors="replace").decode() for key in keys]
