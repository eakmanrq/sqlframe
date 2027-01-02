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


def _read_number(number: str) -> str:
    # Count digits without converting the token to a Python int or float.
    # Spark counts a leading zero only when both a fraction and an exponent
    # follow it. Signs, decimal points and the exponent marker do not count.
    digits = sum(c.isdigit() for c in number)
    if number.lstrip("-").startswith("0") and ("." not in number or "e" not in number.lower()):
        digits -= 1
    if digits > 1000:
        raise ValueError("JSON number too long")
    return number


_DECODER = json.JSONDecoder(
    parse_constant=_reject_nonfinite, parse_int=_read_number, parse_float=_read_number, strict=False
)


def _skip_space(doc: str, pos: int) -> int:
    while pos < len(doc) and doc[pos] in " \t\n\r":
        pos += 1
    return pos


_MAX_FIELD_UNITS = 50_000


def _object_keys(doc: str) -> t.List[str]:
    """Read the first complete object, preserving duplicate keys at the top level."""
    # Let Python decode scalars, but track containers explicitly. Spark
    # accepts 1000 levels including the object itself. Python's recursion
    # limit can reject valid documents or admit deeper ones.
    keys = []
    ends = ["}"]
    pos = _skip_space(doc, 1)
    first = True
    while ends:
        if doc[pos] == ends[-1]:
            ends.pop()
            pos = _skip_space(doc, pos + 1)
            first = False
            continue
        if not first:
            if doc[pos] != ",":
                raise ValueError("Expected a comma")
            pos = _skip_space(doc, pos + 1)
        if ends[-1] == "}":
            if doc[pos] != '"':
                raise ValueError("Expected an object key")
            key, pos = _DECODER.raw_decode(doc, pos)
            # Spark limits each decoded name, including nested ones, to
            # 50,000 UTF-16 code units. A supplementary character uses two.
            if len(key) * 2 > _MAX_FIELD_UNITS and (
                len(key) > _MAX_FIELD_UNITS
                or len(key.encode("utf-16-le", "surrogatepass")) > 2 * _MAX_FIELD_UNITS
            ):
                raise ValueError("JSON field name too long")
            if len(ends) == 1:
                keys.append(key)
            pos = _skip_space(doc, pos)
            if doc[pos] != ":":
                raise ValueError("Expected a colon")
            pos = _skip_space(doc, pos + 1)
        first = doc[pos] in "{["
        if first:
            if len(ends) >= 1000:
                raise ValueError("JSON nesting too deep")
            ends.append("}" if doc[pos] == "{" else "]")
            pos += 1
        else:
            _, pos = _DECODER.raw_decode(doc, pos)
        pos = _skip_space(doc, pos)
    return keys


def json_object_keys(doc: t.Optional[str]) -> t.Optional[t.List[str]]:
    if doc is None:
        return None
    doc = doc.lstrip(" \t\n\r")
    if not doc.startswith("{"):
        return None
    if "'" in doc:
        doc = _quote_json_strings(doc)
    try:
        keys = _object_keys(doc)
    except (ValueError, IndexError):
        return None
    # Spark's UTF-8 strings replace an unpaired UTF-16 surrogate with '?'.
    return [key.encode("utf-8", errors="replace").decode() for key in keys]
