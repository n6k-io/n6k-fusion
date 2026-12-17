from collections.abc import Mapping

Verbs = Mapping[str, bool | str | Mapping[str, bool | str]]
Grants = Mapping[str, Verbs]

Verb = tuple[str, str | None, str | None]
Specs = list[tuple[tuple[str, str] | None, list[Verb]]]

_VERBS = ["select", "insert", "update", "delete", "call"]
# What a verb's grant may be given apart: the rows it reaches (`using`), and what those it writes must be (`check`).
_PARTS = {"update": ("using", "check"), "insert": ("check",)}


def _filter(name: str, rows: object) -> str | None:
    """``None`` for every row."""
    if rows is True:
        return None
    if isinstance(rows, str):
        return rows
    raise ValueError(f"{name} must be True or a filter string, not {rows!r}")


def split_name(name: str) -> tuple[str, str]:
    """``schema.name``, or ``name`` in ``main``."""
    parts = name.split(".")
    if len(parts) == 1:
        return "main", parts[0]
    if len(parts) == 2 and all(parts):
        return parts[0], parts[1]
    raise ValueError(f"{name!r} is not 'name' or 'schema.name'")


def specs_of(grants: Grants) -> Specs:
    """What each entry is of, ``(schema, name)`` or ``None`` for ``"*"``, and its ``(verb, filter, check)``s."""
    specs: Specs = []
    for name, verbs in grants.items():
        if not isinstance(verbs, Mapping):
            raise ValueError(  # noqa: TRY004
                f"grants are {{'schema.name' or '*': {{verb: ...}}}}, not {{{name!r}: {verbs!r}}}"
            )
        granted = [_verb(name, verb, rows) for verb, rows in verbs.items() if rows is not False]
        specs.append((None if name == "*" else split_name(name), granted))
    return specs


def _verb(name: str, verb: str, rows: object) -> Verb:
    if verb not in _VERBS:
        raise ValueError(f"{name}: {verb!r} is not one of {_VERBS}")
    if not isinstance(rows, Mapping):
        if rows is not True and not isinstance(rows, str):
            raise ValueError(f"{name}: {verb} must be True, False or a filter string, not {rows!r}")
        both = _filter(f"{name}: {verb}", rows)
        return verb, both, both
    parts = _PARTS.get(verb, ())
    if not rows or not set(rows) <= set(parts):
        allowed = " and ".join(map(repr, parts)) or "no parts: it is True, False or a filter string"
        raise ValueError(f"{name}: {verb} takes {allowed}, not {dict(rows)!r}")
    using = _filter(f"{name}: {verb} using", rows.get("using", True))
    return verb, using, _filter(f"{name}: {verb} check", rows["check"]) if "check" in rows else using
