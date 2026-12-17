"""An RPC's parameters: what SQL type each is listed as, and the Python value of what a client sends for it.

The client casts an argument to the listed type only where the parameter has no default, so every value is checked here.
Dates, times, UUIDs and lists come as the text DuckDB prints them as."""

import inspect
import math
import re
import types
import typing
from collections.abc import Callable
from datetime import date, datetime, time
from decimal import Decimal
from typing import Annotated, Any, NamedTuple, Union
from uuid import UUID

SQL_TYPES: dict[Any, str] = {
    bool: "BOOLEAN",
    int: "BIGINT",
    float: "DOUBLE",
    str: "VARCHAR",
    date: "DATE",
    time: "TIME",
    datetime: "TIMESTAMP",
    UUID: "UUID",
}

DATE_FORM = r"\d{4}-\d\d-\d\d"
# Python would drop digits past the sixth, and take 24:00:00 for midnight.
TIME_FORM = r"(?!24)\d\d:\d\d:\d\d(\.\d{1,6}0*)?"
FORMS = {date: DATE_FORM, time: TIME_FORM, datetime: rf"{DATE_FORM}([ T]{TIME_FORM})?"}

ITEM = re.compile(r"'((?:[^'\\]|\\.)*)'|([^',\[\]]+)", re.DOTALL)


class Type(NamedTuple):
    of: object
    """A key of `SQL_TYPES`, `Any`, or the `Type` of a list's items."""
    optional: bool = False

    @property
    def sql(self) -> str:
        if self.of is Any:
            return "ANY"
        return f"{self.of.sql}[]" if isinstance(self.of, Type) else SQL_TYPES[self.of]

    def convert(self, sent: object) -> object:
        """Of what came for it; a ``ValueError`` if it is not one."""
        if sent is None:
            if self.optional or self.of is Any:
                return None
            raise ValueError("it cannot be NULL")
        if self.of is Any:
            return sent
        if isinstance(self.of, Type):
            return self._list(self.of, sent)
        found = scalar_or_none(self.of, sent)
        if found is None:
            raise ValueError(f"{sent!r} is not a {self.sql}")
        return found

    def _list(self, item: Type, sent: object) -> list[object]:
        if isinstance(sent, str):
            return [
                item.convert(None if text is None else item_or_text(item.of, text)) for text in parse_printed_list(sent)
            ]
        if isinstance(sent, list):
            return [item.convert(each) for each in sent]
        raise ValueError(f"{sent!r} is not a {self.sql}")


def scalar_or_none(of: object, sent: object) -> object:
    """``None`` if ``sent`` is not one."""
    if of in (bool, str):
        return sent if type(sent) is of else None
    if of in (int, float):
        if isinstance(sent, bool) or not isinstance(sent, (int, float)):
            return None
        if of is float:
            return float(sent)
        # A DECIMAL comes as a float, whole or not.
        return int(sent) if sent % 1 == 0 and -(2**63) <= sent < 2**63 else None
    if not isinstance(sent, str):
        return None
    try:
        if of is UUID:
            return UUID(sent)
        return of.fromisoformat(sent) if re.fullmatch(FORMS[of], sent) else None  # type: ignore[attr-defined, index]
    except ValueError:
        return None


def item_or_text(of: object, text: str) -> object:
    """An item of a printed list as it would have come on its own; the text, if it is none."""
    try:
        if of is bool:
            return {"true": True, "false": False}.get(text, text)
        return of(text) if of in (int, float) else text
    except ValueError:
        return text


def parse_printed_list(printed: str) -> list[str | None]:
    """Those of a list as DuckDB prints it, ``[a, 'b c', NULL]``: ``'`` and ``\\`` are escaped within quotes."""
    wrong = ValueError(f"{printed!r} is not a list")
    if not (printed.startswith("[") and printed.endswith("]")):
        raise wrong
    items: list[str | None] = []
    at, end = 1, len(printed) - 1
    while at < end:
        if items:
            if not printed.startswith(", ", at):
                raise wrong
            at += 2
        found = ITEM.match(printed, at, end)
        if found is None:
            raise wrong
        quoted, bare = found.groups()
        items.append(
            re.sub(r"\\(.)", r"\1", quoted, flags=re.DOTALL) if bare is None else None if bare == "NULL" else bare
        )
        at = found.end()
    return items


def type_of_annotation(annotation: object) -> Type | None:
    origin, args = typing.get_origin(annotation), typing.get_args(annotation)
    if origin is Annotated:
        return type_of_annotation(args[0])
    if origin in (Union, types.UnionType):
        some = [arg for arg in args if arg is not types.NoneType]
        inner = type_of_annotation(some[0]) if len(some) == 1 else None
        return None if inner is None else inner._replace(optional=True)
    if origin is list:
        item = type_of_annotation(args[0])
        return Type(item) if item is not None and item.of in SQL_TYPES else None
    return Type(annotation) if annotation is Any or annotation in SQL_TYPES else None


def sql_literal(value: Any) -> str:
    """As `duckdb_functions()` spells a parameter default."""
    if hasattr(value, "__array_interface__"):
        given, value = value, value.tolist()
        # numpy makes a number of a time finer than Python's.
        if given.dtype.kind in "mM" and not isinstance(value, (date, list)):
            raise ValueError(f"{given!r} has no SQL literal")
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float) and not math.isfinite(value):
        return f"'{value}'::DOUBLE"
    # Not its own `repr`, which an enum has another of.
    if isinstance(value, int):
        return int.__repr__(value)
    if isinstance(value, float):
        return float.__repr__(value)
    if isinstance(value, Decimal) and value.is_finite():
        return f"{value:f}"
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    if isinstance(value, datetime) and value.tzinfo is None:
        return f"TIMESTAMP '{value}'"
    if isinstance(value, date) and not isinstance(value, datetime):
        return f"DATE '{value}'"
    if isinstance(value, time) and value.tzinfo is None:
        return f"TIME '{value}'"
    if isinstance(value, UUID):
        return f"'{value}'::UUID"
    if isinstance(value, (list, tuple)):
        return f"[{', '.join(map(sql_literal, value))}]"
    raise ValueError(f"{value!r} has no SQL literal")


class Parameters:
    """Those of ``fn``, by their annotations."""

    def __init__(self, name: str, fn: Callable[..., object]) -> None:
        self._name = name
        self._types: dict[str, Type] = {}
        self.listed: list[tuple[str, str, str | None]] = []
        """Each one's name, SQL type, and default as SQL."""
        for param in inspect.signature(fn, eval_str=True).parameters.values():
            if param.annotation is inspect.Parameter.empty:
                raise ValueError(f"{name}: parameter {param.name!r} has no type annotation")
            of = type_of_annotation(param.annotation)
            if of is None:
                names = ", ".join(t.__name__ for t in SQL_TYPES)
                raise ValueError(
                    f"{name}: parameter {param.name!r} is {param.annotation!r}; expected one of {names}, a list of one, "
                    "any of those or None, or Any"
                )
            default = None
            if param.default is not inspect.Parameter.empty:
                default = sql_literal(param.default)
                of = of._replace(optional=of.optional or param.default is None)
            self._types[param.name] = of
            self.listed.append((param.name, of.sql, default))

    def sql(self, given: dict[str, object]) -> str:
        """The arguments of a call. Optional ones are named, so any may be left out."""
        if unknown := [name for name in given if name not in self._types]:
            raise TypeError(f"{self._name} has no parameter {unknown[0]!r}: it has {list(self._types)}")
        arguments = []
        for name, _, default in self.listed:
            if name in given:
                quoted = name.replace('"', '""')
                arguments.append(("" if default is None else f'"{quoted}" := ') + sql_literal(given[name]))
            elif default is None:
                raise TypeError(f"{self._name} needs an argument for {name!r}")
        return ", ".join(arguments)

    def convert(self, sent: dict[str, object]) -> dict[str, object]:
        values = {}
        for name, value in sent.items():
            try:
                values[name] = self._types[name].convert(value)
            except ValueError as exc:
                raise ValueError(f"{self._name}: {name}: {exc}") from None
        return values
