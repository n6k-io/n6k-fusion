from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:

    class Rows:
        """Rows a client wrote. ``pa.table(rows)`` and ``pl.DataFrame(rows)`` read them too, as often as you like."""

        def __len__(self) -> int: ...

        def to_pylist(self) -> list[dict[str, Any]]: ...

        def to_pydict(self) -> dict[str, list[Any]]: ...

        def to_numpy(self) -> dict[str, Any]:
            """Read-only arrays by column; one with nulls is a masked array. A timestamp with a timezone is in UTC.
            Needs numpy."""

        def __arrow_c_stream__(self, requested_schema: object = None) -> object: ...

else:
    from n6k_fusion._core import Rows

__all__ = ["Rows"]
