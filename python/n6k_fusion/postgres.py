from n6k_fusion.database import Database, Grants


class Postgres(Database):
    """A Postgres database, read and written by clients as ``grants`` allow. Only the tables in ``grants`` are opened, so nothing
    else in it is reachable; a grant's filter limits the rows a verb reaches, and ``include`` the clients, as for
    ``Database``.
    Connects when added to a server. Each client transaction that reads or
    writes it has a connection of its own; a read outside one uses a shared pool."""

    def __init__(
        self,
        *,
        host: str,
        database: str,
        grants: Grants,
        user: str = "postgres",
        password: str = "",
        port: int = 5432,
        sslmode: str = "verify-full",
        include: str | None = None,
    ) -> None:
        super().__init__(grants=grants, include=include)
        self._params = {"host": host, "port": str(port), "user": user, "db": database, "sslmode": sslmode}
        if password:
            self._params["pass"] = password
