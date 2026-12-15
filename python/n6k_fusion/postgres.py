from n6k_fusion.database import Database, Grants


class Postgres(Database):
    """A Postgres database, served read-only. Only the tables in ``grants`` are opened, so nothing
    else in it is reachable; a grant's filter limits the rows a verb reaches, as for ``Database``.
    Connects when added to a server, with up to ``pool_size`` connections for reads and as many again
    for clients' transactions. A transaction that runs nothing for ``idle_transaction_timeout`` seconds
    is ended (0: never)."""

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
        pool_size: int = 10,
        idle_transaction_timeout: int = 300,
    ) -> None:
        super().__init__(grants=grants)
        if pool_size < 1 or idle_transaction_timeout < 0:
            raise ValueError("pool_size must be at least 1 and idle_transaction_timeout at least 0")
        self._limits = (pool_size, idle_transaction_timeout)
        self._params = {"host": host, "port": str(port), "user": user, "db": database, "sslmode": sslmode}
        if password:
            self._params["pass"] = password
