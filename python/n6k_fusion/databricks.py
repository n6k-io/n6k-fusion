from collections.abc import Sequence
from urllib.parse import urlsplit

from n6k_fusion import _core
from n6k_fusion._backend import Backend, Checked
from n6k_fusion.grants import Grants
from n6k_fusion.limiter import Limiter
from n6k_fusion.provider import Provider


class _DatabricksBackend(Backend):
    def __init__(self, grants: Grants, workspace: _core.Workspace, catalog: str) -> None:
        super().__init__(grants)
        self.workspace = workspace
        self.catalog = catalog

    def open(self) -> _core.Provider:
        return self.limited(self.workspace.open(self.catalog))

    def check(self) -> Checked:
        checked: Checked = self.workspace.check()
        return checked


def _url(host: str) -> str:
    url = f"https://{host}"
    if not host or urlsplit(url).hostname != host.lower():
        raise ValueError(f"host is a hostname alone, such as dbc-a1b2c3d4-e5f6.cloud.databricks.com, not {host!r}")
    return url


class Databricks:
    """A Databricks workspace, only read, by its SQL warehouse ``warehouse`` (an id). ``provider`` gives one of its
    catalogs, for a ``Server`` to ``add``.

    The login is ``token``, or ``client_id`` and ``refresh_token``, with ``client_secret`` if the app has one. Make one
    ``Databricks`` for all the catalogs of a login: a refresh token may be good for one use.

    ``block_networks`` are CIDRs not to connect to, checked on each address a host resolves to.

    ``limiter`` is for the queries on all its catalogs, and on every other provider given it: see ``Limiter``."""

    def __init__(
        self,
        *,
        host: str,
        warehouse: str,
        token: str | None = None,
        client_id: str | None = None,
        client_secret: str | None = None,
        refresh_token: str | None = None,
        block_networks: Sequence[str] = (),
        limiter: Limiter | None = None,
    ) -> None:
        self._limiter = limiter and limiter._of_databases()
        self._core = _core.Workspace(
            _url(host), warehouse, token, client_id, client_secret, refresh_token, list(block_networks)
        )

    def provider(self, catalog: str, *, grants: Grants) -> Provider:
        """Connects once it is added to a server, on a thread, and starts the warehouse if it is stopped, which may take
        minutes."""
        backend = _DatabricksBackend(grants, self._core, catalog)
        backend.limiter = self._limiter
        return Provider(backend)
