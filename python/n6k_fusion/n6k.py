import logging
import threading
import time
import weakref

from n6k_fusion import _core
from n6k_fusion.grants import Grants
from n6k_fusion.provider import Provider, warn

_log = logging.getLogger(__name__)


class ConnectN6k:
    """A remote n6k server: ``url`` is ``n6k://host:port/path``, or ``n6ks://`` for TLS. ``provider`` gives what it serves,
    for a ``Server`` to ``add``.

    ``token`` is what this server says it is there, as a client's ``TOKEN`` is. All clients are the same to the remote:
    what each may do is for the grants of ``provider``, which can only narrow those the remote has for the token."""

    def __init__(self, url: str, *, token: str = "") -> None:
        self._core = _core.Remote(url, token)
        _log.debug("remote %d: %s", self._core.id, url)
        self._providers: weakref.WeakSet[N6k] = weakref.WeakSet()
        self._lock = threading.Lock()
        self._listening = False
        weakref.finalize(self, _let_go, self._core)

    def provider(self, catalog: str, *, grants: Grants) -> Provider:
        """What the remote serves as ``catalog``. Connects once it is added to a server, on a thread. A table or RPC that cannot be served is logged, and not served.

        Changes to it are taken up as the remote tells of them, and attached clients are told: a table that is gone, or
        that its grant no longer fits, is logged and not served until it is whole again. So are all of them while the
        remote does not serve the catalog."""
        provider = N6k(self, catalog, grants)
        with self._lock:
            self._providers.add(provider)
        return provider

    def _open(self, catalog: str) -> _core.Database:
        _log.debug("remote %d: opening %s", self._core.id, catalog)
        database, problems = self._core.open(catalog)
        for of, why in problems:
            _log.warning("%s: not serving %s: %s", catalog, of, why)
        with self._lock:
            if not self._listening:
                self._listening = True
                threading.Thread(
                    target=_listen,
                    args=(self._core, weakref.ref(self)),
                    name=f"n6k-listen-{self._core.id}",
                    daemon=True,
                ).start()
        return database

    def _changed(self, catalog: str) -> None:
        with self._lock:
            providers = [provider for provider in self._providers if provider._catalog == catalog]
        _log.debug("remote %d: %s changed, for %d providers", self._core.id, catalog, len(providers))
        for provider in providers:
            try:
                provider.sync()
            except Exception:
                _log.exception("%s: refused to clients, because it could not be brought up to date", catalog)


def _let_go(core: _core.Remote) -> None:
    _log.debug("remote %d: collected", core.id)
    core.close()


def _listen(core: _core.Remote, of: weakref.ref[ConnectN6k]) -> None:
    _log.debug("remote %d: waiting for changes", core.id)
    while (catalog := core.next_change()) is not None:
        if (remote := of()) is None:
            _log.debug("remote %d: %s changed, for no one", core.id, catalog)
            return
        remote._changed(catalog)
        del remote
        _log.debug("remote %d: waiting for changes", core.id)
    _log.debug("remote %d: no more changes", core.id)


class N6k(Provider):
    """What ``ConnectN6k.provider`` gives."""

    def __init__(self, remote: ConnectN6k, catalog: str, grants: Grants) -> None:
        super().__init__(grants)
        self._remote = remote
        self._catalog = catalog
        self._syncing = threading.Lock()

    def _open(self) -> _core.Database:
        return self._remote._open(self._catalog)

    def sync(self) -> None:
        """Takes up changes at once, wherever it is served, as happens by itself soon after. If that fails it raises, and
        clients are refused with the reason until a later one succeeds. Blocks: from async code, use
        ``asyncio.to_thread``."""
        began = time.monotonic()

        def at(step: str) -> None:
            _log.debug(
                "remote %d: sync of %s: %s (%.3fs)",
                self._remote._core.id,
                self._catalog,
                step,
                time.monotonic() - began,
            )

        at("waits for servers that open it")
        with self._settled():
            pass
        at("waits for another sync")
        with self._syncing:
            if (before := self._last()) is None:
                at("not served")
                return
            at("asks the remote")
            try:
                # The remote may take its time, and a host's event loop may wait for the lock.
                database, gone = before.reopened()
                at("waits for the provider's lock")
                with self._lock:
                    at("replaces what is served")
                    changes = self._replace(database)
                    self._failure = None
            except Exception as exc:
                at("failed")
                self.fail(exc)
                raise
            warn(changes, gone)
            at("done")
