import logging
import threading
import time
import weakref

from n6k_fusion import _core
from n6k_fusion._backend import Backend
from n6k_fusion.grants import Grants
from n6k_fusion.provider import Provider

_log = logging.getLogger(__name__)


class N6kRemote:
    """A remote n6k server: ``url`` is ``n6k://host:port/path``, or ``n6ks://`` for TLS. ``provider`` gives what it serves,
    for a ``Server`` to ``add``.

    ``token`` is what this server says it is there, as a client's ``TOKEN`` is. All clients are the same to the remote:
    what each may do is for the grants of ``provider``, which can only narrow those the remote has for the token."""

    def __init__(self, url: str, *, token: str = "") -> None:
        self._core = _core.Remote(url, token)
        _log.debug("remote %d: %s", self._core.id, url)
        self._backends: weakref.WeakSet[_N6kBackend] = weakref.WeakSet()
        self._lock = threading.Lock()
        self._listening = False
        weakref.finalize(self, _close_remote, self._core)

    def provider(self, catalog: str, *, grants: Grants) -> Provider:
        """What the remote serves as ``catalog``. Connects once it is added to a server, on a thread. A table or RPC that cannot be served is logged, and not served.

        Changes to it are taken up as the remote tells of them, and attached clients are told: a table that is gone, or
        that its grant no longer fits, is logged and not served until it is whole again. So are all of them while the
        remote does not serve the catalog."""
        backend = _N6kBackend(self, catalog, grants)
        with self._lock:
            self._backends.add(backend)
        return N6k(backend)

    def _open(self, catalog: str) -> _core.Database:
        _log.debug("remote %d: opening %s", self._core.id, catalog)
        database, problems = self._core.open(catalog)
        for of, why in problems:
            _log.warning("%s: not serving %s: %s", catalog, of, why)
        return database

    def _start_listener(self) -> None:
        with self._lock:
            if self._listening:
                return
            self._listening = True
        threading.Thread(
            target=_listen,
            args=(self._core, weakref.ref(self)),
            name=f"n6k-listen-{self._core.id}",
            daemon=True,
        ).start()

    def _sync_providers_of(self, catalog: str) -> None:
        with self._lock:
            backends = [backend for backend in self._backends if backend.catalog == catalog]
        _log.debug("remote %d: %s changed, for %d providers", self._core.id, catalog, len(backends))
        for backend in backends:
            try:
                backend.sync()
            except Exception:
                _log.exception("%s: refused to clients, because it could not be brought up to date", catalog)


def _close_remote(core: _core.Remote) -> None:
    _log.debug("remote %d: collected", core.id)
    core.close()


def _listen(core: _core.Remote, of: weakref.ref[N6kRemote]) -> None:
    _log.debug("remote %d: waiting for changes", core.id)
    while (catalog := core.next_change()) is not None:
        if (remote := of()) is None:
            _log.debug("remote %d: %s changed, for no one", core.id, catalog)
            return
        remote._sync_providers_of(catalog)
        del remote
        _log.debug("remote %d: waiting for changes", core.id)
    _log.debug("remote %d: no more changes", core.id)


class _N6kBackend(Backend):
    def __init__(self, remote: N6kRemote, catalog: str, grants: Grants) -> None:
        super().__init__(grants)
        self.remote = remote
        self.catalog = catalog
        self.syncing = threading.Lock()

    def open(self) -> _core.Database:
        database = self.remote._open(self.catalog)
        self.remote._start_listener()
        return database

    def sync(self) -> None:
        began = time.monotonic()

        def at(step: str) -> None:
            _log.debug(
                "remote %d: sync of %s: %s (%.3fs)",
                self.remote._core.id,
                self.catalog,
                step,
                time.monotonic() - began,
            )

        at("waits for servers that open it")
        with self.locked_after_opening():
            pass
        at("waits for another sync")
        with self.syncing:
            if (before := self.provided.database()) is None:
                at("not served")
                return
            at("asks the remote")
            try:
                # The remote may take its time, and a host's event loop may wait for the lock.
                database, gone = before.reopened()
                at("waits for the provider's lock")
                with self.lock:
                    at("replaces what is served")
                    self.replace(database, gone)
            except Exception as exc:
                at("failed")
                self.fail(exc)
                raise
            at("done")


class N6k(Provider):
    """What ``N6kRemote.provider`` gives."""

    def sync(self) -> None:
        """Takes up changes at once, wherever it is served, as happens by itself soon after. If that fails it raises, and
        clients are refused with the reason until a later one succeeds. Blocks: from async code, use
        ``asyncio.to_thread``."""
        self._backend.sync()
