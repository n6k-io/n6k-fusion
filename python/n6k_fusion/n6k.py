import logging
import threading
import time
import weakref
from collections.abc import Sequence

from n6k_fusion import _core
from n6k_fusion._backend import Backend, Checked, why_of
from n6k_fusion.grants import _VERBS, Grants, specs_of
from n6k_fusion.limiter import Limiter
from n6k_fusion.provider import Provider

_log = logging.getLogger(__name__)

FIRST_WAIT_S = 1.0
LONGEST_WAIT_S = 30.0


class N6kRemote:
    """A remote n6k server: ``url`` is ``n6k://host:port/path``, or ``n6ks://`` for TLS. ``provider`` gives what it serves,
    for a ``Server`` to ``add``.

    ``token`` is what this server says it is there, as a client's ``TOKEN`` is. All clients are the same to the remote:
    what each may do is for the grants of ``provider``, which can only narrow those the remote has for the token.

    ``block_networks`` are CIDRs not to connect to, checked on each address the host resolves to.

    ``limiter`` is for the queries on all its catalogs, and on every other provider given it: see ``Limiter``.

    ``close`` lets go of its connections. Otherwise that is once it is collected."""

    def __init__(
        self, url: str, *, token: str = "", block_networks: Sequence[str] = (), limiter: Limiter | None = None
    ) -> None:
        self._limiter = limiter and limiter._of_databases()
        self._core = _core.Remote(url, token, list(block_networks))
        _log.debug("remote %d: %s", self._core.id, url)
        self._backends: weakref.WeakSet[_N6kBackend] = weakref.WeakSet()
        self._lock = threading.Lock()
        self._listening = False
        self._closed = threading.Event()
        weakref.finalize(self, _close_remote, self._core)

    def provider(self, catalog: str, *, grants: Grants) -> Provider:
        """What the remote serves as ``catalog``. Connects once it is added to a server, on a thread. One with a granted table
        or RPC that cannot be served does not open: grant nothing of that by name to leave it out of ``"*"``.

        Filters of ``insert``, ``update`` and ``delete`` are for the remote's own grants: one here does not open. An
        UPDATE, DELETE or MERGE of a table a ``select`` filter here narrows is refused.

        Changes to it are taken up as the remote tells of them, and attached clients are told. A table that is gone is
        not served. One that can no longer be served, or that its grant no longer fits, is logged, and stays listed:
        what reads it fails with that. While the remote cannot be reached, or does not serve the catalog, its tables
        stay too, what reads them fails, and it is tried again."""
        backend = _N6kBackend(self, catalog, grants)
        backend.limiter = self._limiter
        with self._lock:
            self._backends.add(backend)
        return N6k(backend)

    def close(self) -> None:
        """Closes its connections, each once what uses it has ended, and hears of no more changes. What it serves cannot be
        reached from now on: remove that from its servers, or close them, first. To close it again does nothing."""
        self._closed.set()
        self._core.close()

    def _open(self, catalog: str) -> _core.Provider:
        _log.debug("remote %d: opening %s", self._core.id, catalog)
        return self._core.open(catalog)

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
            backend.sync_until_done()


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
        self.retrying = threading.Lock()
        # Why the last sync failed.
        self.said = ""

    def open(self) -> _core.Provider:
        remote = self.remote._open(self.catalog)
        self.remote._start_listener()
        # The remote takes no row filters: its grants are applied here.
        if problems := remote.set_grants(specs_of({"*": dict.fromkeys(_VERBS, True)})):
            raise ValueError("\n".join(f"{of}: {why}" for of, why in problems))
        return self.limited(_core.Served(remote).provider())

    def check(self) -> Checked:
        checked: Checked = self.remote._core.check(self.catalog)
        return checked

    def sync_until_done(self) -> None:
        """Once, here, and if that fails on a thread, for as long as anyone has this."""
        if self.remote._closed.is_set() or self.is_synced() or not self.retrying.acquire(blocking=False):
            return
        args = (weakref.ref(self), self.remote._closed)
        threading.Thread(target=_retry, args=args, name="n6k-retry", daemon=True).start()

    def is_synced(self) -> bool:
        try:
            self.sync()
        except Exception as exc:
            if str(exc) != self.said:
                _log.error(
                    "%s: could not be brought up to date, and will be tried again: %s", self.catalog, why_of(exc)
                )
            self.said = str(exc)
            return False
        self.said = ""
        return True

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
            # The remote may take its time, and a host's event loop may wait for the lock. If it cannot be reached, or does
            # not serve it, what was served is still.
            database, gone = before.reopened()
            try:
                at("waits for the provider's lock")
                with self.locked():
                    at("replaces what is served")
                    self.replace(database, gone)
            except Exception as exc:
                at("failed")
                self.fail(exc)
                raise
            at("done")


def _retry(of: weakref.ref[_N6kBackend], closed: threading.Event) -> None:
    wait = FIRST_WAIT_S
    while not closed.wait(wait):
        wait = min(wait * 2, LONGEST_WAIT_S)
        if (backend := of()) is None:
            return
        if backend.is_synced():
            backend.retrying.release()
            return
        del backend


class N6k(Provider):
    """What ``N6kRemote.provider`` gives."""

    def sync(self) -> None:
        """Takes up changes at once, wherever it is served, as happens by itself soon after. If that fails it raises, and what
        was served still is. Blocks: from async code, use
        ``asyncio.to_thread``."""
        self._backend.sync()
