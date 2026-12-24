"""A cancellable scope: the part of Go's context.Context that a worker needs."""

import threading
from collections.abc import Callable


class Cancelled(Exception):
    """The work was stopped from outside, so its result is not wanted."""


class Scope:
    """Says whether some work should stop. Cancelling a scope cancels those
    made under it. Safe to use from several threads, but not from a signal
    handler, which may interrupt a thread that holds the lock."""

    def __init__(self, parent: "Scope | None" = None):
        self._mu = threading.Lock()
        self._event = threading.Event()
        self._calls: dict[object, Callable[[], object]] = {}
        self.cause: BaseException | None = None
        self._detach = parent.on_cancel(lambda: self.cancel(parent.cause)) if parent else None

    def cancel(self, cause: BaseException | None = None) -> None:
        """Cancels the scope, with why, unless it is cancelled already."""
        with self._mu:
            if self._event.is_set():
                return
            self.cause = cause
            self._event.set()
            calls, self._calls = list(self._calls.values()), {}
        for call in calls:
            call()

    @property
    def cancelled(self) -> bool:
        return self._event.is_set()

    def check(self) -> None:
        """Raises Cancelled if the scope is cancelled."""
        if self._event.is_set():
            raise Cancelled(str(self.cause or "cancelled"))

    def wait(self, timeout: float | None = None) -> bool:
        """Waits up to timeout seconds, and reports whether it was cancelled."""
        return self._event.wait(timeout)

    def on_cancel(self, call: Callable[[], object]) -> Callable[[], None]:
        """Has call run once the scope is cancelled, or now if it is already.
        Returns a function that takes it back."""
        token = object()
        with self._mu:
            if not self._event.is_set():
                self._calls[token] = call
                return lambda: self._calls.pop(token, None) and None
        call()
        return lambda: None

    def close(self) -> None:
        """Detaches the scope from its parent, which otherwise refers to it for
        as long as the parent lives."""
        if self._detach is not None:
            self._detach()
