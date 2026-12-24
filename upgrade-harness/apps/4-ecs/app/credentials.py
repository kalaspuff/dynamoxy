"""Alerts about AWS credentials that cannot be renewed.

The client reports one ``credentials.renewal_failed`` per episode, with how many seconds the
credentials in hand have left, and one ``credentials.recovered`` when renewal works again. This
watch turns them into at most three pages per episode: a ``warning`` when renewal first fails, a
``critical`` once less than ``critical_left_s`` seconds are left before calls fail, and a
``resolved`` when renewal works again. Time passes without any event, so the watch is asked
``next_alert(now)`` by a timer and never by a request.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from dynamoxy import Event, EventKind

type Page = Callable[[str, str], None]
"""``page(severity, text)``: severity is ``"warning"``, ``"critical"`` or ``"resolved"``."""


@dataclass(frozen=True, slots=True)
class Alert:
    severity: str
    text: str


class CredentialWatch:
    """The state of the credentials of one client, and the alert that is due."""

    def __init__(self, *, critical_left_s: float) -> None:
        self._critical_left_s = critical_left_s
        self._failing = False
        self._source = ""
        self._error = ""
        self._expires_at: float | None = None
        self._sent: str | None = None

    @property
    def failing(self) -> bool:
        """Whether renewal failed and has not recovered since."""
        return self._failing

    def observe(self, event: Event, now: float) -> None:
        """Takes a ``credentials.*`` event; ``now`` is on the clock the watch was given."""
        if event.kind is EventKind.CREDENTIALS_RENEWAL_FAILED:
            self._failing = True
            self._source = str(event.fields.get("source", ""))
            self._error = str(event.fields.get("error", "") or event.message)
            left = _seconds(event.fields.get("expires_in_s"))
            self._expires_at = None if left is None else now + left
        elif event.kind is EventKind.CREDENTIALS_RECOVERED:
            self._failing = False
            self._expires_at = None

    def left(self, now: float) -> float | None:
        """Seconds until the credentials in hand expire, or ``None`` when they do not expire."""
        if not self._failing or self._expires_at is None:
            return None
        return self._expires_at - now

    def ended(self, now: float) -> bool:
        """Whether the credentials have expired and renewal has not recovered: calls fail."""
        left = self.left(now)
        return left is not None and left <= 0

    def next_alert(self, now: float) -> Alert | None:
        """The alert that is due now, if any. It is due until :meth:`delivered` takes it."""
        if self._failing:
            if self._sent is None:
                return Alert("warning", self._text("warning", now))
            if self._sent == "warning":
                left = self.left(now)
                if left is not None and left < self._critical_left_s:
                    return Alert("critical", self._text("critical", now))
            return None
        if self._sent is not None:
            return Alert("resolved", self._text("resolved", now))
        return None

    def delivered(self, alert: Alert) -> None:
        """Records that ``alert`` was paged, so that it is not due again."""
        self._sent = None if alert.severity == "resolved" else alert.severity

    def _text(self, severity: str, now: float) -> str:
        detail = self._error or self._source or "the credentials source"
        left = self.left(now)
        if severity == "resolved":
            return "AWS credentials of the ledger can be renewed again."
        if left is None:
            timing = "Their expiry is not known."
        elif left <= 0:
            timing = "The credentials in use have expired: DynamoDB calls fail until renewal works."
        elif severity == "critical":
            timing = f"{_duration(left)} are left before DynamoDB calls fail; payments fail after that."
        else:
            timing = f"The credentials in use expire in {_duration(left)}; payments work until then."
        if severity == "critical":
            return f"AWS credentials of the ledger still cannot be renewed: {detail}. {timing}"
        return f"AWS credentials of the ledger cannot be renewed: {detail}. {timing}"


def _seconds(value: object) -> float | None:
    if value is None:
        return None
    try:
        return float(str(value))
    except ValueError:
        return None


def _duration(seconds: float) -> str:
    if seconds < 60:
        return f"{max(0, round(seconds))} seconds"
    return f"{int(seconds // 60)} minutes"
