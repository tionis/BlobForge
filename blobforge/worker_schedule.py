"""Local-time run windows for conversion workers."""

from __future__ import annotations

from datetime import datetime
from typing import Callable, Optional

DAY = 24 * 3600


class WorkerSchedule:
    """Local-time run window policy.

    Windows are seconds from local midnight. A window whose end is earlier
    than its start crosses midnight (22:00-06:00); equal ends mean all day.
    With ``abort_running``, a job still running when every window has closed
    is cancelled and its lease released; otherwise it finishes.
    """

    def __init__(
        self,
        windows: list[tuple[int, int]],
        abort_running: bool = False,
        now_fn: Optional[Callable[[], datetime]] = None,
    ):
        if not windows:
            raise ValueError("At least one run window is required.")
        self.windows = windows
        self.abort_running = abort_running
        self._now_fn = now_fn

    @classmethod
    def from_specs(cls, specs: list[str], abort_running: bool = False, now_fn=None):
        """Parse one or more comma-separated HH:MM-HH:MM window specs."""
        windows: list[tuple[int, int]] = []
        for spec in specs:
            for part in spec.split(","):
                part = part.strip()
                if not part:
                    continue
                if "-" not in part:
                    raise ValueError(f"Invalid run window '{part}'. Expected HH:MM-HH:MM.")
                start_raw, end_raw = part.split("-", 1)
                windows.append((cls._parse_time(start_raw), cls._parse_time(end_raw)))
        return cls(windows, abort_running=abort_running, now_fn=now_fn)

    @staticmethod
    def _parse_time(value: str) -> int:
        parts = value.strip().split(":")
        if len(parts) != 2:
            raise ValueError(f"Invalid time '{value}'. Expected HH:MM.")
        try:
            hour, minute = int(parts[0]), int(parts[1])
        except ValueError as exc:
            raise ValueError(f"Invalid time '{value}'. Expected HH:MM.") from exc
        if not (0 <= hour <= 23 and 0 <= minute <= 59):
            raise ValueError(f"Invalid time '{value}'. Expected HH:MM in 24-hour local time.")
        return hour * 3600 + minute * 60

    def _now(self) -> datetime:
        return self._now_fn() if self._now_fn else datetime.now().astimezone()

    @staticmethod
    def _second_of_day(at: datetime) -> float:
        return at.hour * 3600 + at.minute * 60 + at.second + at.microsecond / 1_000_000

    @staticmethod
    def _contains(second: float, start: int, end: int) -> bool:
        if start == end:
            return True
        if start < end:
            return start <= second < end
        return second >= start or second < end

    def is_allowed(self, at: Optional[datetime] = None) -> bool:
        second = self._second_of_day(at or self._now())
        return any(self._contains(second, start, end) for start, end in self.windows)

    def seconds_until_next_allowed(self, at: Optional[datetime] = None) -> float:
        """Seconds until a window opens; 0 when already inside one."""
        current = at or self._now()
        if self.is_allowed(current):
            return 0.0
        second = self._second_of_day(current)
        return min((start - second) % DAY for start, _ in self.windows)

    def describe(self) -> str:
        def fmt(value: int) -> str:
            hour, rest = divmod(value, 3600)
            return f"{hour:02d}:{rest // 60:02d}"

        parts = ", ".join(f"{fmt(start)}-{fmt(end)}" for start, end in self.windows)
        return parts + (" (abort active jobs outside window)" if self.abort_running else "")
