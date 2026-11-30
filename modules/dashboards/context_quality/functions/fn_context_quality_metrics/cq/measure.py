"""What a call used of memory and disk, for its output.

A change meant to use less memory or disk can only be checked on a project, against the limits of its functions, which
are not written anywhere a call can read except in the container. A call that succeeds leaves no log, so these go in
the call's output (the task's output in the workflow's run history).
"""

import os
import resource
import shutil
import sys

MB = 1024 * 1024
# Where a container says how much memory it may use: cgroup v2, then v1. An unlimited one says `max`, or a huge number.
_LIMIT_FILES = ("/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes")
_NO_LIMIT = 2**50


def peak_memory_mb() -> float:
    """The most memory the process has held since it started. A warm container runs calls in one process, so a call
    can show the peak of one before it."""
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss  # kilobytes on Linux, bytes on macOS
    return round(peak / (MB if sys.platform == "darwin" else 1024), 1)


def memory_limit_mb(files: tuple[str, ...] | list[str] = _LIMIT_FILES) -> float | None:
    """The memory the container may use, or None where it says none or cannot be read."""
    for path in files:
        try:
            with open(path, encoding="utf-8") as handle:
                text = handle.read().strip()
        except OSError:
            continue
        try:
            limit = int(text)
        except ValueError:
            return None
        return None if limit >= _NO_LIMIT else round(limit / MB, 1)
    return None


def disk_mb(path: str) -> dict[str, float]:
    """The size of the disk `path` is on, and what is free of it."""
    usage = shutil.disk_usage(path)
    return {"totalMb": round(usage.total / MB, 1), "freeMb": round(usage.free / MB, 1)}


def folder_bytes(folder: str) -> int:
    """The bytes the files directly in `folder` take."""
    with os.scandir(folder) as entries:
        return sum(entry.stat().st_size for entry in entries if entry.is_file())


def resources() -> dict[str, float | None]:
    return {"peakMemoryMb": peak_memory_mb(), "memoryLimitMb": memory_limit_mb()}
