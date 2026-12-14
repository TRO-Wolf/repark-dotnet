"""Exercise staging evidence independently of the host's available event queues."""

from __future__ import annotations

import errno
import os
import struct
from pathlib import Path
from unittest.mock import patch

import _staging_events as events
import pytest
from recovery_observers import StagingObserver

_CREATE_DIR = 0x40000100
_OVERFLOW = 0x4000
_NAME = b"iceberg-publication-x"


def _info(kind: int, name: bytes = b"") -> bytes:
    # A synthetic four-byte file handle followed by a padded directory entry name.
    payload = struct.pack("=IIIIi", 1, 2, 4, 1, 42) + name
    payload += bytes(-len(payload) % 4)
    return struct.pack("=BxH", kind, len(payload) + 4) + payload


def _event(info: bytes, mask: int = _CREATE_DIR) -> bytes:
    return struct.pack("=IBxHQii", len(info) + 24, 3, 24, mask, -1, 1) + info


@pytest.mark.parametrize("limit", [errno.EMFILE, errno.ENOSPC])
def test_exhausted_inotify_uses_target_and_parent_records_in_either_order(tmp_path: Path, limit: int) -> None:
    read, write = os.pipe2(os.O_NONBLOCK | os.O_CLOEXEC)
    target = _info(1)
    parent = _info(2, _NAME + b"\0")
    try:
        with (
            patch.object(events, "_inotify", side_effect=OSError(limit, "queue exhausted")),
            patch.object(events, "_fanotify", return_value=read) as fallback,
            StagingObserver(tmp_path / "staging") as observer,
        ):
            fallback.assert_called_once_with(observer.root)
            os.write(write, _event(parent + target) + _event(parent + target, 0x100))
            os.write(write, _event(target + _info(2, b"unrelated\0")) + _event(target + parent))
            assert observer.attempts == 2
            assert observer.attempts == 2
    finally:
        os.close(write)
    with pytest.raises(OSError) as closed:
        os.fstat(read)
    assert closed.value.errno == errno.EBADF


def test_watch_errors_do_not_bypass_staging_observation(tmp_path: Path) -> None:
    with (
        patch.object(events, "_inotify", side_effect=PermissionError(errno.EACCES, "denied")),
        patch.object(events, "_fanotify") as fallback,
        pytest.raises(PermissionError),
    ):
        events.watch_staging(tmp_path)
    fallback.assert_not_called()
    with (
        patch.object(events, "_inotify", side_effect=OSError(errno.EMFILE, "queue exhausted")),
        patch.object(events, "_fanotify", side_effect=OSError(errno.EINVAL, "unsupported")),
        pytest.raises(OSError, match="unsupported"),
    ):
        events.watch_staging(tmp_path)


def test_lost_or_incomplete_events_fail_qualification() -> None:
    parent = _info(2, _NAME + b"\0")
    target = _info(1)
    for data in (
        _event(b"", _OVERFLOW),
        _event(parent),
        _event(target),
        _event(parent + target)[:-1],
        _event(_info(2, b"abcd") + target),
        _event(bytes(24)),
    ):
        with pytest.raises(RuntimeError):
            list(events._fanotify_names(data))
    with pytest.raises(RuntimeError, match="overflowed"):
        list(events._inotify_names(struct.pack("=iIII", -1, _OVERFLOW, 0, 0)))


def test_inotify_filters_directory_creations_and_rejects_truncated_names() -> None:
    name = _NAME + b"\0"
    directory = struct.pack("=iIII", 1, _CREATE_DIR, 0, len(name)) + name
    regular = struct.pack("=iIII", 1, 0x100, 0, len(name)) + name
    assert list(events._inotify_names(regular + directory)) == [_NAME]
    with pytest.raises(RuntimeError, match="Truncated"):
        list(events._inotify_names(directory[:-1]))
