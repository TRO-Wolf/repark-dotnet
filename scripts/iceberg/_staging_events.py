"""Linux directory creation events for the disposable REST staging observer."""

from __future__ import annotations

import ctypes
import errno
import os
import struct
from collections.abc import Callable, Iterator
from pathlib import Path

# linux/inotify.h and linux/fanotify.h share the following mask bits.
_CREATE = 0x100
_OVERFLOW = 0x4000
_DIRECTORY = 0x40000000
_INOTIFY = struct.Struct("=iIII")
_FAN_METADATA = struct.Struct("=IBxHQii")
_FAN_INFO = struct.Struct("=BxH8xI4x")  # info header, fsid, handle_bytes, handle_type
_FAN_DFID_NAME = 2
_FAN_FID = 1
_FAN_REPORT_DFID_NAME_TARGET = 0x1E00
_FAN_EVENT_ON_CHILD = 0x08000000
_FAN_CLOEXEC = 1
_FAN_NONBLOCK = 2
_FAN_MARK_ADD = 1
_AT_FDCWD = -100


def _inotify(root: Path) -> int:
    libc = ctypes.CDLL(None, use_errno=True)
    libc.inotify_init1.argtypes = [ctypes.c_int]
    libc.inotify_add_watch.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_uint32]
    fd = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
    if fd < 0:
        raise OSError(ctypes.get_errno(), "Cannot observe native staging")
    if libc.inotify_add_watch(fd, os.fsencode(root), _CREATE) < 0:
        error = ctypes.get_errno()
        os.close(fd)
        raise OSError(error, "Cannot watch native staging directory")
    return fd


def _fanotify(root: Path) -> int:
    # Name-only events may coalesce if a workspace is deleted and recreated.
    # Request the target handle too, even though we never open it.
    libc = ctypes.CDLL(None, use_errno=True)
    libc.fanotify_init.argtypes = [ctypes.c_uint, ctypes.c_uint]
    libc.fanotify_mark.argtypes = [ctypes.c_int, ctypes.c_uint, ctypes.c_uint64, ctypes.c_int, ctypes.c_char_p]
    fd = libc.fanotify_init(_FAN_REPORT_DFID_NAME_TARGET | _FAN_NONBLOCK | _FAN_CLOEXEC, os.O_RDONLY | os.O_CLOEXEC)
    if fd < 0:
        raise OSError(ctypes.get_errno(), "Cannot observe native staging with fanotify")
    mask = _CREATE | _DIRECTORY | _FAN_EVENT_ON_CHILD
    if libc.fanotify_mark(fd, _FAN_MARK_ADD, mask, _AT_FDCWD, os.fsencode(root)) < 0:
        error = ctypes.get_errno()
        os.close(fd)
        raise OSError(error, "Cannot mark native staging directory with fanotify")
    return fd


def _inotify_names(events: bytes) -> Iterator[bytes]:
    offset = 0
    while offset < len(events):
        _, mask, _, length = _INOTIFY.unpack_from(events, offset)
        offset += _INOTIFY.size
        if mask & _OVERFLOW:
            raise RuntimeError("Native staging observation overflowed")
        if offset + length > len(events):
            raise RuntimeError("Truncated inotify event")
        if mask & _CREATE and mask & _DIRECTORY:
            yield events[offset : offset + length].rstrip(b"\0")
        offset += length


def _fanotify_name(info: bytes) -> bytes:
    offset = 0
    name = None
    target = False
    while offset < len(info):
        kind, size, handle_size = _FAN_INFO.unpack_from(info, offset)
        end = offset + size
        start = offset + _FAN_INFO.size + handle_size
        if not handle_size or start > end or end > len(info):
            raise RuntimeError("Invalid fanotify file handle")
        if kind == _FAN_DFID_NAME:
            name, terminator, _ = info[start:end].partition(b"\0")
            if not name or not terminator:
                raise RuntimeError("Invalid fanotify directory name")
        elif kind == _FAN_FID:
            target = True
        offset = end
    if name is None or not target:
        raise RuntimeError("Missing fanotify staging identity")
    return name


def _fanotify_names(events: bytes) -> Iterator[bytes]:
    offset = 0
    while offset < len(events):
        length, version, header, mask, _, _ = _FAN_METADATA.unpack_from(events, offset)
        if mask & _OVERFLOW:
            raise RuntimeError("Native staging observation overflowed")
        end = offset + length
        if version != 3 or not _FAN_METADATA.size <= header <= length or end > len(events):
            raise RuntimeError("Invalid fanotify event")
        if mask & _CREATE and mask & _DIRECTORY:
            yield _fanotify_name(events[offset + header : end])
        offset = end


def watch_staging(root: Path) -> tuple[int, Callable[[bytes], Iterator[bytes]]]:
    try:
        return _inotify(root), _inotify_names
    except OSError as exc:
        if exc.errno not in (errno.EMFILE, errno.ENOSPC):
            raise
        return _fanotify(root), _fanotify_names
