"""A cooperative, process-safe lock for a local repository, including Windows."""
from contextlib import contextmanager
from pathlib import Path
import os
import threading

_local = threading.local()

@contextmanager
def repository_lock(root):
    root = Path(root).resolve()
    key = (os.getpid(), str(root))
    held = getattr(_local, "held", None)
    if held is None:
        held = _local.held = set()
    if key in held:
        yield
        return
    path = root / "checkpoints" / ".jyosthna_pipeline.lock"
    path.parent.mkdir(parents=True, exist_ok=True)
    # Do not unlink the file: a different process may already have it open.
    with path.open("a+b") as handle:
        handle.seek(0, os.SEEK_END)
        if handle.tell() == 0:
            handle.write(b"\0")
            handle.flush()
        handle.seek(0)
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            raise RuntimeError("MetroMart pipeline is already running for this root; retry after it completes") from exc
        held.add(key)
        try:
            yield
        finally:
            held.remove(key)
            handle.seek(0)
            if os.name == "nt":
                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
