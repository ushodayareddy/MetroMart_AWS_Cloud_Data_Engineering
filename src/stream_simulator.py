"""Replay the supplied NDJSON event feed in arrival order; no synthetic replacement."""
from pathlib import Path
from time import sleep

def replay(path, delay_seconds=0, start_line=0):
    if delay_seconds < 0:
        raise ValueError("delay must be nonnegative")
    with Path(path).open("rb") as handle:
        for number, line in enumerate(handle, 1):
            if number <= start_line:
                continue
            if delay_seconds:
                sleep(delay_seconds)
            yield number, line
