"""
For jobs that read or write a large part of the BEDbase database.

The database is small and serves bedbase.org at the same time. A bulk job goes
through its work with ``gentle_batches``, or calls ``wait_until_calm`` between
its own batches.
"""

import logging
import os
import time
from collections.abc import Callable, Iterable, Iterator

import httpx

from bbconf.const import PKG_NAME

_LOGGER = logging.getLogger(PKG_NAME)

STATEMENT_LIMIT = "60s"
BATCH_ROWS = 500
BATCH_CHARS = 2_000_000

# The data of one file page. Before both crashes of 2026-12-24 it took over 7 s,
# more than 10 minutes ahead. /v1/ready reads no data and was fast to the end.
CHECK_URL = (
    "https://api.bedbase.org/v1/bed/0001580f422e37764d2769437204a42e/metadata?full=true"
)
SLOW_SECONDS = 3  # normal is under 0.4
RETRY_SECONDS = 30
GIVE_UP_SECONDS = 600


class DatabaseBusy(RuntimeError):
    """The API stayed slow. ``last`` is the last item that is finished."""

    def __init__(self, problem: str, last: str | None = None):
        super().__init__(
            f"Stopped: for {GIVE_UP_SECONDS // 60} minutes the BEDbase API "
            f"{problem}. Every finished batch is saved, and nothing is half saved."
        )
        self.last = last


def limit_statements() -> None:
    """
    Give every database session of this process a time limit per statement.

    A job that needs more asks for it: PGOPTIONS='-c statement_timeout=10min'.
    """
    asked = os.environ.get("PGOPTIONS", "")
    if "statement_timeout" not in asked:
        limit = f"-c statement_timeout={STATEMENT_LIMIT}"
        os.environ["PGOPTIONS"] = f"{asked} {limit}".strip()


def strain() -> str | None:
    """What is wrong with the API right now, or None."""
    started = time.monotonic()
    try:
        response = httpx.get(CHECK_URL, timeout=SLOW_SECONDS)
    except httpx.HTTPError as err:
        return f"did not answer ({type(err).__name__})"
    seconds = time.monotonic() - started
    if response.status_code != 200:
        return f"answered {response.status_code}"
    return f"took {seconds:.1f} s to answer" if seconds > SLOW_SECONDS else None


def wait_until_calm(last: str | None = None) -> None:
    """Return when the API answers quickly. Raise DatabaseBusy if it does not."""
    started = time.monotonic()
    while problem := strain():
        if time.monotonic() - started >= GIVE_UP_SECONDS:
            raise DatabaseBusy(problem, last)
        _LOGGER.warning(f"Waiting, because the BEDbase API {problem}")
        time.sleep(RETRY_SECONDS)


def gentle_batches(
    items: Iterable[str],
    chars: Callable[[str], int] = lambda item: 0,
    rows: int = BATCH_ROWS,
) -> Iterator[list[str]]:
    """
    Yield the items in batches of at most ``rows`` items and BATCH_CHARS characters.

    Before each batch it waits until the API is calm. After each batch it pauses
    for as long as the batch took, so the website gets half of the time.
    """
    last = None
    for batch in _split(items, chars, rows):
        wait_until_calm(last)
        started = time.monotonic()
        yield batch
        last = batch[-1]
        time.sleep(time.monotonic() - started)


def _split(items, chars, rows) -> Iterator[list[str]]:
    batch, total = [], 0
    for item in items:
        size = chars(item)
        if batch and (len(batch) >= rows or total + size > BATCH_CHARS):
            yield batch
            batch, total = [], 0
        batch.append(item)
        total += size
    if batch:
        yield batch
