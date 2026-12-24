"""The brake for bulk jobs, with a made-up API."""

import os

import pytest

from bbconf import bulk

IDS = [f"{i:04}" for i in range(1203)]


def test_gentle_batches_lose_nothing_and_stay_small():
    batches = list(bulk.gentle_batches(IDS))
    assert [len(batch) for batch in batches] == [500, 500, 203]
    assert sum(batches, []) == IDS

    # 900,000 characters each, and one that is over the limit by itself
    sizes = dict.fromkeys(IDS[:6], 900_000) | {IDS[3]: 5_000_000}
    batches = list(bulk.gentle_batches(sizes, chars=sizes.get))
    assert batches == [IDS[:2], IDS[2:3], IDS[3:4], IDS[4:6]]


def test_a_stopped_job_knows_the_last_finished_item(monkeypatch):
    monkeypatch.setattr(bulk, "GIVE_UP_SECONDS", 0)
    answers = iter([None, None, "took 9.5 s to answer"])
    monkeypatch.setattr(bulk, "strain", lambda: next(answers))
    done = []
    with pytest.raises(bulk.DatabaseBusy, match="took 9.5 s") as err:
        for batch in bulk.gentle_batches(IDS):
            done += batch
    assert done == IDS[:1000]
    assert err.value.last == done[-1]


@pytest.mark.parametrize(
    "given, expected",
    [
        ("", "-c statement_timeout=60s"),
        ("-c work_mem=8MB", "-c work_mem=8MB -c statement_timeout=60s"),
        ("-c statement_timeout=10min", "-c statement_timeout=10min"),
    ],
)
def test_limit_statements_keeps_what_the_user_set(monkeypatch, given, expected):
    monkeypatch.setenv("PGOPTIONS", given)
    bulk.limit_statements()
    bulk.limit_statements()
    assert os.environ["PGOPTIONS"] == expected
