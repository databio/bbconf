from concurrent.futures import ThreadPoolExecutor
from time import monotonic, sleep

import pytest
from sqlalchemy import event, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session

from bbconf.bbagent import COUNTS
from bbconf.db_utils import Bed, BedMetadata
from bbconf.helpers import parse_accession
from bbconf.modules import bedfiles

from .conftest import SERVICE_UNAVAILABLE, get_bbagent
from .utils import ContextManagerDBTesting

HG38_ATAC = {"genome_alias": "hg38", "assay": "ATAC-seq"}

# The id of a file is its key, 32 times.
FILES = {
    "0": {**HG38_ATAC, "name": "axb", "cell_line": "H9-derived"},
    "1": {**HG38_ATAC, "name": "rankx1", "tissue": "liver"},
    "2": {**HG38_ATAC, "name": "rank_1", "description": "100% pure"},
    "3": {"name": "ENCFF954URD_peaks", "description": "as in (gse192947)"},
    "a": {"genome_alias": "hg38", "name": "MCF-7 peaks", "cell_line": "MCF-7"},
    "b": {"genome_alias": "hg19", "description": "treated mcf-7 cells"},
    "c": {**HG38_ATAC, "cell_line": "MCF-7", "cell_type": "Epithelial"},
    "d": {
        **HG38_ATAC,
        "global_experiment_id": ["geo:gse192947"],
        "global_sample_id": ["geo:gsm111", "geo:gsm222"],
    },
    "e": {
        "genome_alias": "mm10",
        "assay": "ChIP-seq",
        "cell_line": "H9",
        "global_experiment_id": ["geo:gse192947", "encode:ENCSR970ACM"],
        "global_sample_id": ["encode:ENCFF001ABC"],
    },
}


@pytest.fixture(scope="module")
def search():
    """Search a database of the files above; returns (keys of the page, count)."""
    agent = get_bbagent()
    with ContextManagerDBTesting(config=agent.config):
        with Session(agent.config.db_engine.engine) as session:
            for key, values in FILES.items():
                bed = {k: v for k, v in values.items() if hasattr(Bed, k)}
                metadata = {k: v for k, v in values.items() if k not in bed}
                session.add(Bed(id=key * 32, **bed))
                session.flush()
                session.add(BedMetadata(id=key * 32, species_name="", **metadata))
            session.commit()

        def run(query, **kwargs):
            result = agent.bed.sql_search(query, **kwargs)
            for row in result.results:
                assert row.metadata.name == FILES[row.id[0]].get("name")
                assert row.metadata.annotation.assay == FILES[row.id[0]].get("assay")
            return "".join(row.id[0] for row in result.results), result.count

        yield run


@pytest.mark.skipif(SERVICE_UNAVAILABLE, reason="Database is not available")
@pytest.mark.parametrize(
    "query, filters, found",
    [
        # text in either table, any case; "a" matches in both and comes once
        ("mcf-7", {}, "abc"),
        ("  EPITHEL ", {}, "c"),
        ("mcf-7", {"genome": "hg38"}, "ac"),
        ("mcf-7", {"genome": "hg38", "assay": "ATAC-seq"}, "c"),
        # an empty query lists what passes the filters
        ("", {}, "0123abcde"),
        ("", {"genome": "hg38", "assay": "ATAC-seq"}, "012cd"),
        # accessions
        ("GSE192947", {}, "3de"),  # in the text of 3
        ("encff954urd", {}, "3"),
        ("geo:gse192947", {"genome": "hg38"}, "d"),
        ("GSE192947", {"assay": "ChIP-seq"}, "e"),
        ("GSM222", {}, "d"),
        ("encsr970acm", {}, "e"),
        ("ENCFF001abc", {}, "e"),
        ("GSE19294", {}, ""),  # only the start of another accession
        # ids: whole or not at all
        ("A" * 32, {}, "a"),
        ("a" * 31, {}, ""),
        # one or two characters are the whole value
        ("h9", {}, "e"),
        ("H9-", {}, "0"),
        # % and _ are plain characters
        ("rank_", {}, "2"),
        ("a_b", {}, ""),
        ("0% p", {}, "2"),
        ("%", {}, ""),
    ],
)
def test_sql_search_finds(search, query, filters, found):
    assert search(query, **filters) == (found, len(found))


@pytest.mark.skipif(SERVICE_UNAVAILABLE, reason="Database is not available")
def test_sql_search_pages_return_every_match_once(search, monkeypatch):
    pages = [search("mcf-7", limit=2, offset=offset) for offset in (0, 2, 4)]
    assert pages == [("ab", 3), ("c", 3), ("", 3)]
    # a page longer than one lookup is loaded in parts
    monkeypatch.setattr(bedfiles, "MAX_BATCH_SIZE", 3)
    assert search("", limit=7) == ("0123abc", 9)


@pytest.mark.skipif(SERVICE_UNAVAILABLE, reason="Database is not available")
@pytest.mark.parametrize("query", ["mcf-7", "GSE192947", ""])
def test_sql_search_count_stops_at_the_maximum(search, monkeypatch, query):
    monkeypatch.setattr(bedfiles, "MAX_SEARCH_MATCHES", 1)
    assert search(query)[1] == 1


@pytest.mark.skipif(SERVICE_UNAVAILABLE, reason="Database is not available")
def test_cached_answers_are_known(search):
    """bedhost makes a request wait in line only when its answer needs a scan."""
    agent = get_bbagent()
    assert not agent.bed.search_is_cached("mcf-7", "hg38")
    search(" MCF-7", genome="hg38")
    assert agent.bed.search_is_cached("mcf-7 ", "hg38")
    assert not agent.bed.search_is_cached("mcf-7")

    assert not agent.genomes_are_cached()
    agent.count_beds()
    assert agent.genomes_are_cached() and not agent.assays_are_cached()
    agent.get_list_assays()
    assert agent.assays_are_cached()


@pytest.mark.skipif(SERVICE_UNAVAILABLE, reason="Database is not available")
def test_a_slow_count_holds_up_no_answer_in_memory(search, monkeypatch):
    agent = get_bbagent()
    genomes = agent.get_list_genomes()
    slow = text("(SELECT pg_sleep(1)) IS NOT NULL")

    def quick():
        started = monotonic()
        assert agent.get_list_genomes() == genomes
        assert monotonic() - started < 0.5

    with ThreadPoolExecutor() as pool:
        for name in ("assays", "files"):  # another count, then its own
            monkeypatch.setitem(COUNTS, name, COUNTS[name].where(slow))
            if name == "files":
                agent._counts_cache[name] = (agent._counts_cache[name][0], 0)
            running = pool.submit(
                agent.get_list_assays if name == "assays" else agent.count_beds
            )
            sleep(0.3)
            quick()
            running.result()


@pytest.mark.skipif(SERVICE_UNAVAILABLE, reason="Database is not available")
def test_a_count_that_fails_is_not_repeated_by_those_who_waited(search, monkeypatch):
    agent, counts = get_bbagent(), []
    fails = COUNTS["files"].where(text("1 / (SELECT length(pg_sleep(0.5)::text)) = 1"))
    good = COUNTS["files"]
    monkeypatch.setitem(COUNTS, "files", fails)

    def note(conn, cursor, statement, *_):
        counts.append("pg_sleep" in statement)

    engine = agent.config.db_engine.engine
    event.listen(engine, "before_cursor_execute", note)
    try:
        with ThreadPoolExecutor(8) as pool:
            callers = [pool.submit(agent.count_beds) for _ in range(8)]
            assert all(isinstance(c.exception(), DBAPIError) for c in callers)
        assert sum(counts) == 1

        # With an older count there is no error either.
        monkeypatch.setitem(COUNTS, "files", good)
        assert agent.count_beds() == len(FILES)
        agent._counts_cache["files"] = (agent._counts_cache["files"][0], 0)
        monkeypatch.setitem(COUNTS, "files", fails)
        assert agent.count_beds() == agent.count_beds() == len(FILES)
        assert sum(counts) == 2
    finally:
        event.remove(engine, "before_cursor_execute", note)


@pytest.mark.parametrize(
    "query", ["ATAC-seq", "gse", "encode", "GEO", "GSE12 liver", "ENCFF1"]
)
def test_not_an_accession(query):
    assert parse_accession(query) is None
