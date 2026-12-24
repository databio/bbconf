"""
Connection-pool hardening checks.

These do not need a live database: the engine is built lazily, and the one
test that connects short-circuits libpq with a ``do_connect`` handler so we
can read back the parameters psycopg would have been handed.
"""

import json

import pytest
from sqlalchemy import create_engine, event

from bbconf.config_parser.models import ConfigDB
from bbconf.db_utils import (
    CONNECT_ARGS,
    MAX_JSON_CHARS,
    POOL_RECYCLE_SECONDS,
    BaseEngine,
)

from .utils import refuse_real_database

KEEPALIVE_KEYS = {
    "connect_timeout",
    "keepalives",
    "keepalives_idle",
    "keepalives_interval",
    "keepalives_count",
    "tcp_user_timeout",
}


def test_connect_args_cover_dead_peer_detection():
    assert KEEPALIVE_KEYS <= set(CONNECT_ARGS)
    assert CONNECT_ARGS["keepalives"] == 1
    # keepalives_idle + keepalives_interval * keepalives_count: a dead idle
    # peer must be noticed in about a minute, not the ~2 h Linux default.
    detection = CONNECT_ARGS["keepalives_idle"] + (
        CONNECT_ARGS["keepalives_interval"] * CONNECT_ARGS["keepalives_count"]
    )
    assert detection <= 120
    assert CONNECT_ARGS["connect_timeout"] <= 10
    assert CONNECT_ARGS["tcp_user_timeout"] <= 60_000


@pytest.fixture
def base_and_arguments(monkeypatch):
    """A BaseEngine that does not connect, and what it gave to create_engine."""
    captured = {}

    def fake_create_engine(dsn, **kwargs):
        captured["dsn"] = dsn
        captured["kwargs"] = kwargs
        return create_engine("postgresql+psycopg://u:p@localhost:5432/db", **kwargs)

    monkeypatch.setattr("bbconf.db_utils.create_engine", fake_create_engine)
    monkeypatch.setattr(BaseEngine, "create_schema", lambda self, engine=None: None)
    monkeypatch.setattr(BaseEngine, "check_db_connection", lambda self: None)

    base = BaseEngine(host="localhost", database="bedbase", user="u", password="p")
    return base, captured


def test_base_engine_refuses_json_that_could_stop_the_server(base_and_arguments):
    dump = base_and_arguments[1]["kwargs"]["json_serializer"]
    value = {"counts": [1, 2.5, None], "name": 'é"'}
    assert json.loads(dump(value)) == value
    longest = "x" * (MAX_JSON_CHARS - 2)  # and two quotes
    assert dump(longest) == f'"{longest}"'
    with pytest.raises(ValueError, match="1,000,001 characters"):
        dump(longest + "x")


def test_base_engine_hardens_the_pool(base_and_arguments):
    """Pre-ping, recycle, keepalives, and a time limit only when asked for."""
    base, captured = base_and_arguments
    assert captured["kwargs"]["pool_pre_ping"] is True
    assert captured["kwargs"]["pool_recycle"] == POOL_RECYCLE_SECONDS
    assert KEEPALIVE_KEYS <= set(captured["kwargs"]["connect_args"])

    # bedboss, the loader and the export need long queries, so no limit by default.
    assert "options" not in captured["kwargs"]["connect_args"]
    BaseEngine(user="u", password="p", statement_timeout_seconds=20)
    options = captured["kwargs"]["connect_args"]["options"]
    assert options == "-c statement_timeout=20000"

    # And the settings survive onto the live pool object.
    assert base.engine.pool._pre_ping is True
    assert base.engine.pool._recycle == POOL_RECYCLE_SECONDS


def test_connect_args_reach_the_driver():
    """The libpq keywords are actually handed to psycopg, not silently dropped."""
    engine = create_engine(
        "postgresql+psycopg://u:p@localhost:5432/db",
        connect_args=dict(CONNECT_ARGS),
    )

    seen = {}

    class _Stop(Exception):
        pass

    @event.listens_for(engine, "do_connect")
    def _capture(dialect, conn_rec, cargs, cparams):
        seen.update(cparams)
        raise _Stop()

    with pytest.raises(Exception):
        engine.connect()

    for key, value in CONNECT_ARGS.items():
        assert seen[key] == value


@pytest.mark.parametrize(
    "real", [{"port": 5432}, {"database": "bedbase"}, {"host": "db.example.org"}]
)
def test_the_tests_refuse_a_real_database(real):
    """The tests drop every table, so one wrong setting must stop them."""
    ours = {"host": "localhost", "port": 55432, "database": "bedbase_test"}
    login = {"user": "u", "password": "p"}
    refuse_real_database(ConfigDB(**ours, **login))
    with pytest.raises(pytest.exit.Exception, match="only on a database on localhost"):
        refuse_real_database(ConfigDB(**ours | real, **login))
