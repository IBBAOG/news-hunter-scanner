"""store.get_config(): per-user keywords via RPC get_nh_scanner_keyword_pairs,
with the news_hunter_keywords table read kept as the fallback.

The RPC returns the DISTINCT (keyword, match_type) pairs across every user's
list; the table read returns one row per user per keyword. The "exact wins"
fold only depends on which pairs exist, so both paths must produce the same
keyword set and the same exact subset. These tests pin that parity, the
fallback triggers (RPC error, empty answer), the keyword-only retry the table
read already had, and the once-per-process fallback warning.
"""
from __future__ import annotations

import logging

import pytest

from news_hunter import store
from news_hunter.config import DEFAULT_KEYWORDS


class _Res:
    def __init__(self, data):
        self.data = data


class _Call:
    """One `.execute()`-able request: returns `outcome` or raises it."""

    def __init__(self, outcome):
        self._outcome = outcome

    def execute(self):
        if isinstance(self._outcome, BaseException):
            raise self._outcome
        return _Res(self._outcome)


class _Table:
    def __init__(self, client, name):
        self._client = client
        self._name = name

    def select(self, cols):
        self._client.calls.append(("table", self._name, cols))
        outcomes = self._client.tables.get(self._name, {})
        return _Call(outcomes.get(cols, []))


class _Client:
    """Minimal stand-in for the supabase client: `.rpc(name).execute()` and
    `.table(name).select(cols).execute()`, scripted per name / column list."""

    def __init__(self, rpcs=None, tables=None):
        self.rpcs = rpcs or {}
        self.tables = tables or {}
        self.calls: list[tuple] = []

    def rpc(self, name, params=None):  # noqa: ARG002
        self.calls.append(("rpc", name))
        return _Call(self.rpcs.get(name, RuntimeError(f"no such rpc {name}")))

    def table(self, name):
        return _Table(self, name)


class _Sink:
    """The real sink under the default MARKET_DB_TARGET: the keyword reads use
    `state_client`, the same client as `client` (the two-store routing itself is
    pinned in test_two_stores.py)."""

    def __init__(self, client):
        self.client = client
        self.state_client = client


class _PGRST202(Exception):
    """Shape of what postgrest raises when the function is not in the schema
    cache (e.g. during a rollback of the migration that created it)."""


DEFAULTS = [
    {"keyword": "Petrobras", "match_type": "substring"},
    {"keyword": "gas", "match_type": "exact"},
]

# Raw table rows: three users, duplicated keywords, one keyword that is
# substring for one user and exact for another (exact must win), and one row
# that re-states a default with a different match_type.
TABLE_ROWS = [
    {"keyword": "Brent", "match_type": "substring"},
    {"keyword": "Brent", "match_type": "substring"},
    {"keyword": "Brent", "match_type": "substring"},
    {"keyword": "ANS", "match_type": "substring"},
    {"keyword": "ANS", "match_type": "exact"},
    {"keyword": "Petrobras", "match_type": "exact"},
    {"keyword": "diesel", "match_type": "substring"},
    {"keyword": "diesel", "match_type": "substring"},
]

# What the RPC returns for that table: distinct pairs, ORDER BY keyword, match_type.
RPC_PAIRS = sorted(
    {(r["keyword"], r["match_type"]) for r in TABLE_ROWS},
)
RPC_ROWS = [{"keyword": k, "match_type": m} for k, m in RPC_PAIRS]

EXPECTED_KEYWORDS = ["ANS", "Brent", "Petrobras", "diesel", "gas"]
EXPECTED_EXACT = {"ANS", "Petrobras", "gas"}

_PAIRS_SELECT = "keyword, match_type"


@pytest.fixture(autouse=True)
def _fresh_fallback_flag(monkeypatch):
    monkeypatch.setattr(store, "_user_rpc_fallback_logged", False)


def _install(monkeypatch, client):
    monkeypatch.setattr(store.supabase_sync, "get_sink", lambda: _Sink(client))


def _client(user_rpc, table_outcomes=None):
    return _Client(
        rpcs={
            "get_default_news_keywords_with_flags": DEFAULTS,
            store.USER_KEYWORD_PAIRS_RPC: user_rpc,
        },
        tables={"news_hunter_keywords": table_outcomes or {_PAIRS_SELECT: TABLE_ROWS}},
    )


def _table_reads(client):
    return [c for c in client.calls if c[0] == "table" and c[1] == "news_hunter_keywords"]


def test_rpc_name_matches_the_contract():
    assert store.USER_KEYWORD_PAIRS_RPC == "get_nh_scanner_keyword_pairs"


def test_rpc_path_folds_pairs_and_skips_the_table(monkeypatch, caplog):
    client = _client(RPC_ROWS)
    _install(monkeypatch, client)

    with caplog.at_level(logging.INFO, logger=store.log.name):
        cfg = store.get_config()

    assert cfg["keywords"] == EXPECTED_KEYWORDS
    assert cfg["exact_keywords"] == EXPECTED_EXACT
    assert ("rpc", "get_nh_scanner_keyword_pairs") in client.calls
    assert _table_reads(client) == []
    assert "per-user keywords loaded via RPC: %d pairs" % len(RPC_ROWS) in caplog.text
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


def test_rpc_and_table_paths_produce_the_same_config(monkeypatch):
    rpc_client = _client(RPC_ROWS)
    _install(monkeypatch, rpc_client)
    via_rpc = store.get_config()

    table_client = _client(_PGRST202("PGRST202: Could not find the function"))
    _install(monkeypatch, table_client)
    via_table = store.get_config()

    assert via_rpc == via_table
    assert _table_reads(rpc_client) == []
    assert _table_reads(table_client) == [("table", "news_hunter_keywords", _PAIRS_SELECT)]


def test_rpc_error_falls_back_to_table_and_warns_once(monkeypatch, caplog):
    client = _client(_PGRST202("PGRST202: Could not find the function"))
    _install(monkeypatch, client)

    with caplog.at_level(logging.DEBUG, logger=store.log.name):
        first = store.get_config()
        second = store.get_config()

    assert first["keywords"] == second["keywords"] == EXPECTED_KEYWORDS
    assert first["exact_keywords"] == EXPECTED_EXACT
    assert len(_table_reads(client)) == 2  # the table read runs on every call
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1  # ... but the fallback is announced once
    assert "PGRST202" in warnings[0].getMessage()
    assert "news_hunter_keywords table read" in warnings[0].getMessage()


@pytest.mark.parametrize("answer", [[], None, {"unexpected": "object"}])
def test_empty_or_non_list_rpc_answer_is_rechecked_against_the_table(monkeypatch, answer):
    client = _client(answer)
    _install(monkeypatch, client)

    cfg = store.get_config()

    assert cfg["keywords"] == EXPECTED_KEYWORDS
    assert cfg["exact_keywords"] == EXPECTED_EXACT
    assert len(_table_reads(client)) == 1


def test_table_fallback_keeps_the_keyword_only_retry(monkeypatch):
    client = _client(
        _PGRST202("PGRST202"),
        table_outcomes={
            _PAIRS_SELECT: RuntimeError("column news_hunter_keywords.match_type does not exist"),
            "keyword": [{"keyword": "Brent"}, {"keyword": "Brent"}, {"keyword": "ANS"}],
        },
    )
    _install(monkeypatch, client)

    cfg = store.get_config()

    assert cfg["keywords"] == ["ANS", "Brent", "Petrobras", "gas"]
    assert cfg["exact_keywords"] == {"gas"}
    assert [c[2] for c in _table_reads(client)] == [_PAIRS_SELECT, "keyword"]


def test_rpc_and_table_both_failing_keeps_the_defaults(monkeypatch, caplog):
    client = _client(
        _PGRST202("PGRST202"),
        table_outcomes={
            _PAIRS_SELECT: RuntimeError("boom"),
            "keyword": RuntimeError("boom again"),
        },
    )
    _install(monkeypatch, client)

    with caplog.at_level(logging.WARNING, logger=store.log.name):
        cfg = store.get_config()

    assert cfg["keywords"] == ["Petrobras", "gas"]
    assert cfg["exact_keywords"] == {"gas"}
    assert "per-user keywords fetch failed" in caplog.text


def test_every_source_empty_falls_back_to_hardcoded_defaults(monkeypatch):
    client = _Client(
        rpcs={
            "get_default_news_keywords_with_flags": [],
            store.USER_KEYWORD_PAIRS_RPC: [],
        },
        tables={
            "news_hunter_default_keywords": {_PAIRS_SELECT: []},
            "news_hunter_keywords": {_PAIRS_SELECT: []},
        },
    )
    _install(monkeypatch, client)

    cfg = store.get_config()

    assert cfg["keywords"] == list(DEFAULT_KEYWORDS)
    assert cfg["exact_keywords"] == set()
