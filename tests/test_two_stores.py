"""Two stores behind MARKET_DB_TARGET (SectorData vm-selfhost, 02-host.md § 4.4 / § 5).

news_articles may move to database A (the Oracle A1's PostgREST, reached through
https://oilandgasdata.vercel.app/db) while the keyword reads stay on B (Supabase).
Pinned here:

* flag unset (or 'supabase'): ONE client, built from SUPABASE_URL/SUPABASE_SERVICE_KEY,
  carries every request, exactly as before; MARKET_DB_URL / MARKET_DB_NEWS_KEY are never
  read even when present; B unset is still the silent local mode;
* 'vm' with a missing or malformed variable: DbConfigError from get_sink() (every call,
  nothing cached), no client is built, get_config() raises instead of falling back to the
  hardcoded keywords, the service exits 2 before scanning, and no message carries a key;
* 'vm' configured: news_articles traffic (push, the date / snippet / translation lookups,
  the translation retry selection) goes to A and ONLY news_articles traffic does; the keyword
  RPCs and tables go to B; a static check over news_hunter/ and scripts/ keeps every
  `.client.table(...)` on news_articles and every keyword read on `.state_client`;
* the external-vantage ping: once after a fully successful push through A, never under the
  default target, never after a failed upsert, never logging its url;
* supabase-py really turns the /db base url into /db/rest/v1 (no network).
"""
from __future__ import annotations

import ast
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

from news_hunter import db_clients, store, supabase_sync, translation_retry
from news_hunter.config import DEFAULT_KEYWORDS
from news_hunter.db_clients import DbConfigError

ROOT = Path(__file__).resolve().parents[1]

B_URL = "https://b-project.supabase.co"
B_KEY = "b-service-key-value"
A_URL = "https://oilandgasdata.vercel.app/db"
A_KEY = "a-news-writer-key-value"
PING = "https://hc-ping.example/vantage-capability-uuid"

ENV_NAMES = (
    "SUPABASE_URL", "SUPABASE_SERVICE_KEY", "MARKET_DB_TARGET", "MARKET_DB_URL",
    "MARKET_DB_NEWS_KEY", supabase_sync.PUBLIC_WRITE_PING_ENV,
)
KEYWORD_RPCS = {"get_default_news_keywords_with_flags", store.USER_KEYWORD_PAIRS_RPC}


class _Res:
    def __init__(self, data):
        self.data = data


class _Query:
    """A chainable PostgREST request that records its operations on its client."""

    def __init__(self, client, kind, name):
        self._client, self.kind, self.name, self.ops = client, kind, name, []
        self.payload = None

    def __getattr__(self, op):
        if op == "not_":                       # a property in postgrest, not a call
            self.ops.append(op)
            return self

        def _call(*args, **_kw):
            self.ops.append(op)
            if op in ("upsert", "update", "insert") and args:
                self.payload = args[0]
            return self
        return _call

    def execute(self):
        self._client.calls.append((self.kind, self.name, tuple(self.ops)))
        if self._client.fail_upsert and "upsert" in self.ops:
            raise ConnectionError("upsert refused")
        if self.kind == "rpc":
            return _Res([{"keyword": "Petrobras", "match_type": "exact"}])
        if self.payload is not None:
            return _Res(self.payload if isinstance(self.payload, list) else [self.payload])
        return _Res([])


class _RecClient:
    def __init__(self, url, key, options):
        self.url, self.key, self.options = url, key, options
        self.calls: list[tuple] = []
        self.fail_upsert = False

    def table(self, name):
        return _Query(self, "table", name)

    def rpc(self, name, params=None):  # noqa: ARG002
        return _Query(self, "rpc", name)


@pytest.fixture
def made(monkeypatch):
    """Every client the sink builds, in order (supabase_sync._create_client is the one door)."""
    clients: list[_RecClient] = []

    def _factory(url, key, options=None):
        c = _RecClient(url, key, options)
        clients.append(c)
        return c

    monkeypatch.setattr(supabase_sync, "_create_client", _factory)
    for name in ENV_NAMES:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(store, "_user_rpc_fallback_logged", False)
    supabase_sync.reset_sink()
    yield clients
    supabase_sync.reset_sink()


def _set(monkeypatch, **env):
    for k, v in env.items():
        monkeypatch.setenv(k, v)


def _both(monkeypatch, target=None, **extra):
    env = dict(SUPABASE_URL=B_URL, SUPABASE_SERVICE_KEY=B_KEY,
               MARKET_DB_URL=A_URL, MARKET_DB_NEWS_KEY=A_KEY)
    env.update(extra)
    if target is not None:
        env["MARKET_DB_TARGET"] = target
    _set(monkeypatch, **env)


def _article(url="https://pub.example/a1", lang=None):
    now = datetime(2026, 12, 22, 12, 0, tzinfo=timezone.utc)
    return store.Article(
        url=url, domain="pub.example", source_name="Pub", title="Petrobras raises diesel",
        snippet="Petrobras raised the diesel price.", published_at=now, found_at=now,
        matched_keywords=["Petrobras"], source_lang=lang,
    )


def _exercise():
    """Every scanner path that talks to a database, once."""
    cfg = store.get_config()
    pushed = store.upsert_articles([_article(), _article("https://pub.example/a2", lang="ar")])
    store.existing_dates(["https://pub.example/a1"])
    store.urls_with_snippet(["https://pub.example/a1"])
    supabase_sync.already_translated_urls(["https://pub.example/a2"])
    translation_retry.select_retry_rows(supabase_sync.get_sink(), budget=4, days=3)
    return cfg, pushed


# --------------------------------------------------------------------------- flag unset


@pytest.mark.parametrize("target", [None, "supabase", " Supabase ", ""])
def test_default_target_resolves_every_client_to_supabase(monkeypatch, made, target):
    _both(monkeypatch, target)                # A's variables present and ignored
    cfg, pushed = _exercise()
    sink = supabase_sync.get_sink()
    assert sink.client is sink.state_client and sink.store == "B"
    assert made and all((c.url, c.key) == (B_URL, B_KEY) for c in made)
    assert pushed == 2 and cfg["keywords"] == ["Petrobras"]
    tables = {name for c in made for kind, name, _ in c.calls if kind == "table"}
    rpcs = {name for c in made for kind, name, _ in c.calls if kind == "rpc"}
    assert tables == {"news_articles"} and rpcs <= KEYWORD_RPCS and rpcs


def test_default_target_without_supabase_is_the_silent_local_mode(monkeypatch, made):
    _set(monkeypatch, MARKET_DB_URL=A_URL, MARKET_DB_NEWS_KEY=A_KEY)
    sink = supabase_sync.get_sink()
    assert sink.client is None and sink.state_client is None
    assert store.get_config()["keywords"] == list(DEFAULT_KEYWORDS)
    assert store.upsert_articles([_article()]) == 0
    assert made == []


def test_resolve_never_reads_market_variables_under_the_default_target():
    t = db_clients.resolve({"SUPABASE_URL": B_URL, "SUPABASE_SERVICE_KEY": B_KEY,
                            "MARKET_DB_URL": "not a url", "MARKET_DB_NEWS_KEY": ""})
    assert t.target == "supabase" and t.news is t.state and t.news.store == "B"
    assert db_clients.resolve({}).news is None


# --------------------------------------------------------------------------- vm misconfigured


VM_BROKEN = {
    "no MARKET_DB_URL": dict(MARKET_DB_URL=""),
    "no MARKET_DB_NEWS_KEY": dict(MARKET_DB_NEWS_KEY=""),
    "blank A pair": dict(MARKET_DB_URL="   ", MARKET_DB_NEWS_KEY="  "),
    "url with /rest/v1": dict(MARKET_DB_URL=A_URL + "/rest/v1"),
    "url without scheme": dict(MARKET_DB_URL="oilandgasdata.vercel.app/db"),
    "no Supabase for the keywords": dict(SUPABASE_SERVICE_KEY=""),
}


@pytest.mark.parametrize("case", list(VM_BROKEN))
def test_vm_with_missing_or_malformed_env_raises_and_builds_nothing(monkeypatch, made, case):
    _both(monkeypatch, "vm")
    _set(monkeypatch, **VM_BROKEN[case])
    for _ in range(2):                        # not cached: every call raises again
        with pytest.raises(DbConfigError) as exc:
            supabase_sync.get_sink()
        assert A_KEY not in str(exc.value) and B_KEY not in str(exc.value)
    with pytest.raises(DbConfigError):
        store.get_config()                    # never the hardcoded keyword fallback
    assert store.upsert_articles([_article()]) == 0
    assert made == []                         # in particular, nothing written to B


def test_unknown_target_value_is_an_error(monkeypatch, made):
    _both(monkeypatch, "postgres")
    with pytest.raises(DbConfigError, match="MARKET_DB_TARGET"):
        supabase_sync.get_sink()
    assert made == []


def test_a_client_that_cannot_be_built_is_an_error_under_vm(monkeypatch, made):
    _both(monkeypatch, "vm")

    def _boom(url, key, options=None):  # noqa: ARG001
        raise RuntimeError("Invalid URL")

    monkeypatch.setattr(supabase_sync, "_create_client", _boom)
    with pytest.raises(DbConfigError, match="could not build"):
        supabase_sync.get_sink()


@pytest.mark.parametrize("case", ["no MARKET_DB_URL", "no MARKET_DB_NEWS_KEY", "url with /rest/v1"])
def test_service_exits_2_before_scanning(monkeypatch, made, caplog, case):
    import news_hunter_service

    _both(monkeypatch, "vm")
    _set(monkeypatch, **VM_BROKEN[case])
    monkeypatch.setattr(sys, "argv", ["news_hunter_service.py", "--once"])
    monkeypatch.setattr(news_hunter_service, "_run_once", lambda: pytest.fail("scan ran"))
    with caplog.at_level(logging.ERROR, logger="news_hunter_service"):
        assert news_hunter_service.main() == 2
    assert any("database target misconfigured" in r.getMessage() for r in caplog.records)
    assert all(A_KEY not in r.getMessage() for r in caplog.records)


# --------------------------------------------------------------------------- vm configured


def _by_store(made):
    a = [c for c in made if c.url == A_URL]
    b = [c for c in made if c.url == B_URL]
    assert len(a) + len(b) == len(made)
    return a, b


def test_vm_sends_only_news_articles_traffic_to_a(monkeypatch, made):
    _both(monkeypatch, "VM", MARKET_DB_URL=A_URL + "/")   # case and trailing slash tolerated
    cfg, pushed = _exercise()
    sink = supabase_sync.get_sink()
    a, b = _by_store(made)
    assert sink.store == "A" and sink.client in a and sink.state_client in b
    assert all(c.key == A_KEY for c in a) and all(c.key == B_KEY for c in b)
    assert len(a) == 2 and a[1].options is not None       # upsert client + the short-timeout lookup client
    a_calls = [call for c in a for call in c.calls]
    b_calls = [call for c in b for call in c.calls]
    assert a_calls and {(kind, name) for kind, name, _ in a_calls} == {("table", "news_articles")}
    assert any("upsert" in ops for _, _, ops in a_calls) and pushed == 2
    assert b_calls and all(name != "news_articles" for _, name, _ in b_calls)
    assert {name for kind, name, _ in b_calls if kind == "rpc"} == KEYWORD_RPCS
    assert cfg["keywords"] == ["Petrobras"] and cfg["exact_keywords"] == {"Petrobras"}


def _static_calls():
    files = sorted((ROOT / "news_hunter").glob("*.py")) + sorted((ROOT / "scripts").glob("*.py"))
    files.append(ROOT / "news_hunter_service.py")
    for path in files:
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                    and node.func.attr in ("table", "rpc")):
                yield path.name, node


def _receiver(node: ast.Call) -> str | None:
    v = node.func.value
    if isinstance(v, ast.Attribute):
        return v.attr
    if isinstance(v, ast.Name):
        return v.id
    return None


def test_statically_every_client_table_is_news_articles_and_keywords_use_state_client():
    """The dynamic test cannot run every script; this pins their call sites. `client` (an
    attribute or a local name) is the news_articles client: it may only reach `<x>.table`
    (sink.table / self.table) or `t` (= sink.table in dedupe_canonical_urls), never an rpc.
    `state_client` may never name news_articles. refresh_brasil_energia_cookie builds its own
    Supabase client for clipping_cookies and stays on B (checked below)."""
    seen_state = 0
    for fname, node in _static_calls():
        recv = _receiver(node)
        where = f"{fname}:{node.lineno}"
        if fname == "refresh_brasil_energia_cookie.py":
            continue
        if recv == "client":
            assert node.func.attr == "table", f"rpc on the news_articles client at {where}"
            arg = node.args[0]
            ok = (isinstance(arg, ast.Attribute) and arg.attr == "table") or (
                isinstance(arg, ast.Name) and arg.id == "t" and fname == "dedupe_canonical_urls.py")
            assert ok, f"news_articles client used on another table at {where}"
        elif recv == "state_client":
            seen_state += 1
            arg = node.args[0]
            assert not (isinstance(arg, ast.Constant) and arg.value == "news_articles"), where
            assert not (isinstance(arg, ast.Attribute) and arg.attr == "table"), where
    assert seen_state >= 5                     # the 2 rpcs + 3 table fallbacks of store.py


def test_refresh_brasil_energia_cookie_stays_on_supabase():
    text = (ROOT / "scripts" / "refresh_brasil_energia_cookie.py").read_text(encoding="utf-8")
    assert "MARKET_DB" not in text and "db_clients" not in text and "get_sink" not in text
    assert 'os.environ.get("SUPABASE_URL"' in text and '"clipping_cookies"' in text


# --------------------------------------------------------------------------- external vantage


@pytest.fixture
def pings(monkeypatch):
    import requests

    got: list[tuple[str, float]] = []

    class _Ok:
        status_code = 200

    def _get(url, timeout=None):
        got.append((url, timeout))
        return _Ok()

    monkeypatch.setattr(requests, "get", _get)
    return got


def test_ping_once_after_a_successful_push_through_a(monkeypatch, made, pings):
    _both(monkeypatch, "vm", HC_DB_PUBLIC_WRITE_URL=PING)
    assert store.upsert_articles([_article(), _article("https://pub.example/a3")]) == 2
    assert pings == [(PING, supabase_sync.PUBLIC_WRITE_PING_TIMEOUT)]


def test_no_ping_after_a_failed_upsert(monkeypatch, made, pings):
    _both(monkeypatch, "vm", HC_DB_PUBLIC_WRITE_URL=PING)
    supabase_sync.get_sink().client.fail_upsert = True
    assert store.upsert_articles([_article()]) == 0
    assert pings == []


@pytest.mark.parametrize("target", [None, "supabase"])
def test_no_ping_under_the_default_target(monkeypatch, made, pings, target):
    _both(monkeypatch, target, HC_DB_PUBLIC_WRITE_URL=PING)
    assert store.upsert_articles([_article()]) == 1
    assert pings == []


def test_no_ping_without_the_check_url(monkeypatch, made, pings):
    _both(monkeypatch, "vm")
    assert store.upsert_articles([_article()]) == 1
    assert pings == []


@pytest.mark.parametrize("failure", ["raise", "http500"])
def test_a_failed_ping_never_fails_the_push_nor_logs_its_url(monkeypatch, made, caplog, failure):
    import requests

    class _Bad:
        status_code = 500

    def _get(url, timeout=None):  # noqa: ARG001
        if failure == "raise":
            raise requests.ConnectionError(f"Max retries exceeded with url: {url}")
        return _Bad()

    monkeypatch.setattr(requests, "get", _get)
    _both(monkeypatch, "vm", HC_DB_PUBLIC_WRITE_URL=PING)
    with caplog.at_level(logging.INFO, logger="news_hunter.supabase_sync"):
        assert store.upsert_articles([_article()]) == 1
    msgs = [r.getMessage() for r in caplog.records]
    assert any("public write ping" in m for m in msgs)
    assert all("vantage-capability-uuid" not in m for m in msgs)


# --------------------------------------------------------------------------- supabase-py contract


@pytest.mark.filterwarnings("ignore::DeprecationWarning")   # supabase-py's own timeout/verify notice
def test_supabase_py_appends_rest_v1_to_the_db_base_url():
    """MARKET_DB_URL is the base: the real client must address /db/rest/v1 and send the
    news_writer JWT as the bearer PostgREST switches role on (no network)."""
    client = supabase_sync._create_client(A_URL, A_KEY)
    assert str(client.rest_url) == A_URL + "/rest/v1"
    assert str(client.table("news_articles").select("url").request.path) == (
        A_URL + "/rest/v1/news_articles")
    headers = client.postgrest.session.headers
    assert headers["authorization"] == f"Bearer {A_KEY}" and headers["apikey"] == A_KEY
