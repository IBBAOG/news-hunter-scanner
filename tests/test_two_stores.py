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
  default target, never after a failed upsert (not even a partial one), never logging its url;
* supabase-py really turns the /db base url into /db/rest/v1 (no network);
* request lines on A: A's nginx caps the request line at 8 KB (414 past it); the real
  supabase-py requests of every `url=in.(...)` shape stay under it with A's budget, and a
  414 from a mock nginx splits the chunk instead of dropping rows;
* plain http only to loopback; create_client called in exactly two places; every script
  exits 2 on a misconfigured target without a traceback.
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
    "MARKET_DB_NEWS_KEY", "MARKET_DB_DIRECT_ORIGIN", supabase_sync.PUBLIC_WRITE_PING_ENV,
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
        c = self._client
        c.calls.append((self.kind, self.name, tuple(self.ops)))
        if "upsert" in self.ops:
            nth, c.upserts = c.upserts, c.upserts + 1
            if c.fail_upsert or (c.fail_upsert_from is not None and nth >= c.fail_upsert_from):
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
        self.fail_upsert = False                  # every upsert fails
        self.fail_upsert_from: int | None = None  # upserts from this 0-based index on fail
        self.upserts = 0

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
    "plain http to a public host": dict(MARKET_DB_URL="http://oilandgasdata.vercel.app/db"),
    "plain http to a private address": dict(MARKET_DB_URL="http://10.0.0.5:54321"),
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


def test_plain_http_is_accepted_only_for_loopback():
    base = {"SUPABASE_URL": B_URL, "SUPABASE_SERVICE_KEY": B_KEY, "MARKET_DB_TARGET": "vm",
            "MARKET_DB_NEWS_KEY": A_KEY}
    for url in ("http://127.0.0.1:54321", "http://localhost:54321", "http://LOCALHOST:54321/",
                "http://[::1]:54321", "https://oilandgasdata.vercel.app/db"):
        assert db_clients.resolve({**base, "MARKET_DB_URL": url}).news.store == "A", url
    for url in ("http://oilandgasdata.vercel.app/db", "http://127.0.0.2:54321",
                "http://localhost.example.com", "ftp://127.0.0.1/db", "https://"):
        with pytest.raises(DbConfigError):
            db_clients.resolve({**base, "MARKET_DB_URL": url})


# --------------------------------------------------------------------------- S1: partial push


def test_no_ping_when_only_the_second_payload_fails(monkeypatch, made, pings):
    """One chunk, two payloads (_split_on_snippet: with and without the snippet column); the
    first upsert lands, the second fails. The push reports 1 and the check is NOT pinged: a
    `break` instead of `return total` on the failure would fall through to the ping."""
    _both(monkeypatch, "vm", HC_DB_PUBLIC_WRITE_URL=PING)
    no_snippet = _article("https://pub.example/a4")
    no_snippet.snippet = ""
    supabase_sync.get_sink().client.fail_upsert_from = 1
    assert store.upsert_articles([_article(), no_snippet]) == 1
    assert supabase_sync.get_sink().client.upserts == 2
    assert pings == []


# --------------------------------------------------------------------------- B1: request lines on A

#: nginx's default `large_client_header_buffers 4 8k`: a request line must fit one 8 KB buffer.
NGINX_LINE_LIMIT = 8192


def _latin_urls(n=400, seed=7):
    import random

    rnd = random.Random(seed)
    words = ("petrobras anuncia reducao preco diesel distribuidoras gasolina refinaria "
             "producao campo buzios pre-sal leilao anp exportacao petroleo bacia santos").split()
    sites = ("www.valor.globo.com", "www.estadao.com.br", "g1.globo.com", "www.infomoney.com.br",
             "epbr.com.br", "www.poder360.com.br", "oglobo.globo.com", "www1.folha.uol.com.br")
    out = []
    for i in range(n):
        slug = "-".join(rnd.choice(words) for _ in range(rnd.randint(8, 22)))
        out.append(f"https://{rnd.choice(sites)}/economia/2026/12/{i % 28 + 1:02d}/{slug}-{i}.ghtml")
    return out


def _arabic_urls(n=400, seed=11):
    import random

    rnd = random.Random(seed)
    words = ("النفط", "أسعار", "أوبك", "الطاقة", "الغاز", "إنتاج", "برميل", "السعودية",
             "أرامكو", "الخام", "مصفاة", "صادرات")
    out = []
    for i in range(n):
        slug = "-".join(rnd.choice(words) for _ in range(rnd.randint(4, 12)))
        out.append(f"https://www.alarabiya.net/aswaq/energy/2026/12/22/{slug}-{i}")
    return out


def _line(request) -> int:
    """Bytes of an HTTP/1.1 request line: method, target as sent, version, CRLF."""
    return len(request.method) + 1 + len(request.url.raw_path) + len(" HTTP/1.1\r\n")


def _in_shapes(client, chunk):
    """Every `url=in.(...)` request the scanner and its scripts send to news_articles."""
    from scripts.dedupe_canonical_urls import FULL_COLS

    t = lambda: client.table("news_articles")  # noqa: E731
    return {
        "published_at": t().select("url, published_at").in_("url", chunk),
        "dates": t().select("url, published_at, created_at").in_("url", chunk),
        "translations": t().select("url, source_lang, title_original, title_en, snippet_en")
        .in_("url", chunk),
        "snippets": t().select("url").in_("url", chunk).neq("snippet", ""),
        "dedupe rows": t().select(FULL_COLS).in_("url", chunk),
        "dedupe delete": t().delete().in_("url", chunk),
    }


def _widest_line(budget, urls):
    """The longest request line the REAL supabase-py client puts on the wire for every
    `url=in.(...)` shape over the chunks of `budget` (a recording transport answers [])."""
    import httpx
    from supabase import ClientOptions, create_client

    lines: list[int] = []

    def _record(request):
        lines.append(_line(request))
        return httpx.Response(200, content=b"[]", headers={"content-type": "application/json"})

    client = create_client(A_URL, A_KEY, options=ClientOptions(
        httpx_client=httpx.Client(transport=httpx.MockTransport(_record))))
    for chunk in supabase_sync._chunk_urls_for_query(urls, budget):
        for builder in _in_shapes(client, chunk).values():
            builder.execute()
    return max(lines)


@pytest.mark.filterwarnings("ignore::DeprecationWarning")
@pytest.mark.parametrize("make", [_latin_urls, _arabic_urls], ids=["latin", "arabic"])
def test_every_in_lookup_fits_nginx_request_line_on_a(make):
    urls = make()
    assert supabase_sync.query_url_budget(type("S", (), {"store": "A"})()) == \
        supabase_sync._MAX_QUERY_URL_CHARS_A == 6000
    widest = _widest_line(supabase_sync._MAX_QUERY_URL_CHARS_A, urls)
    assert widest < NGINX_LINE_LIMIT, widest
    # Supabase's budget, unchanged for B, would be refused by A's nginx: why A needs its own.
    assert supabase_sync.query_url_budget(type("S", (), {"store": "B"})()) == 12000
    assert _widest_line(supabase_sync._MAX_QUERY_URL_CHARS, urls) > NGINX_LINE_LIMIT


def _mock_nginx(stored: list[str], seen: list[int]):
    """httpx transport standing in for the A1: 414 HTML past nginx's request-line limit (the
    exact body postgrest-py turns into APIError(code=414)), else the stored rows the
    `url=in.(...)` filter names."""
    import json

    import httpx

    def handler(request):
        line = _line(request)
        seen.append(line)
        if line > NGINX_LINE_LIMIT:
            return httpx.Response(414, html="<html><head><title>414 Request-URI Too Large"
                                            "</title></head></html>")
        flt = request.url.params.get("url", "")
        rows = [{"url": u, "published_at": "2026-12-20T10:00:00+00:00",
                 "created_at": "2026-12-20T10:05:00+00:00", "source_lang": "ar",
                 "title_original": "t", "title_en": "T", "snippet_en": "S", "snippet": "s"}
                for u in stored if f'"{u}"' in flt]
        return httpx.Response(200, content=json.dumps(rows).encode(),
                              headers={"content-type": "application/json"})

    return httpx.MockTransport(handler)


@pytest.fixture
def real_sink_behind_nginx(monkeypatch):
    """A vm sink whose clients are REAL supabase-py clients talking to _mock_nginx."""
    import httpx
    from supabase import ClientOptions, create_client

    urls = _arabic_urls(220) + _latin_urls(220)
    stored = urls[::3]
    seen: list[int] = []

    def _factory(url, key, options=None):
        opts = options or ClientOptions()
        opts.httpx_client = httpx.Client(transport=_mock_nginx(stored, seen))
        return create_client(url, key, options=opts)

    for name in ENV_NAMES:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(supabase_sync, "_create_client", _factory)
    _both(monkeypatch, "vm")
    supabase_sync.reset_sink()
    yield supabase_sync.get_sink(), urls, set(stored), seen
    supabase_sync.reset_sink()


def _all_lookups(sink, urls):
    from scripts import dedupe_canonical_urls as dedupe

    return {
        "published_at": set(sink._existing_published_at(urls) or {}),
        "translations": set(sink._existing_translations(urls) or {}),
        "snippets": supabase_sync.urls_with_snippet(urls) or set(),
        "dates": set(sink._existing_dates(urls).found),
        "dedupe rows": set(dedupe._rows_for(sink, urls)),
    }


@pytest.mark.filterwarnings("ignore::DeprecationWarning")
def test_lookups_through_the_real_client_never_hit_414_with_a_budget(real_sink_behind_nginx):
    sink, urls, stored, seen = real_sink_behind_nginx
    assert sink.store == "A"
    got = _all_lookups(sink, urls)
    assert all(v == stored for v in got.values()), {k: len(v) for k, v in got.items()}
    assert seen and max(seen) <= NGINX_LINE_LIMIT


@pytest.mark.filterwarnings("ignore::DeprecationWarning")
def test_a_414_splits_the_chunk_instead_of_dropping_rows(real_sink_behind_nginx, monkeypatch, caplog):
    """A mis-sized budget (Supabase's, on A): nginx answers 414 and every lookup still
    returns every stored row, by splitting -- none answers None or drops a url."""
    sink, urls, stored, seen = real_sink_behind_nginx
    monkeypatch.setattr(supabase_sync, "_MAX_QUERY_URL_CHARS_A", supabase_sync._MAX_QUERY_URL_CHARS)
    with caplog.at_level(logging.WARNING, logger="news_hunter.supabase_sync"):
        got = _all_lookups(sink, urls)
    assert any(line > NGINX_LINE_LIMIT for line in seen)          # 414s really happened
    assert all(v == stored for v in got.values()), {k: len(v) for k, v in got.items()}
    assert any("divido em duas" in r.getMessage() for r in caplog.records)


class _Refusing:
    """news_articles client whose select raises `exc` for any chunk containing `bad`."""

    def __init__(self, exc, bad=None):
        self.exc, self.bad, self.selects = exc, bad, 0

    def table(self, _name):
        outer = self

        class _Q:
            def select(self, _cols):
                return self

            def in_(self, _col, chunk):
                self.chunk = list(chunk)
                return self

            def neq(self, *_a):
                return self

            def execute(self):
                outer.selects += 1
                if outer.bad is None or outer.bad in self.chunk:
                    raise outer.exc
                return _Res([{"url": u, "published_at": "2026-12-20T10:00:00+00:00"}
                             for u in self.chunk])
        return _Q()


def _sink_with(client):
    sink = supabase_sync._SupabaseSink.__new__(supabase_sync._SupabaseSink)
    sink.client, sink.table, sink.store = client, "news_articles", "A"
    return sink


def test_one_url_refused_on_its_own_still_fails_the_lookup():
    """Splitting never turns a refused url into "not stored" (that would re-stamp a date or
    null a translation): the url isolated and still refused fails the whole lookup."""
    from postgrest.exceptions import APIError

    urls = _latin_urls(40)
    client = _Refusing(APIError({"message": "x", "code": 414}), bad=urls[17])
    assert _sink_with(client)._existing_published_at(urls) is None
    assert client.selects <= 1 + 2 * 6                       # bisection, bounded


def test_a_database_error_is_not_split():
    from postgrest.exceptions import APIError

    client = _Refusing(APIError({"message": "boom", "code": 503}))
    assert _sink_with(client)._existing_published_at(_latin_urls(40)) is None
    assert client.selects == 1


# --------------------------------------------------------------------------- NIT 3: one door


def _create_client_sites():
    files = sorted((ROOT / "news_hunter").glob("*.py")) + sorted((ROOT / "scripts").glob("*.py"))
    files.append(ROOT / "news_hunter_service.py")
    for path in files:
        tree = ast.parse(path.read_text(encoding="utf-8"))
        stack: list[str] = []

        def visit(node):
            is_fn = isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
            if is_fn:
                stack.append(node.name)
            if isinstance(node, ast.Call):
                f = node.func
                name = f.id if isinstance(f, ast.Name) else f.attr if isinstance(f, ast.Attribute) else None
                if name == "create_client":
                    yield path.name, ".".join(stack)
            for child in ast.iter_child_nodes(node):
                yield from visit(child)
            if is_fn:
                stack.pop()

        yield from visit(tree)


def test_create_client_is_called_only_in_the_two_known_places():
    sites = sorted(_create_client_sites())
    assert ("supabase_sync.py", "_create_client") in sites
    assert {f for f, _ in sites} == {"supabase_sync.py", "refresh_brasil_energia_cookie.py"}, sites
    assert [s for s in sites if s[0] == "supabase_sync.py"] == [("supabase_sync.py", "_create_client")]


# --------------------------------------------------------------------------- NIT 4: scripts exit 2


SCRIPTS = ("backfill_snippets", "dedupe_canonical_urls", "repair_foreign_titles",
           "purge_keyword_sense_exclusions", "measure_source", "diagnose_date_credibility")


@pytest.mark.parametrize("script", SCRIPTS)
def test_scripts_exit_2_without_a_traceback_on_a_misconfigured_target(script):
    import os
    import subprocess

    env = {k: v for k, v in os.environ.items() if not k.startswith(("MARKET_DB_", "SUPABASE_"))}
    env.update(SUPABASE_URL=B_URL, SUPABASE_SERVICE_KEY=B_KEY, MARKET_DB_TARGET="vm",
               MARKET_DB_NEWS_KEY=A_KEY, PYTHONPATH=str(ROOT), PYTHONIOENCODING="utf-8")
    proc = subprocess.run([sys.executable, "-m", f"scripts.{script}"], cwd=ROOT, env=env,
                          capture_output=True, text=True, encoding="utf-8", timeout=120)
    out = proc.stdout + proc.stderr
    assert proc.returncode == 2, out
    assert "database target misconfigured: MARKET_DB_TARGET=vm needs MARKET_DB_URL" in out, out
    assert "Traceback" not in out and A_KEY not in out, out


def test_run_cli_also_catches_a_late_config_error():
    def _main():
        raise DbConfigError("MARKET_DB_TARGET=vm needs MARKET_DB_URL")

    assert db_clients.run_cli(_main) == 2
