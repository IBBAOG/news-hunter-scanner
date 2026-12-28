"""The two paths to database A (news_hunter/market_route.py), with the REAL supabase-py client.

Pinned here:
* the incident: Vercel answering 503 "The deployment is currently unavailable" to everything.
  With the direct path every row is saved; without it the push saves nothing (the control);
* direct first, /db only when the direct door does not open: no connection, an answer that did not
  come from PostgREST (a redirect and a 200 page included), or a connection that breaks twice on
  one request; then /db for the rest of the process, and the scan says direct_path=down without
  touching its exit code;
* no redirect is followed on either path;
* the database's own answers (JSON errors, 429, 414, read timeouts) are never replayed on /db;
* the origin (name and path secret) never reaches a log record, an exception, a traceback, a
  repr or stdout, at any log level, in any of those cases;
* no MARKET_DB_DIRECT_ORIGIN = no custom client at all; a malformed one stops the run with exit
  2 and without its value.
"""
from __future__ import annotations

import http.server
import json
import logging
import socket
import threading
import traceback
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import httpx
import pytest

import news_hunter_service as service
from news_hunter import db_clients, market_route, store, supabase_sync
from news_hunter.db_clients import DbConfigError

SECRET = "Zq7" + "x9K2" * 7 + "p"            # 32 characters, the edge's shape
EDGE = "edge.example-vm.test"
ORIGIN = f"https://{EDGE}/{SECRET}"
A_URL = "https://oilandgasdata.vercel.app/db"
A_KEY = "eyJhbGciOiJIUzI1NiJ9.eyJyb2xlIjoieCJ9.c2lnbmF0dXJlLXNpZ25hdHVyZQ"
ENV = {
    "SUPABASE_URL": "https://b-project.supabase.co", "SUPABASE_SERVICE_KEY": A_KEY,
    "MARKET_DB_TARGET": "vm", "MARKET_DB_URL": A_URL, "MARKET_DB_NEWS_KEY": A_KEY,
}
PAUSED = "The deployment is currently unavailable"


def _json(status, data=None):
    return httpx.Response(status, json=[] if data is None else data)


class _Path(httpx.BaseTransport):
    """One path to A: records what it was sent and answers with `behave(request)`."""

    def __init__(self, behave):
        self.behave, self.requests, self.bodies, self.closed = behave, [], [], False

    def handle_request(self, request):
        self.requests.append(request)
        self.bodies.append(b"".join(request.stream))
        return self.behave(request)

    def close(self):
        self.closed = True


def _then(*behaviours):
    """One behaviour per request, the last one from then on."""
    left = list(behaviours)

    def behave(request):
        return (left.pop(0) if len(left) > 1 else left[0])(request)
    return behave


def _raise(exc):
    def behave(request):  # noqa: ARG001
        raise exc
    return behave


def _database(request):
    return _json(201 if request.method == "POST" else 200)


def _vercel_paused(request):  # noqa: ARG001
    return httpx.Response(503, text=PAUSED, headers={"content-type": "text/plain; charset=utf-8"})


def _article(i=0):
    now = datetime(2026, 12, 28, 12, 0, tzinfo=timezone.utc)
    return store.Article(url=f"https://example.com/{i}", domain="example.com", source_name="Example",
                         title=f"Oil {i}", snippet="Brent", published_at=now, found_at=now,
                         matched_keywords=["oil"])


@pytest.fixture
def paths(monkeypatch):
    """(direct, vercel) fakes under the real supabase-py client; set .behave to script them."""
    direct, vercel = _Path(_database), _Path(_database)
    real = market_route.MarketTransport.__init__
    monkeypatch.setattr(market_route.MarketTransport, "__init__",
                        lambda self, route: real(self, route, direct=direct, public=vercel))
    for name in (*ENV, "MARKET_DB_DIRECT_ORIGIN", supabase_sync.PUBLIC_WRITE_PING_ENV):
        monkeypatch.delenv(name, raising=False)
    for k, v in ENV.items():
        monkeypatch.setenv(k, v)
    monkeypatch.setenv("MARKET_DB_DIRECT_ORIGIN", ORIGIN)
    supabase_sync.reset_sink()
    yield direct, vercel
    supabase_sync.reset_sink()


@pytest.fixture
def everything(caplog, capsys):
    """Every log line (root at DEBUG), traceback and print of the test, as one string."""
    caplog.set_level(logging.DEBUG)

    def _text(*extra):
        out = capsys.readouterr()
        logged = [logging.Formatter("%(name)s %(message)s").format(r) for r in caplog.records]
        return "\n".join([*logged, out.out, out.err, *map(str, extra)])
    return _text


def _assert_hidden(text):
    assert SECRET not in text and EDGE not in text, "the edge origin leaked"


# ------------------------------------------------------------------ the incident

def test_vercel_paused_and_every_row_is_still_saved(paths, everything):
    direct, vercel = paths
    vercel.behave = _vercel_paused
    assert supabase_sync.push_new([_article(i) for i in range(3)]) == 3
    assert supabase_sync.existing_dates(["https://example.com/0"]).unavailable in (None, "")
    assert not vercel.requests
    assert [r.method for r in direct.requests] == ["POST", "GET"]
    assert supabase_sync.direct_path_problem() is None
    _assert_hidden(everything(supabase_sync.get_sink().route))


def test_without_the_direct_path_the_same_outage_saves_nothing(paths, monkeypatch):
    """The control: this is what happened on 2026-12-24."""
    monkeypatch.delenv("MARKET_DB_DIRECT_ORIGIN")
    supabase_sync.reset_sink()
    sink = supabase_sync.get_sink()
    assert sink.route is None
    monkeypatch.setattr(sink.client.postgrest.session, "_transport", _Path(_vercel_paused))
    monkeypatch.setattr(sink.client.postgrest.session, "_mounts", {})
    assert supabase_sync.push_new([_article()]) == 0


# ------------------------------------------------------------------ what travels on each path

def test_the_direct_request_is_the_public_one_readdressed(paths):
    direct, _ = paths
    urls = ["https://example.com/a?b=1&c=ç", "https://attaqa.net/2026/12/28/نفط", 'https://x.com/"q"']
    supabase_sync.push_new([_article()])
    supabase_sync.existing_dates(urls)
    post, get = direct.requests
    assert (post.url.host, post.headers["host"]) == (EDGE, EDGE)
    assert post.url.path == f"/{SECRET}/rest/v1/news_articles"
    assert json.loads(direct.bodies[0])[0]["url"] == "https://example.com/0"
    assert post.headers["authorization"] == f"Bearer {A_KEY}"
    assert post.headers["user-agent"] == get.headers["user-agent"] == market_route.USER_AGENT
    assert "x-forwarded-for" not in post.headers      # edge_canary.py: not a Vercel line
    assert "resolution=merge-duplicates" in post.headers["prefer"]
    # the lookup keeps its short timeout, and no request waits 120 s for a dead address
    assert get.extensions["timeout"]["read"] == supabase_sync.LOOKUP_REQUEST_TIMEOUT
    assert get.extensions["timeout"]["connect"] == supabase_sync.LOOKUP_REQUEST_TIMEOUT
    assert post.extensions["timeout"]["read"] == supabase_sync.PUSH_REQUEST_TIMEOUT
    assert post.extensions["timeout"]["connect"] == market_route.CONNECT_TIMEOUT


def test_the_query_string_is_forwarded_byte_for_byte(paths):
    direct, vercel = paths
    urls = ["https://example.com/a?b=1&c=ç%20d", "https://attaqa.net/نفط"]
    supabase_sync.existing_dates(urls)
    supabase_sync.get_sink().route.give_up("test")
    supabase_sync.existing_dates(urls)
    assert direct.requests[0].url.raw_path == vercel.requests[0].url.raw_path.replace(
        b"/db/", f"/{SECRET}/".encode())


def test_push_timeout_is_supabase_pys_own_default():
    from postgrest.constants import DEFAULT_POSTGREST_CLIENT_TIMEOUT
    assert supabase_sync.PUSH_REQUEST_TIMEOUT == DEFAULT_POSTGREST_CLIENT_TIMEOUT


# ------------------------------------------------------------------ falling back to /db

HTML = {"content-type": "text/html"}
CLOSED_DOORS = {
    "refused": _raise(httpx.ConnectError(f"[Errno 111] refused {ORIGIN}")),
    "dns": _raise(httpx.ConnectError("[Errno -2] Name or service not known")),
    "tls": _raise(httpx.ConnectError(f"certificate is not valid for '{EDGE}'")),
    "blackhole": _raise(httpx.ConnectTimeout("timed out")),
    "rotated secret (nginx 404)": lambda r: httpx.Response(404, text="<html>404</html>", headers=HTML),
    "nginx 502": lambda r: httpx.Response(502, text="<html>502</html>", headers=HTML),
    "a 200 page": lambda r: httpx.Response(200, text="<html>welcome</html>", headers=HTML),
    "a 201 without a type": lambda r: httpx.Response(201, content=b"ok"),
    "redirect 301": lambda r: httpx.Response(301, text="<html>301</html>", headers={**HTML, "location": f"{ORIGIN}/x"}),
    "redirect 302, JSON": lambda r: httpx.Response(302, json={"to": "x"}, headers={"location": f"{ORIGIN}/x"}),
    "redirect 307, no body": lambda r: httpx.Response(307, headers={"location": f"https://{EDGE}/{SECRET}/y"}),
}


@pytest.mark.parametrize("door", CLOSED_DOORS)
def test_a_closed_direct_door_saves_through_db_once_and_for_all(paths, everything, door):
    direct, vercel = paths
    direct.behave = CLOSED_DOORS[door]
    assert supabase_sync.push_new([_article()]) == 1
    assert supabase_sync.push_new([_article(1)]) == 1
    supabase_sync.existing_dates(["https://example.com/0"])     # the lookup client shares the route
    assert len(direct.requests) == 1, "the dead path is asked once per process"
    assert [str(r.url).split("?")[0] for r in vercel.requests] == [f"{A_URL}/rest/v1/news_articles"] * 3
    assert json.loads(vercel.bodies[0])[0]["url"] == "https://example.com/0", "the body is sent again whole"
    assert supabase_sync.direct_path_problem()
    _assert_hidden(everything())


def test_both_paths_down_is_a_failed_push_that_names_no_origin(paths, everything):
    direct, vercel = paths
    direct.behave, vercel.behave = CLOSED_DOORS["refused"], _vercel_paused
    assert supabase_sync.push_new([_article()]) == 0
    text = everything()
    assert "503" in text
    _assert_hidden(text)


BREAKS = [httpx.RemoteProtocolError, httpx.ReadError, httpx.WriteError]


@pytest.mark.parametrize("exc", BREAKS)
def test_a_dropped_connection_is_retried_direct_even_with_vercel_down(paths, everything, exc):
    direct, vercel = paths
    vercel.behave = _vercel_paused
    direct.behave = _then(_raise(exc(f"Server disconnected {ORIGIN}")), _database)
    assert supabase_sync.push_new([_article()]) == 1
    assert len(direct.requests) == 2 and not vercel.requests
    assert direct.bodies[0] == direct.bodies[1] and json.loads(direct.bodies[1])[0]["url"] == "https://example.com/0"
    assert supabase_sync.direct_path_problem() is None
    _assert_hidden(everything())


@pytest.mark.parametrize("exc", BREAKS)
def test_a_request_that_breaks_twice_goes_through_db_and_is_reported(paths, everything, exc):
    direct, vercel = paths
    direct.behave = _raise(exc(f"Server disconnected {ORIGIN}"))
    assert supabase_sync.push_new([_article()]) == 1
    assert supabase_sync.push_new([_article(1)]) == 1
    assert len(direct.requests) == 2 and len(vercel.requests) == 2
    assert supabase_sync.direct_path_problem() == f"{exc.__name__}, twice on one request"
    _assert_hidden(everything())


def test_the_retry_opens_a_new_connection():
    """Real sockets. Two requests at once leave two idle connections in the pool; the server answers one
    request per connection and hangs up on a second one. A retry from the pool would take the other
    idle connection and break again."""
    accepted, listener = [], socket.create_server(("127.0.0.1", 0))
    together = threading.Barrier(2)

    def one(conn, n):
        with conn:
            conn.recv(65536)
            if n <= 2:
                together.wait(10)          # both requests are in flight: neither can reuse the other's
            conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n[]")
            conn.recv(65536)               # kept idle; hangs up when a second request comes

    def serve():
        while True:
            try:
                conn, _ = listener.accept()
            except OSError:
                return
            accepted.append(conn)
            threading.Thread(target=one, args=(conn, len(accepted)), daemon=True).start()
    threading.Thread(target=serve, daemon=True).start()
    route, vercel = market_route.Route(f"http://127.0.0.1:{listener.getsockname()[1]}/{SECRET}", A_URL), _Path(_database)
    try:
        with httpx.Client(transport=market_route.MarketTransport(route, public=vercel), timeout=20) as client:
            def ask():
                return client.get(f"{A_URL}/rest/v1/news_articles").json()
            with ThreadPoolExecutor(2) as pool:
                assert [f.result() for f in [pool.submit(ask), pool.submit(ask)]] == [[], []]
            assert len(accepted) == 2
            assert ask() == []
        assert route.down is None and not vercel.requests and len(accepted) == 3
    finally:
        listener.close()


# ------------------------------------------------------------------ redirects

def test_no_redirect_is_followed_and_a_redirected_post_is_no_save(paths, everything):
    """httpx would send a 301 POST again as a GET, whose 200 reads like a save, and log its url."""
    direct, vercel = paths
    direct.behave = CLOSED_DOORS["redirect 301"]
    vercel.behave = lambda r: httpx.Response(308, headers={"location": f"https://{EDGE}/{SECRET}/rest/v1/news_articles"})
    assert supabase_sync.push_new([_article()]) == 0
    assert [r.method for r in (*direct.requests, *vercel.requests)][:2] == ["POST", "POST"]
    assert all(str(r.url).startswith(A_URL + "/rest/v1/") and r.method == "POST" for r in vercel.requests)
    assert supabase_sync.direct_path_problem() == "HTTP 301, not from PostgREST"
    logged = everything()
    assert "HTTP Request: GET" not in logged
    _assert_hidden(logged)


def test_the_clients_of_a_follow_no_redirect(paths):
    assert supabase_sync.get_sink().client.postgrest.session.follow_redirects is False


def test_the_public_base_is_compared_as_httpx_writes_it(paths):
    direct, vercel = paths
    client = httpx.Client(transport=market_route.MarketTransport(
        market_route.Route(ORIGIN, "https://OilAndGasData.vercel.app:443/db/")))
    assert client.get(f"{A_URL}/rest/v1/news_articles").status_code == 200
    assert len(direct.requests) == 1 and not vercel.requests


def test_a_request_outside_the_public_base_is_reported(paths):
    _, vercel = paths
    route = market_route.Route(ORIGIN, "https://other.example/db")
    client = httpx.Client(transport=market_route.MarketTransport(route))
    assert client.get(f"{A_URL}/rest/v1/news_articles").status_code == 200
    assert len(vercel.requests) == 1 and route.down == "a request outside MARKET_DB_URL"


def test_an_empty_2xx_is_postgrests_minimal_answer(paths):
    direct, vercel = paths
    direct.behave = lambda r: httpx.Response(204)
    client = httpx.Client(transport=market_route.MarketTransport(route := market_route.Route(ORIGIN, A_URL)))
    assert client.delete(f"{A_URL}/rest/v1/news_articles?url=eq.x").status_code == 204
    assert route.down is None and not vercel.requests


# ------------------------------------------------------------------ the database's own answers

@pytest.mark.parametrize("answer", [
    lambda r: _json(503, {"code": "PGRST001", "message": "no connection", "details": None, "hint": None}),
    lambda r: _json(404, {"code": "PGRST205", "message": "no table", "details": None, "hint": None}),
    lambda r: _json(401, {"code": "PGRST301", "message": "bad JWT", "details": None, "hint": None}),
    lambda r: httpx.Response(429, text="<html>429</html>", headers=HTML),
    lambda r: httpx.Response(414, text="<html>414</html>", headers=HTML),
    _raise(httpx.ReadTimeout(f"timed out {ORIGIN}")),
])
def test_the_databases_answer_is_never_replayed_on_db(paths, everything, answer):
    direct, vercel = paths
    direct.behave = answer
    assert supabase_sync.push_new([_article()]) == 0
    assert direct.requests and not vercel.requests
    assert supabase_sync.direct_path_problem() is None
    _assert_hidden(everything())


def test_a_traceback_of_a_timeout_names_no_origin(paths):
    direct, _ = paths
    direct.behave = _raise(httpx.ReadTimeout(f"timed out {ORIGIN}"))
    client = supabase_sync.get_sink().client
    with pytest.raises(httpx.ReadTimeout) as err:
        client.table("news_articles").select("url").execute()
    _assert_hidden("".join(traceback.format_exception(type(err.value), err.value, err.value.__traceback__)))
    _assert_hidden(repr(err.value.request) + str(err.value.request.url))


# ------------------------------------------------------------------ real sockets, root at DEBUG

class _Edge(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    seen: list[str] = []

    def do_GET(self):  # noqa: N802
        type(self).seen.append(self.path)
        body = b"[]"
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass


def test_a_real_request_logged_at_debug_names_no_origin(everything):
    """The transports of production over a loopback socket: httpx, httpcore and h11 log as they like."""
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Edge)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        port = server.server_address[1]
        route = market_route.Route(f"http://127.0.0.1:{port}/{SECRET}", A_URL)
        with market_route.http_client(route, 10) as client:
            r = client.get(f"{A_URL}/rest/v1/news_articles", params={"select": "url"})
        assert r.json() == [] and str(r.url) == f"{A_URL}/rest/v1/news_articles?select=url"
        assert _Edge.seen == [f"/{SECRET}/rest/v1/news_articles?select=url"]
        text = everything(repr(r), repr(r.request), repr(route))
        assert "HTTP Request: GET https://oilandgasdata.vercel.app/db" in text, "httpx's line was captured"
        assert SECRET not in text and str(port) not in text
    finally:
        server.shutdown()


def test_a_real_refused_connection_falls_back(everything):
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    route = market_route.Route(f"http://127.0.0.1:{port}/{SECRET}", A_URL)
    vercel = _Path(_database)
    client = httpx.Client(transport=market_route.MarketTransport(route, public=vercel), timeout=3)
    assert client.get(f"{A_URL}/rest/v1/news_articles").status_code == 200
    assert route.down == "ConnectError" and len(vercel.requests) == 1
    assert SECRET not in everything()


# ------------------------------------------------------------------ configuration and exit codes

@pytest.mark.parametrize("bad", [
    f"http://{EDGE}/{SECRET}", f"{ORIGIN}/rest/v1", f"https://{EDGE}", f"https://{EDGE}/{SECRET}x",
    SECRET, f"{ORIGIN}?a=1", f"https://user:pw@{EDGE}/{SECRET}", f"https://edge..test/{SECRET}",
    f"https://-edge.test/{SECRET}", f"https://edge/{SECRET}", f"https://{'a' * 64}.test/{SECRET}",
])
def test_a_malformed_origin_stops_the_run_without_its_value(paths, monkeypatch, everything, bad):
    monkeypatch.setenv("MARKET_DB_DIRECT_ORIGIN", bad)
    supabase_sync.reset_sink()
    with pytest.raises(DbConfigError) as err:
        supabase_sync.get_sink()
    assert service.main() == 2
    _assert_hidden(everything(err.value))


def test_the_origin_is_read_only_under_vm():
    env = dict(ENV, MARKET_DB_TARGET="supabase", MARKET_DB_DIRECT_ORIGIN="not even a url")
    assert db_clients.resolve(env).news.store == "B"


def test_describe_and_reprs_hide_the_origin():
    targets = db_clients.resolve(dict(ENV, MARKET_DB_DIRECT_ORIGIN=ORIGIN + "/"))
    assert targets.news.direct == ORIGIN
    _assert_hidden(repr(targets) + db_clients.describe(targets))
    assert "direct path first" in db_clients.describe(targets)


TRIPPED = {"stage_stats": "tripped"}


@pytest.mark.parametrize("result, code", [
    ({}, 0),
    ({"errors": ["fatal: save wrote 0 of 3 rows"]}, service.FATAL_EXIT),
    ({"gnews_blocked": {"state": "tripped", "reason": "429", "until": None}}, service.GNEWS_BLOCKED_EXIT),
    (TRIPPED, service.ZERO_YIELD_EXIT),
])
@pytest.mark.parametrize("down", [False, True])
def test_the_direct_path_never_changes_the_exit_code(paths, everything, monkeypatch, tmp_path, result, code, down):
    out = tmp_path / "github_output"
    out.write_text("before=1\n", encoding="utf-8")
    monkeypatch.setenv("GITHUB_OUTPUT", str(out))
    monkeypatch.setattr("news_hunter.zero_yield.violations", lambda stats: ["rss: 0 of 90"] if stats else [])
    sink = supabase_sync.get_sink()
    if down:
        sink.route.give_up("ConnectError")
    assert service._zero_yield_exit(result) == code
    assert out.read_text(encoding="utf-8") == "before=1\n" + ("direct_path=down\n" if down else "")
    text = everything()
    assert ("DIRECT-PATH" in text) == down
    _assert_hidden(text)


@pytest.mark.parametrize("where", [None, "no-such-dir/file"])
def test_without_a_usable_github_output_the_scan_still_ends(paths, everything, monkeypatch, tmp_path, where):
    monkeypatch.delenv("GITHUB_OUTPUT", raising=False)
    if where:
        monkeypatch.setenv("GITHUB_OUTPUT", str(tmp_path / where))
    supabase_sync.get_sink().route.give_up("ConnectError")
    assert service._zero_yield_exit({}) == 0
    assert "DIRECT-PATH the direct path" in everything()


def test_a_lost_second_batch_is_not_reported_as_saved(paths, everything, monkeypatch):
    """The first batch is saved direct, then the direct path dies with Vercel down: one line says the path
    was given up, and it claims nothing about the rows."""
    direct, vercel = paths
    monkeypatch.setenv("GITHUB_OUTPUT", "")
    vercel.behave = _vercel_paused
    assert supabase_sync.push_new([_article()]) == 1
    direct.behave = CLOSED_DOORS["refused"]
    assert supabase_sync.push_new([_article(1)]) == 0
    service._zero_yield_exit({})
    line = next(ln for ln in everything().splitlines() if "DIRECT-PATH" in ln)
    assert "sent to Vercel's /db" in line and "not by this one" in line
    assert "went through" not in line and "saved its rows" not in line
