"""How a request to database A leaves the runner: straight to the VM's edge, or through Vercel.

Incident 2026-12-24 -> 28: every write to A went through MARKET_DB_URL
(https://oilandgasdata.vercel.app/db, a Vercel rewrite to the VM). Vercel paused the site's
projects, answered `503 The deployment is currently unavailable` to everything for 3.5 days, and
~1,000 scans saved nothing while the VM was healthy.

With the secret MARKET_DB_DIRECT_ORIGIN set (https://<edge name>/<32-char path secret>, the same
origin Vercel rewrites to), each request goes to:

  1. direct   <MARKET_DB_DIRECT_ORIGIN>/rest/v1/...   no Vercel in the way
  2. vercel   MARKET_DB_URL/rest/v1/...               only when the direct door does not open

`/db` is second, not first: it ends at the same edge, so it survives nothing the direct path does
not, except a direct origin that is wrong or out of date (a rotated path secret, a DNS name that
does not resolve here). The site exercises /db all day; a direct path kept for emergencies would
rot unseen. Unset = the client is built exactly as before this module existed.

"The door does not open" = no connection (refused, DNS, TLS, connect timeout); an answer that is
not PostgREST's, which is JSON or an empty 2xx (an HTML 404/502, a redirect, a 200 page: something
in front of it answered, and nothing was saved); or a connection that breaks twice on one request.
The first break (nginx closing an idle keep-alive) is retried once on a new direct connection. A
closed door stays closed for the rest of the process, and news_hunter_service.py reports it
(direct_path=down, the scan's second step). PostgREST's own errors, 400/413/414/429 and read
timeouts are the database's answer and are never retried here. A replay, direct or on /db, is
safe: every write of this repo is an upsert on url, or an update/delete by url.

THE SECRET. This repository and its logs are public, and httpx logs every request url. So the
origin never enters an httpx.Request the rest of the program can see: supabase-py, httpx's log
line and every httpx / postgrest exception carry the public MARKET_DB_URL form, and only
MarketTransport, under httpx's logging, builds the real url. Errors from below are re-raised with
the origin scrubbed out. The direct leg speaks HTTP/1.1 (hpack logs request paths at DEBUG).
No redirect is ever followed: a Location on the edge's name would become a visible httpx.Request,
and httpx turns a redirected POST into a GET, which reads like a save.
"""
from __future__ import annotations

import logging
import threading
from collections import Counter
from urllib.parse import urlsplit

import httpx

log = logging.getLogger(__name__)

#: A blackholed address must not spend postgrest's 120 s default on every request.
CONNECT_TIMEOUT = 5.0
#: Tells the scanner from the site in the edge's access log (SectorData edge_canary.py).
USER_AGENT = "news-hunter-scanner"
#: Non-JSON errors that are about the request itself: /db would meet the same nginx limits.
_ABOUT_THE_REQUEST = frozenset({400, 413, 414, 429})


class Route:
    """The two paths to A, shared by every client of one process."""

    def __init__(self, direct_origin: str, public_base: str) -> None:
        self._direct = direct_origin.rstrip("/")
        self._public = str(httpx.URL(public_base)).rstrip("/")     # as httpx writes request urls
        parts = urlsplit(self._direct)
        self._host = parts.netloc
        self._hidden = (self._direct, parts.path.strip("/"), parts.netloc)
        self._lock = threading.Lock()
        self.down: str | None = None      # why the direct path was given up, None = in use
        self.sent: Counter[str] = Counter()

    def __repr__(self) -> str:
        return f"Route(direct={'down' if self.down else 'up'}, sent={dict(self.sent)})"

    def scrub(self, text: str) -> str:
        for value in self._hidden:
            if value:
                text = text.replace(value, "<edge>")
        return text

    def give_up(self, reason: str) -> None:
        with self._lock:
            if self.down is not None:
                return
            self.down = reason
        log.warning("direct path to the market database failed (%s): this run asks /db from here on", reason)

    def count(self, path: str) -> None:
        with self._lock:
            self.sent[path] += 1

    def direct_request(self, request: httpx.Request) -> httpx.Request | None:
        """`request` readdressed to the edge, or None when it is not under the public base."""
        url = str(request.url)
        if not url.startswith(self._public + "/"):
            return None
        headers = request.headers.copy()
        headers["Host"] = self._host
        ext = dict(request.extensions)
        timeout = dict(ext.get("timeout") or {})
        connect = timeout.get("connect")
        timeout["connect"] = CONNECT_TIMEOUT if connect is None else min(connect, CONNECT_TIMEOUT)
        ext["timeout"] = timeout
        return httpx.Request(request.method, self._direct + url[len(self._public):],
                             headers=headers, stream=request.stream, extensions=ext)


def _door_refused(response: httpx.Response) -> bool:
    """True when something other than PostgREST gave this (already read) answer."""
    if 300 <= response.status_code < 400:     # PostgREST never redirects, whatever the type says
        return True
    if (response.status_code in _ABOUT_THE_REQUEST
            or "json" in response.headers.get("content-type", "").lower()):
        return False
    return not response.is_success or bool(response.content)


class MarketTransport(httpx.BaseTransport):
    """Direct first, MARKET_DB_URL second (module docstring)."""

    def __init__(self, route: Route, direct: httpx.BaseTransport | None = None,
                 public: httpx.BaseTransport | None = None) -> None:
        self.route = route
        self._direct = direct or httpx.HTTPTransport(http2=False)
        # Keeps no connection: a retry on it always opens a new one.
        self._direct_new = direct or httpx.HTTPTransport(
            http2=False, limits=httpx.Limits(max_keepalive_connections=0))
        self._public = public or httpx.HTTPTransport(http2=True)

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        request.read()                       # a body that can be sent a second time
        request.headers["User-Agent"] = USER_AGENT
        if self.route.down is None:
            response = self._try_direct(request)
            if response is not None:
                self.route.count("direct")
                return response
        self.route.count("vercel")
        return self._public.handle_request(request)

    def _try_direct(self, request: httpx.Request) -> httpx.Response | None:
        """The database's answer over the direct path, or None once that path is given up."""
        inner = self.route.direct_request(request)
        if inner is None:
            self.route.give_up("a request outside MARKET_DB_URL")
            return None
        broke = ""
        for transport in (self._direct, self._direct_new):
            try:
                response = transport.handle_request(inner)
                response.read()
            except (httpx.ConnectError, httpx.ConnectTimeout) as e:
                self.route.give_up(type(e).__name__)
                return None
            except httpx.TimeoutException as e:
                # The database is slow, and it is the same one behind /db: the caller's to judge.
                raise type(e)(self.route.scrub(str(e))) from None
            except httpx.TransportError as e:
                broke = type(e).__name__
                log.info("direct path: %s on a request", broke)
                continue
            if _door_refused(response):
                self.route.give_up(f"HTTP {response.status_code}, not from PostgREST")
                return None
            return response
        self.route.give_up(f"{broke}, twice on one request")
        return None

    def close(self) -> None:
        self._direct.close()
        self._direct_new.close()
        self._public.close()


def http_client(route: Route, timeout: float) -> httpx.Client:
    """The httpx client supabase-py uses for A (ClientOptions.httpx_client)."""
    # Below httpx's own log line nothing may describe a request, at any root level.
    for name in ("httpcore", "hpack", "h2"):
        logging.getLogger(name).setLevel(logging.WARNING)
    return httpx.Client(transport=MarketTransport(route), timeout=timeout, follow_redirects=False)
