"""Which database each kind of scanner traffic talks to (SectorData vm-selfhost split,
docs/supabase/vm-selfhost/02-host.md § 4.4 in IBBAOG/SectorData).

  A = the MARKET database on the Oracle A1 (Postgres 17 + PostgREST, the same /rest/v1 API),
      reached from a GitHub-hosted runner through https://oilandgasdata.vercel.app/db
  B = the SectorData Supabase project

Two kinds of traffic:

  news     every read and write of `news_articles` (supabase_sync, store, translation_retry,
           scripts/*): A when MARKET_DB_TARGET=vm, else B
  state    everything else: the keyword reads of store.get_config()
           (get_default_news_keywords_with_flags, get_nh_scanner_keyword_pairs and their table
           fallbacks): always B. refresh_brasil_energia_cookie builds its own B client.

Environment:
    SUPABASE_URL, SUPABASE_SERVICE_KEY   B, unchanged
    MARKET_DB_TARGET      unset or "supabase": both kinds go to B, exactly as before this
                          module existed (one client; B unset = the scanner's local mode, no
                          client at all). "vm": news goes to A
    MARKET_DB_URL         A's base URL WITHOUT /rest/v1 (supabase-py appends it):
                          GitHub-hosted https://oilandgasdata.vercel.app/db, the VM's own jobs
                          http://127.0.0.1:54321 (plain http only for 127.0.0.1, localhost, ::1)
    MARKET_DB_NEWS_KEY    JWT of A's dedicated `news_writer` role (SELECT/INSERT/UPDATE/DELETE on
                          news_articles, no TRUNCATE), never A's service_role key
    MARKET_DB_DIRECT_ORIGIN  optional SECRET, https://<edge name>/<32-char path secret>: requests to
                          A go straight to the VM's edge and through MARKET_DB_URL only when that
                          door does not open (news_hunter/market_route.py). Unset = MARKET_DB_URL only

Same rule as SectorData's scripts/utils/db_clients.py: with MARKET_DB_TARGET=vm a missing or
malformed MARKET_DB_* variable is an error (DbConfigError), never a quiet fallback to B, because
a write meant for A must not land in B. Under vm, B is required too (the keyword set comes from
B; without it the scan would match against config.DEFAULT_KEYWORDS while writing to A).
Nothing here prints a key: Endpoint hides it from repr and no message carries a value.
Scripts enter through run_cli(main): a DbConfigError ends them with exit 2 and its message,
no traceback.
"""
from __future__ import annotations

import logging
import os
import re
from dataclasses import dataclass, field
from typing import Callable, Mapping, Optional
from urllib.parse import urlsplit

log = logging.getLogger(__name__)

#: Hosts MARKET_DB_URL may name over plain http (the VM's own jobs on loopback);
#: anything else must be https (the JWT travels in a header).
LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})

TARGET_SUPABASE = "supabase"
TARGET_VM = "vm"

TARGET_ENV = "MARKET_DB_TARGET"
MARKET_URL_ENV = "MARKET_DB_URL"
NEWS_KEY_ENV = "MARKET_DB_NEWS_KEY"
DIRECT_ORIGIN_ENV = "MARKET_DB_DIRECT_ORIGIN"
#: https://<name>/<path secret>, the exact shape of SectorData's `install_edge.sh print-origin`.
_LABEL = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"     # SectorData scripts/infra/edge/edge_probe.py NAME_RE
DIRECT_ORIGIN_RX = re.compile(rf"https://{_LABEL}(?:\.{_LABEL})+/[A-Za-z0-9]{{32}}")
STATE_URL_ENV = "SUPABASE_URL"
STATE_KEY_ENV = "SUPABASE_SERVICE_KEY"


class DbConfigError(RuntimeError):
    """The environment does not name a usable database."""


@dataclass(frozen=True)
class Endpoint:
    store: str                              # "A" (the A1) or "B" (Supabase)
    url: str                                # base URL handed to create_client (no /rest/v1)
    key: str = field(repr=False)
    direct: str = field(default="", repr=False)   # A only: the edge origin, "" = url only


@dataclass(frozen=True)
class Targets:
    """Resolved endpoints. `news` and `state` are the SAME object under the default target,
    and both are None in local mode (default target, B not configured)."""
    target: str
    news: Optional[Endpoint]
    state: Optional[Endpoint]


def _env(env: Optional[Mapping[str, str]], name: str) -> str:
    src = os.environ if env is None else env
    return (src.get(name) or "").strip()


def market_target(env: Optional[Mapping[str, str]] = None) -> str:
    raw = _env(env, TARGET_ENV).lower()
    if raw in ("", TARGET_SUPABASE):
        return TARGET_SUPABASE
    if raw == TARGET_VM:
        return TARGET_VM
    raise DbConfigError(
        f"{TARGET_ENV}={raw!r}: want '{TARGET_SUPABASE}' (or unset) or '{TARGET_VM}'"
    )


def _market_base_url(raw: str) -> str:
    url = raw.rstrip("/")
    try:
        parts = urlsplit(url)
        host = (parts.hostname or "").lower()
    except ValueError:
        raise DbConfigError(f"{MARKET_URL_ENV} is not a valid URL") from None
    if parts.scheme == "http":
        if host not in LOOPBACK_HOSTS:
            raise DbConfigError(
                f"{MARKET_URL_ENV} must be https (plain http only for 127.0.0.1, localhost, ::1)"
            )
    elif parts.scheme != "https" or not host:
        raise DbConfigError(f"{MARKET_URL_ENV} must be an http(s) URL")
    if url.endswith("/rest/v1"):
        raise DbConfigError(
            f"{MARKET_URL_ENV} must be the base URL, without /rest/v1 (supabase-py appends it)"
        )
    return url


def _direct_origin(raw: str) -> str:
    """MARKET_DB_DIRECT_ORIGIN, or DbConfigError without its value (it holds a path secret)."""
    origin = raw.rstrip("/")
    if origin and not DIRECT_ORIGIN_RX.fullmatch(origin):
        raise DbConfigError(
            f"{DIRECT_ORIGIN_ENV} is malformed ({len(raw)} characters): want https://<name>/<32 letters "
            "or digits>, without /rest/v1"
        )
    return origin


def state_endpoint(env: Optional[Mapping[str, str]] = None) -> Optional[Endpoint]:
    """B, read exactly as the scanner always read it: stripped, no other validation.
    None when either variable is missing (the scanner's local mode)."""
    url, key = _env(env, STATE_URL_ENV), _env(env, STATE_KEY_ENV)
    if not url or not key:
        return None
    return Endpoint("B", url, key)


def resolve(env: Optional[Mapping[str, str]] = None) -> Targets:
    """The endpoints of both kinds of traffic, or DbConfigError.

    Default target: news is state (the same B endpoint or None), and no MARKET_DB_* variable
    is read beyond MARKET_DB_TARGET. vm: news is A and both A and B must be configured.
    """
    target = market_target(env)
    state = state_endpoint(env)
    if target == TARGET_SUPABASE:
        return Targets(target, state, state)
    url, key = _env(env, MARKET_URL_ENV), _env(env, NEWS_KEY_ENV)
    missing = [n for n, v in ((MARKET_URL_ENV, url), (NEWS_KEY_ENV, key)) if not v]
    if missing:
        raise DbConfigError(
            f"{TARGET_ENV}=vm needs {' and '.join(missing)} (no fallback to Supabase)"
        )
    if state is None:
        raise DbConfigError(
            f"{TARGET_ENV}=vm still reads the keywords from Supabase: "
            f"{STATE_URL_ENV} and {STATE_KEY_ENV} are required"
        )
    direct = _direct_origin(_env(env, DIRECT_ORIGIN_ENV))
    return Targets(target, Endpoint("A", _market_base_url(url), key, direct), state)


def describe(targets: Targets) -> str:
    """One log line naming where each kind of traffic goes (URLs only, never a key)."""
    def _one(ep: Optional[Endpoint]) -> str:
        if ep is None:
            return "none (local mode)"
        return f"{ep.store} {ep.url}" + (" (direct path first)" if ep.direct else "")

    return (f"target={targets.target}: news_articles -> {_one(targets.news)}; "
            f"keywords -> {_one(targets.state)}")


def run_cli(main: Callable[[], int]) -> int:
    """Entry point of a script that touches news_articles (`sys.exit(run_cli(main))`): the
    target is resolved before main() runs, so a misconfigured one ends the script with exit 2
    and the DbConfigError message before anything is fetched, never with a traceback (and the
    same for a DbConfigError raised later from get_sink())."""
    try:
        resolve()
        return main()
    except DbConfigError as e:
        log.error("database target misconfigured: %s", e)
        return 2
