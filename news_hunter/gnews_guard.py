"""Google News decoder guard: resolved-link cache, pending carry-over, block backoff.

Why this exists (2026-12-16, the scanner's move to the Oracle A1): every scan
decoded EVERY Google News wrapper still in its 24 h window again (`cache_hit=0`
on every run, 250-300 decodes every 5 min, 2-3 requests to Google each). On
GitHub-hosted runners each run had a fresh IP, so that volume was never seen by
Google as one client. From the A1's single static IP it was: the first page of
every decode answered 429 (the decoder's fallback page still worked), and at
12:40 UTC the IP was hard-blocked (`google.com/sorry`), `resolve=308(ok=0)`.

Three parts, all in this module:

* DECODER_BREAKER (process-wide): counts the decoder's final answers. A run of
  THROTTLE_RUN throttled answers (429, or a 403 / 503 from Google: a block
  does not always say 429), a high throttled share, or a single `sorry`
  redirect opens it mid-scan; at the end of a scan without a single decode it
  also opens on ALL_THROTTLED_MIN throttled answers, or on NO_ANSWER_TRIP
  calls Google never answered (timeouts, transport errors). An open breaker
  makes `_resolve_google_news_url` raise GNewsDeferred without touching Google,
  so the rest of the scan's wrappers are deferred instead of hammering a
  blocked IP.
* GNewsState (one JSON file in the scanner user's cache dir, shared by both
  runner instances): `resolved` maps a wrapper's article id to its publisher
  url (each wrapper is decoded ONCE, pruned after 72 h); `pending` keeps the
  wrappers deferred by the breaker, the hold, the per-scan budget or the
  resolve deadline, with what the pipeline needs to finish them on the next
  scan, which submits them first (expired ones -- older than PENDING_TTL_S or
  out of the window -- are dropped AND counted there, zero_yield's
  gnews_pending_expired); `block` holds the decoder after a trip
  (BLOCK_BASE_MIN, doubled per consecutive tripped scan up to BLOCK_MAX_MIN),
  so the next scans do not each send their first burst into a blocked IP;
  `pace` paces the decodes (AIMD, PACE_FLOOR..DECODES_PER_SCAN per scan, see
  the constants) so a lifted hold or a long queue is drained gently;
  `undecodable` remembers for UNDECODABLE_TTL_S the wrappers Google itself
  answered it cannot decode, so they are not re-sent every scan while they
  stay in the feed.
* the scan result carries `gnews_blocked` while the breaker tripped or the
  hold is on; news_hunter_service turns it into GNEWS_BLOCKED_EXIT (4) and a
  `::error title=Google News decoder blocked::` annotation: the run is red
  (an outage), distinct from the zero-yield exit (3).

The state file is written atomically (temp file + os.replace, 0600) under an
exclusive flock, merged with what is on disk at save time (another job may
have written since this one loaded it). No state dir (unwritable HOME) = the
guard still works in memory for the scan; nothing carries over.

EPHEMERAL MODE (mode(); NEWS_HUNTER_GNEWS_GUARD=ephemeral, the default on a
GitHub-hosted runner, RUNNER_ENVIRONMENT=github-hosted): the scanner went back
to GitHub-hosted runners on 2026-12-16 (a fresh VM and a fresh IP per run, as
before the A1). The state, the hold and the pacing are about ONE static IP
across scans, so on a fresh IP they only cost throughput: a persisted hold
would idle a healthy new IP, the paced budget (30 on a fresh state) would cap
a run that decoded ~300 wrappers before. So nothing is read or written, no
budget caps the run (UNPACED_BUDGET; the per-domain cap and the resolve
deadline of pipeline.run_search bound it, as before the guard), no hold is
kept; this run's breaker still trips on Google's 429s / `sorry` and skips the
rest of THIS run's wrappers (exit 4), the next run starts clean.
"""
from __future__ import annotations

import json
import logging
import os
import re
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from urllib.parse import urlparse

from .private_file import atomic_private_write

try:  # POSIX only; the tests also run on Windows, where the lock is a no-op.
    import fcntl
except ImportError:  # pragma: no cover - Windows
    fcntl = None  # type: ignore[assignment]

log = logging.getLogger(__name__)

STATE_FILE = "gnews_state.json"
LOCK_FILE = "gnews_state.lock"
STATE_VERSION = 1

#: Consecutive throttled decoder answers (429 / 403 / 503) that open the breaker.
THROTTLE_RUN = 5
#: ... or, interleaved with successes, this many throttled answers that are at
#: least half of the answers (1 OK in 4 never builds a run of 5, yet it is
#: throttling).
THROTTLE_SHARE_MIN = 8
#: End of a scan without a single decode: every answer throttled trips from
#: this many answers (one stray 429 on a quiet scan is not a block) ...
ALL_THROTTLED_MIN = 2
#: ... and this many calls without any answer from Google (timeouts, transport
#: errors, throttled; no decode and no real "cannot decode" answer) trip too: a
#: block shaped as timeouts would otherwise be retried at full budget forever.
NO_ANSWER_TRIP = 5
#: Hold after the first tripped scan; doubled per consecutive tripped scan.
BLOCK_BASE_MIN = 15
BLOCK_MAX_MIN = 120
#: Resolved-link cache entries older than this are pruned (the scan window is 24 h).
RESOLVED_TTL_S = 72 * 3600
#: A pending wrapper older than this is dropped (and counted): its story left the window.
PENDING_TTL_S = 24 * 3600
#: Per-request timeout of the keep-alive shim (the library passes none, so a
#: hung socket used to pin a decoder thread for good).
HTTP_TIMEOUT_S = 6.0
#: Window of the rolling judgement (zero_yield): with a warm cache a scan
#: completes few decodes, under the rules' minimum sample, so the last
#: ROLLING_WINDOW_S of scans are judged together (6 scans at the 5-min cadence).
ROLLING_WINDOW_S = 30 * 60
#: Decoder calls a single scan may start, at most. A steady scan needs far fewer
#: once the cache is warm (only new wrappers). Measured 2026-12-16: the A1 was
#: hard-blocked after ~450 decodes in ~5 min (~1,000 in the 30 min before), a
#: residential IP throttled after ~300 in 3 min.
DECODES_PER_SCAN = 100
#: The decode budget of an ephemeral run (mode()): no pacing, no per-scan cap.
UNPACED_BUDGET = 1_000_000
#: NEWS_HUNTER_GNEWS_GUARD values; unset = ephemeral on a GitHub-hosted runner
#: (RUNNER_ENVIRONMENT=github-hosted), persistent anywhere else.
MODE_ENV = "NEWS_HUNTER_GNEWS_GUARD"
MODES = ("persistent", "ephemeral")
#: Pacing (additive increase, multiplicative decrease), persisted as `pace`.
#: The budget restarts at PACE_FLOOR after a trip (and on a state without a
#: pace), grows by PACE_STEP after each clean scan (decodes, no throttled answer,
#: no transport error) that spent its whole budget, halves (not below the floor)
#: after a scan with any throttled answer, and is capped at PACE_DRAIN_CEILING
#: while more than PACE_QUEUE_LARGE wrappers are queued, and at the floor while
#: a lapsed hold is not yet cleared.
#: Why these numbers: new wrappers arrive at 0-10 per scan once the queue holds
#: the feed (13:45-14:10 UTC 2026-12-16, held scans: deferred - pending_in),
#: so the floor (30 per 5 min = 360 an hour, 1/15 of the A1's block rate) still
#: drains a backlog by ~20+ per scan. 60 per scan while draining is <= 360 per
#: 30 min, a third of the ~1,000 the A1 decoded in the 30 min before its block,
#: and drains the 580-wrapper queue of 2026-12-16 in ~1 h of clean scans
#: (30, 40, 50, 60, 60, ...). The ceiling of 100 only matters for a small queue
#: (<= PACE_QUEUE_LARGE) plus the in-flow, i.e. a short burst.
PACE_FLOOR = 30
PACE_STEP = 10
PACE_QUEUE_LARGE = 100
PACE_DRAIN_CEILING = 60
#: A wrapper Google answered it cannot decode is not sent again for this long
#: (it may stay in the feed for its whole 24 h window): one attempt per link,
#: not one per scan, which also keeps a few bad links from filling the rolling
#: judgement with failures on a quiet night. Only while the decoder demonstrably
#: works (a decode in this scan or in the rolling window, pipeline.run_search):
#: with none, "cannot decode" may be the decoder's fault (a changed protocol, a
#: 200 captcha page), so the link stays queued and is sent again, its failures
#: add up to a red scan, and a fixed decoder gets it back on the next scan.
UNDECODABLE_TTL_S = 6 * 3600


class GNewsDeferred(Exception):
    """A wrapper not decoded on purpose (decoder held or throttled): retry next scan."""


class GNewsTransient(Exception):
    """A decode attempt lost to a timeout or a transport error, not to Google's answer:
    a completed FAILED attempt (counted in the ratio) whose wrapper stays queued."""


def wrapper_key(url: str) -> str:
    """The article id of a news.google.com wrapper (its last path segment).

    /rss/articles/<id>?oc=5 and /articles/<id> name the same story.
    """
    path = urlparse(url).path.rstrip("/")
    return path.rsplit("/", 1)[-1] or url


# -- breaker ---------------------------------------------------------------------

class DecoderBreaker:
    """Thread-safe: the resolve workers record into it concurrently."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.reset()

    def reset(self, *, held_reason: str | None = None) -> None:
        with self._lock:
            self.consecutive = 0
            self.throttled = 0
            self.transport = 0        # no answer: timeout, connection error, other 5xx
            self.failed = 0           # Google's answer: this wrapper cannot be decoded
            self.local = 0            # rejected before any request to Google
            self.ok = 0
            self.held = held_reason is not None
            self.reason = held_reason
            self.tripped = False      # opened by THIS scan's answers (not by the hold)

    def allow(self) -> bool:
        """True when a decoder call may start: not held, not tripped."""
        with self._lock:
            return not (self.held or self.tripped)

    def record(self, outcome: str, detail: str = "") -> None:
        """outcome: ok | throttled | sorry | transport | failed | local (classify_failure)."""
        with self._lock:
            if outcome == "ok":
                self.ok += 1
                self.consecutive = 0
                return
            if outcome == "transport":
                self.transport += 1
                return
            if outcome == "failed":
                self.failed += 1
                return
            if outcome == "local":
                self.local += 1
                return
            if outcome == "sorry":
                self.throttled += 1
                self._trip(f"google.com/sorry redirect ({detail[:120]})")
                return
            if outcome == "throttled":
                self.throttled += 1
                self.consecutive += 1
                if self.consecutive >= THROTTLE_RUN:
                    self._trip(f"{self.consecutive} consecutive throttled answers (429/403/503) from Google "
                               f"({detail[:120]})")
                elif self.throttled >= THROTTLE_SHARE_MIN and self.throttled >= self.ok:
                    self._trip(f"{self.throttled} throttled answers (429/403/503) against {self.ok} decodes "
                               f"({detail[:120]})")

    def clean(self) -> bool:
        """Decodes, and not one throttled answer or transport error."""
        with self._lock:
            return self.ok > 0 and self.throttled == 0 and self.transport == 0

    def verdict(self) -> str | None:
        """The scan's block reason, or None. Tripped mid-scan; or -- too few
        answers to trip on the way -- a scan without a single decode whose
        answers were all throttled (ALL_THROTTLED_MIN+), or whose calls Google
        never answered at all (NO_ANSWER_TRIP+: timeouts, transport errors; a
        `local` rejection asked Google nothing, so it is no answer either)."""
        with self._lock:
            if self.tripped:
                return self.reason
            if self.ok == 0 and self.throttled >= ALL_THROTTLED_MIN:
                self.tripped = True
                self.reason = f"all {self.throttled} decoder answers were throttled (429/403/503)"
                return self.reason
            no_answer = self.transport + self.throttled
            if self.ok == 0 and self.failed == 0 and no_answer >= NO_ANSWER_TRIP:
                self.tripped = True
                self.reason = (f"no answer from Google in {no_answer} decoder calls "
                               f"({self.transport} timeouts / transport errors, {self.throttled} throttled)")
                return self.reason
            return None

    def _trip(self, reason: str) -> None:
        if not self.tripped and not self.held:
            self.tripped = True
            self.reason = reason
            log.warning("Google News decoder breaker OPEN: %s; the scan's remaining wrappers are deferred", reason)


DECODER_BREAKER = DecoderBreaker()


class KeepAliveRequests:
    """Stands in for the `requests` module inside googlenewsdecoder.new_decoderv2.

    The library calls module-level requests.get/post, i.e. a NEW Session (new
    TLS context, CA bundle load, handshake) for each of its 2-3 requests per
    decode: ~165 ms CPU per decode, measured 2026-12-16 on the A1 and a PC
    alike, ~23-39 ms with one kept-alive Session per thread. One Session per
    worker thread (Session is not thread-safe); cookies cleared before every
    call so no cookie outlives the call that set it, as before; a timeout on
    every request.
    """

    def __init__(self, requests_module, session_factory=None):
        self._requests = requests_module
        self.exceptions = requests_module.exceptions
        self._factory = session_factory or requests_module.Session
        self._tl = threading.local()

    def _session(self):
        s = getattr(self._tl, "session", None)
        if s is None:
            s = self._tl.session = self._factory()
        s.cookies.clear()
        return s

    def get(self, url, **kw):
        kw.setdefault("timeout", HTTP_TIMEOUT_S)
        return self._session().get(url, **kw)

    def post(self, url, **kw):
        kw.setdefault("timeout", HTTP_TIMEOUT_S)
        return self._session().post(url, **kw)

    def __getattr__(self, name):      # anything else the library may reach for
        return getattr(self._requests, name)


def install_keepalive(decoder_module) -> bool:
    """Swap decoder_module.requests for a KeepAliveRequests; False if it has none."""
    real = getattr(decoder_module, "requests", None)
    if real is None:
        log.warning("googlenewsdecoder: %s has no `requests` to wrap; keep-alive off",
                    getattr(decoder_module, "__name__", decoder_module))
        return False
    if isinstance(real, KeepAliveRequests):
        return True
    decoder_module.requests = KeepAliveRequests(real)
    return True


#: googlenewsdecoder (0.1.7) messages written before any request to Google: the
#: url's own format check, and the outer handler (every step that sends a
#: request catches its own errors, so an exception reaching it is the library's).
_LOCAL_PREFIXES = ("Invalid Google News URL format", "Error in get_base64_str",
                   "Error in decode_google_news_url")
#: requests' HTTPError text ends with "for url: <the url that answered>".
_FOR_URL = re.compile(r"\bfor url: (\S+)")


def _from_google(msg: str) -> bool:
    """True when the HTTP error's url (after "for url:") is google.com or a subdomain."""
    m = _FOR_URL.search(msg)
    host = (urlparse(m.group(1)).hostname or "") if m else ""
    return host == "google.com" or host.endswith(".google.com")


def classify_failure(res: object) -> str:
    """throttled | sorry | transport | failed | local, from a googlenewsdecoder failure dict.

    requests' own wording only ("429 Client Error", "Too Many Requests"): a bare
    "429" also matches an article id or a timestamp in the message.
    `throttled` is Google refusing the CLIENT, not the link: a 429, a 403 whose
    url's host is google.com or a subdomain of it (parsed, not a substring) or a
    503 (how a block can also look). `transport` is a request that got no
    answer from Google (connection error, read timeout, another 5xx). `failed`
    is Google's real answer about the link (no data attributes, a parse error,
    400 / 404 / 410): it cannot be decoded. `local` is the decoder rejecting
    the link before asking Google (_LOCAL_PREFIXES): handled like `failed` by
    the scan, but no evidence that Google answers (DecoderBreaker.verdict).
    """
    msg = str(res.get("message", "")) if isinstance(res, dict) else str(res)
    if msg.startswith(_LOCAL_PREFIXES):
        return "local"
    if "google.com/sorry" in msg:
        return "sorry"
    if ("429 Client Error" in msg or "Too Many Requests" in msg or "503 Server Error" in msg
            or ("403 Client Error" in msg and _from_google(msg))):
        return "throttled"
    if msg.startswith("Request error") and "Client Error" not in msg:
        return "transport"
    return "failed"


# -- state -----------------------------------------------------------------------

def state_dir() -> str:
    """NEWS_HUNTER_STATE_DIR, else ~/.cache/news-hunter-scanner (BE session cache's dir)."""
    env = os.environ.get("NEWS_HUNTER_STATE_DIR")
    if env:
        return env
    return os.path.join(os.path.expanduser("~"), ".cache", "news-hunter-scanner")


@contextmanager
def _locked(directory: str):
    fd = os.open(os.path.join(directory, LOCK_FILE), os.O_RDWR | os.O_CREAT, 0o600)
    try:
        if fcntl is not None:
            fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        if fcntl is not None:
            fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def _num(v) -> float | None:
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        return None
    return float(v)


def _text(v) -> str:
    if isinstance(v, str):
        return v
    return str(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else ""


def _clean_pending(v, now: float) -> dict | None:
    """A pending entry with every field the scan reads well-typed, or None.

    Unusable without a string url or with a published_at that is not an ISO
    string; every other field is coerced (texts to str, source_lang to str or
    None, matched to a list of str, first_seen to a number, tries to an int).
    """
    if not isinstance(v, dict) or not isinstance(v.get("url"), str):
        return None
    pub = v.get("published_at")
    if pub is not None:
        if not isinstance(pub, str):
            return None
        try:
            datetime.fromisoformat(pub)
        except ValueError:
            return None
    matched, first_seen, tries = v.get("matched"), _num(v.get("first_seen")), _num(v.get("tries"))
    return {
        "url": v["url"], "title": _text(v.get("title")), "summary": _text(v.get("summary")),
        "published_at": pub, "source_domain": _text(v.get("source_domain")),
        "feed_domain": _text(v.get("feed_domain")) or "news.google.com",
        "source_lang": v.get("source_lang") if isinstance(v.get("source_lang"), str) else None,
        "matched": [m for m in matched if isinstance(m, str)] if isinstance(matched, list) else [],
        "first_seen": first_seen if first_seen is not None else now,
        "tries": int(tries) if tries is not None else 0,
    }


def _sanitize(data: dict, path: str) -> dict:
    """Keep only well-typed entries: a skewed file must not crash every scan.

    Dropped or repaired entries are logged; the next save writes the clean
    document back, so the file repairs itself.
    """
    bad = 0
    now = time.time()
    resolved = {}
    for k, v in (data.get("resolved") or {}).items() if isinstance(data.get("resolved"), dict) else ():
        if (isinstance(k, str) and isinstance(v, list) and len(v) == 3 and isinstance(v[0], str)
                and isinstance(v[1], str) and _num(v[2]) is not None):
            resolved[k] = [v[0], v[1], _num(v[2])]
        else:
            bad += 1
    pending = {}
    for k, v in (data.get("pending") or {}).items() if isinstance(data.get("pending"), dict) else ():
        entry = _clean_pending(v, now) if isinstance(k, str) else None
        if entry is None or entry != v:
            bad += 1
        if entry is not None:
            pending[k] = entry
    undecodable = {}
    for k, v in (data.get("undecodable") or {}).items() if isinstance(data.get("undecodable"), dict) else ():
        if isinstance(k, str) and _num(v) is not None:
            undecodable[k] = _num(v)
        else:
            bad += 1
    raw_pace, pace = data.get("pace") or {}, {}
    if isinstance(raw_pace, dict) and _num(raw_pace.get("budget")) is not None:
        pace = {"budget": int(_num(raw_pace["budget"]))}
    elif raw_pace:
        bad += 1
    history = []
    for row in data.get("history") or [] if isinstance(data.get("history"), list) else ():
        if isinstance(row, list) and len(row) == 4 and all(_num(x) is not None for x in row):
            history.append([float(x) for x in row])
        else:
            bad += 1
    raw_block = data.get("block") or {}
    block = {}
    if isinstance(raw_block, dict) and raw_block:
        until, strikes = _num(raw_block.get("until")), _num(raw_block.get("strikes", 1))
        if until is not None and strikes is not None:
            block = dict(raw_block, until=until, strikes=int(strikes))
        else:
            bad += 1
    elif raw_block:
        bad += 1
    if bad:
        log.warning("gnews state %s: %d malformed entr(y/ies) dropped or repaired", path, bad)
    return {"version": STATE_VERSION, "resolved": resolved, "pending": pending, "block": block,
            "history": history, "pace": pace, "undecodable": undecodable}


def _read(path: str) -> dict:
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
    except FileNotFoundError:
        return {}
    except (OSError, ValueError) as e:
        log.warning("gnews state %s unreadable (%s): starting empty", path, e)
        return {}
    if not isinstance(data, dict) or data.get("version") != STATE_VERSION:
        log.warning("gnews state %s has no version %d: starting empty", path, STATE_VERSION)
        return {}
    return _sanitize(data, path)


def mode() -> str:
    """persistent | ephemeral: NEWS_HUNTER_GNEWS_GUARD, else from RUNNER_ENVIRONMENT.

    An unknown value is logged and read as unset (the runner decides).
    """
    raw = os.environ.get(MODE_ENV, "").strip().lower()
    if raw in MODES:
        return raw
    if raw:
        log.warning("%s=%r is not one of %s: ignored", MODE_ENV, raw, "/".join(MODES))
    return "ephemeral" if os.environ.get("RUNNER_ENVIRONMENT") == "github-hosted" else "persistent"


@dataclass
class GNewsState:
    directory: str | None
    resolved: dict[str, list] = field(default_factory=dict)   # key -> [url, domain, ts]
    pending: dict[str, dict] = field(default_factory=dict)    # key -> item fields + matched + first_seen
    block: dict = field(default_factory=dict)                 # until, strikes, reason, since
    history: list[list[float]] = field(default_factory=list)  # [ts, decoded, completed, expired] per scan
    pace: dict = field(default_factory=dict)                  # budget (decodes per scan)
    undecodable: dict[str, float] = field(default_factory=dict)  # key -> ts of Google's "cannot decode"
    # this scan's deltas, merged into the file at save time
    new_resolved: dict[str, list] = field(default_factory=dict)
    new_pending: dict[str, dict] = field(default_factory=dict)
    done_pending: set[str] = field(default_factory=set)
    new_block: dict | None = None
    new_history: list[list[float]] = field(default_factory=list)
    new_pace: dict | None = None
    new_undecodable: dict[str, float] = field(default_factory=dict)
    ephemeral: bool = False                                   # mode(): nothing persisted, unpaced

    # -- pacing --------------------------------------------------------------
    def pace_budget(self) -> int:
        """The paced budget (PACE_FLOOR on a state without a pace), clamped."""
        b = _num(self.pace.get("budget"))
        return min(DECODES_PER_SCAN, max(PACE_FLOOR, PACE_FLOOR if b is None else int(b)))

    def decode_budget(self) -> int:
        """Decoder calls this scan may start."""
        if self.ephemeral:
            return UNPACED_BUDGET
        b = self.pace_budget()
        if self.block:                       # a lapsed hold not yet cleared: probe gently
            b = min(b, PACE_FLOOR)
        if len(self.pending) > PACE_QUEUE_LARGE:
            b = min(b, PACE_DRAIN_CEILING)
        return min(b, DECODES_PER_SCAN)

    def update_pace(self, *, budget: int, tripped: bool, throttled: bool, clean: bool, spent: bool) -> int:
        """The next scans' paced budget after this one (see PACE_FLOOR)."""
        base = self.pace_budget()
        if tripped:
            nb = PACE_FLOOR
        elif throttled:
            nb = max(PACE_FLOOR, base // 2)
        elif clean and spent:
            nb = max(base, min(DECODES_PER_SCAN, budget + PACE_STEP))
        else:
            nb = base
        if nb != base or not self.pace:
            self.new_pace = {"budget": nb}
        return nb

    # -- undecodable ---------------------------------------------------------
    def mark_undecodable(self, url: str, now: float) -> None:
        self.new_undecodable[wrapper_key(url)] = now

    def is_undecodable(self, url: str, now: float) -> bool:
        k = wrapper_key(url)
        ts = self.new_undecodable.get(k, self.undecodable.get(k))
        return ts is not None and now - ts <= UNDECODABLE_TTL_S

    # -- rolling judgement -------------------------------------------------
    def record_scan(self, now: float, decoded: int, completed: int, expired: int) -> None:
        self.new_history.append([now, float(decoded), float(completed), float(expired)])

    def rolling(self, now: float) -> tuple[int, int, int]:
        """(decoded, completed, expired) over ROLLING_WINDOW_S, this scan's record included."""
        rows = [r for r in self.history + self.new_history if now - r[0] <= ROLLING_WINDOW_S]
        return (int(sum(r[1] for r in rows)), int(sum(r[2] for r in rows)), int(sum(r[3] for r in rows)))

    # -- block -------------------------------------------------------------
    def blocked_until(self) -> float:
        b = self.new_block if self.new_block is not None else self.block
        return float(b.get("until", 0) or 0)

    def held_reason(self, now: float) -> str | None:
        until = self.blocked_until()
        if until > now:
            b = self.new_block if self.new_block is not None else self.block
            return (f"held until {time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(until))} after "
                    f"{b.get('strikes', 1)} tripped scan(s): {b.get('reason', '?')}")
        return None

    def trip(self, reason: str, now: float) -> dict:
        strikes = int(self.block.get("strikes", 0) or 0) + 1
        minutes = min(BLOCK_BASE_MIN * 2 ** (strikes - 1), BLOCK_MAX_MIN)
        self.new_block = {"until": now + 60 * minutes, "strikes": strikes, "reason": reason,
                          "since": self.block.get("since") or now, "minutes": minutes}
        return self.new_block

    def clear_block(self) -> None:
        if self.block:
            self.new_block = {}

    # -- cache / pending ---------------------------------------------------
    def lookup(self, url: str) -> tuple[str, str] | None:
        k = wrapper_key(url)
        hit = self.new_resolved.get(k) or self.resolved.get(k)
        return (hit[0], hit[1]) if hit else None

    def remember(self, url: str, resolved_url: str, domain: str, now: float) -> None:
        k = wrapper_key(url)
        self.new_resolved[k] = [resolved_url, domain, now]
        self.done_pending.add(k)
        self.new_pending.pop(k, None)

    def defer(self, item_fields: dict, now: float) -> None:
        k = wrapper_key(item_fields["url"])
        prev = self.pending.get(k) or self.new_pending.get(k) or {}
        entry = dict(item_fields)
        entry["first_seen"] = prev.get("first_seen", now)
        entry["tries"] = int(prev.get("tries", 0)) + 1
        self.new_pending[k] = entry
        self.done_pending.discard(k)

    def expired(self, entry: dict, now: float) -> bool:
        return now - float(entry.get("first_seen", now)) > PENDING_TTL_S

    def drop_pending(self, key: str) -> None:
        self.done_pending.add(key)
        self.new_pending.pop(key, None)

    def pending_oldest_first(self) -> list[tuple[str, dict]]:
        return sorted(self.pending.items(), key=lambda kv: kv[1].get("first_seen", 0))


def load(*, readonly: bool = False) -> GNewsState:
    """The state on disk, or an empty in-memory one (directory=None) if unusable.

    Ephemeral mode (mode()): always the empty in-memory one, nothing read.
    """
    if mode() == "ephemeral":
        log.info("gnews guard: ephemeral (%s): no state file, no pacing, no hold; "
                 "this run's breaker only", os.environ.get(MODE_ENV) or "GitHub-hosted runner")
        return GNewsState(directory=None, ephemeral=True)
    d = state_dir()
    try:
        if not readonly:
            os.makedirs(d, mode=0o700, exist_ok=True)
        data = _read(os.path.join(d, STATE_FILE))
    except OSError as e:
        log.warning("gnews state dir %s unusable (%s): no cache / carry-over this scan", d, e)
        return GNewsState(directory=None)
    return GNewsState(
        directory=None if readonly else d,
        resolved=dict(data.get("resolved") or {}),
        pending=dict(data.get("pending") or {}),
        block=dict(data.get("block") or {}),
        history=list(data.get("history") or []),
        pace=dict(data.get("pace") or {}),
        undecodable=dict(data.get("undecodable") or {}),
    )


def save(state: GNewsState, now: float | None = None) -> dict:
    """Merge this scan's deltas into the file (atomic, locked) and prune. Returns counts."""
    now = time.time() if now is None else now
    if state.directory is None:
        return {"saved": False}
    path = os.path.join(state.directory, STATE_FILE)
    try:
        with _locked(state.directory):
            disk = _read(path)
            resolved = dict(disk.get("resolved") or {})
            pending = dict(disk.get("pending") or {})
            block = dict(disk.get("block") or {})
            resolved.update(state.new_resolved)
            for k in state.done_pending:
                pending.pop(k, None)
            pending.update(state.new_pending)
            if state.new_block is not None:
                disk_until = float(block.get("until", 0) or 0)
                loaded_until = float(state.block.get("until", 0) or 0)
                if disk_until > loaded_until:
                    # Another job wrote a hold after this one loaded: a clear, or a
                    # shorter trip, from this job never erases it.
                    if state.new_block and float(state.new_block.get("until", 0)) > disk_until:
                        block = state.new_block
                else:
                    block = state.new_block
            n_res0 = len(resolved)
            resolved = {k: v for k, v in resolved.items() if now - float(v[2]) <= RESOLVED_TTL_S}
            history = [r for r in list(disk.get("history") or []) + state.new_history
                       if now - r[0] <= ROLLING_WINDOW_S]
            pace = dict(disk.get("pace") or {})
            if state.new_pace is not None:
                disk_b, loaded_b = pace.get("budget"), state.pace.get("budget")
                if disk_b is not None and disk_b != loaded_b:
                    # Another job re-paced after this one loaded: the lower budget wins.
                    pace = {"budget": min(int(disk_b), int(state.new_pace["budget"]))}
                else:
                    pace = dict(state.new_pace)
            undecodable = dict(disk.get("undecodable") or {})
            undecodable.update(state.new_undecodable)
            undecodable = {k: v for k, v in undecodable.items() if now - v <= UNDECODABLE_TTL_S}
            # Pending entries are NOT pruned here: expiry is the scan's job
            # (pipeline.run_search), which counts it (zero_yield's
            # gnews_pending_expired). A silent prune would be uncounted loss.
            doc = {"version": STATE_VERSION, "resolved": resolved, "pending": pending, "block": block,
                   "history": history, "pace": pace, "undecodable": undecodable}
            # Temp files are only ever created under this lock, so any found
            # now is a crashed writer's leftover.
            for name in os.listdir(state.directory):
                if name.startswith(".gnews_state."):
                    try:
                        os.unlink(os.path.join(state.directory, name))
                    except OSError:
                        pass
            # 0600 from creation, temp name `.gnews_state.json.<pid>.tmp`, os.replace.
            atomic_private_write(Path(path), json.dumps(doc, separators=(",", ":")))
    except OSError as e:
        log.warning("gnews state %s not saved (%s)", path, e)
        return {"saved": False}
    return {"saved": True, "resolved": len(resolved), "pending": len(pending),
            "pruned_resolved": n_res0 - len(resolved)}
