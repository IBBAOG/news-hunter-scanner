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
  THROTTLE_RUN 429s, or a single `sorry` redirect, opens it; an open breaker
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
  so the next scans do not each send their first burst into a blocked IP.
* the scan result carries `gnews_blocked` while the breaker tripped or the
  hold is on; news_hunter_service turns it into GNEWS_BLOCKED_EXIT (4) and a
  `::error title=Google News decoder blocked::` annotation: the run is red
  (an outage), distinct from the zero-yield exit (3).

The state file is written atomically (temp file + os.replace, 0600) under an
exclusive flock, merged with what is on disk at save time (another job may
have written since this one loaded it). No state dir (unwritable HOME, a
GitHub-hosted runner) = the guard still works in memory for the scan; nothing
carries over.
"""
from __future__ import annotations

import json
import logging
import os
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlparse

from .brasilenergia_auth import _atomic_private_write

try:  # POSIX only; the tests also run on Windows, where the lock is a no-op.
    import fcntl
except ImportError:  # pragma: no cover - Windows
    fcntl = None  # type: ignore[assignment]

log = logging.getLogger(__name__)

STATE_FILE = "gnews_state.json"
LOCK_FILE = "gnews_state.lock"
STATE_VERSION = 1

#: Consecutive throttled decoder answers (429) that open the breaker.
THROTTLE_RUN = 5
#: ... or, interleaved with successes, this many 429s that are at least half of
#: the answers (1 OK in 4 never builds a run of 5, yet it is throttling).
THROTTLE_SHARE_MIN = 8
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
#: Decoder calls a single scan may start. A steady scan needs far fewer once
#: the cache is warm (only new wrappers); this bounds the burst after a cold
#: start or a lifted hold. Measured 2026-12-16: the A1 was hard-blocked after
#: ~450 decodes in ~5 min, a residential IP throttled after ~300 in 3 min.
DECODES_PER_SCAN = 100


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
            self.ok = 0
            self.held = held_reason is not None
            self.reason = held_reason
            self.tripped = False      # opened by THIS scan's answers (not by the hold)

    def allow(self) -> bool:
        """True when a decoder call may start: not held, not tripped."""
        with self._lock:
            return not (self.held or self.tripped)

    def record(self, outcome: str, detail: str = "") -> None:
        """outcome: ok | throttled | sorry | failed (any other failure)."""
        with self._lock:
            if outcome == "ok":
                self.ok += 1
                self.consecutive = 0
                return
            if outcome == "sorry":
                self.throttled += 1
                self._trip(f"google.com/sorry redirect ({detail[:120]})")
                return
            if outcome == "throttled":
                self.throttled += 1
                self.consecutive += 1
                if self.consecutive >= THROTTLE_RUN:
                    self._trip(f"{self.consecutive} consecutive HTTP 429 from Google ({detail[:120]})")
                elif self.throttled >= THROTTLE_SHARE_MIN and self.throttled >= self.ok:
                    self._trip(f"{self.throttled} HTTP 429 against {self.ok} decodes ({detail[:120]})")

    def verdict(self) -> str | None:
        """The scan's block reason, or None. Tripped mid-scan, or -- too few
        answers to trip on the way -- every answer of the scan was a 429."""
        with self._lock:
            if self.tripped:
                return self.reason
            if self.throttled > 0 and self.ok == 0:
                self.tripped = True
                self.reason = f"all {self.throttled} decoder answers were HTTP 429"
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


def classify_failure(res: object) -> str:
    """throttled | sorry | transport | failed, from a googlenewsdecoder failure dict.

    requests' own wording only ("429 Client Error", "Too Many Requests"): a bare
    "429" also matches an article id or a timestamp in the message. `transport`
    is a request that got no answer from Google (connection error, read
    timeout, a 5xx); `failed` is Google's real answer (no data attributes, a
    parse error, an invalid url, a 4xx): the wrapper cannot be decoded.
    """
    msg = str(res.get("message", "")) if isinstance(res, dict) else str(res)
    if "google.com/sorry" in msg:
        return "sorry"
    if "429 Client Error" in msg or "Too Many Requests" in msg:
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


def _sanitize(data: dict, path: str) -> dict:
    """Keep only well-typed entries: a skewed file must not crash every scan.

    Dropped entries are logged; the next save writes the clean document back,
    so the file repairs itself.
    """
    bad = 0
    resolved = {}
    for k, v in (data.get("resolved") or {}).items() if isinstance(data.get("resolved"), dict) else ():
        if (isinstance(k, str) and isinstance(v, list) and len(v) == 3 and isinstance(v[0], str)
                and isinstance(v[1], str) and _num(v[2]) is not None):
            resolved[k] = [v[0], v[1], _num(v[2])]
        else:
            bad += 1
    pending = {}
    for k, v in (data.get("pending") or {}).items() if isinstance(data.get("pending"), dict) else ():
        if (isinstance(k, str) and isinstance(v, dict) and isinstance(v.get("url"), str)
                and _num(v.get("first_seen", 0)) is not None
                and isinstance(v.get("matched", []), list)):
            pending[k] = v
        else:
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
        log.warning("gnews state %s: %d malformed entr(y/ies) dropped", path, bad)
    return {"version": STATE_VERSION, "resolved": resolved, "pending": pending, "block": block,
            "history": history}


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


@dataclass
class GNewsState:
    directory: str | None
    resolved: dict[str, list] = field(default_factory=dict)   # key -> [url, domain, ts]
    pending: dict[str, dict] = field(default_factory=dict)    # key -> item fields + matched + first_seen
    block: dict = field(default_factory=dict)                 # until, strikes, reason, since
    history: list[list[float]] = field(default_factory=list)  # [ts, decoded, completed, expired] per scan
    # this scan's deltas, merged into the file at save time
    new_resolved: dict[str, list] = field(default_factory=dict)
    new_pending: dict[str, dict] = field(default_factory=dict)
    done_pending: set[str] = field(default_factory=set)
    new_block: dict | None = None
    new_history: list[list[float]] = field(default_factory=list)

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
    """The state on disk, or an empty in-memory one (directory=None) if unusable."""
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
            # Pending entries are NOT pruned here: expiry is the scan's job
            # (pipeline.run_search), which counts it (zero_yield's
            # gnews_pending_expired). A silent prune would be uncounted loss.
            doc = {"version": STATE_VERSION, "resolved": resolved, "pending": pending, "block": block,
                   "history": history}
            # Temp files are only ever created under this lock, so any found
            # now is a crashed writer's leftover.
            for name in os.listdir(state.directory):
                if name.startswith(".gnews_state."):
                    try:
                        os.unlink(os.path.join(state.directory, name))
                    except OSError:
                        pass
            # 0600 from creation, temp name `.gnews_state.json.<pid>.tmp`, os.replace.
            _atomic_private_write(Path(path), json.dumps(doc, separators=(",", ":")))
    except OSError as e:
        log.warning("gnews state %s not saved (%s)", path, e)
        return {"saved": False}
    return {"saved": True, "resolved": len(resolved), "pending": len(pending),
            "pruned_resolved": n_res0 - len(resolved)}
