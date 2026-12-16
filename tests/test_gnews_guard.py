"""Google News decoder guard (news_hunter/gnews_guard.py): cache, carry-over, block hold.

2026-12-16, the scanner on the Oracle A1: every scan re-decoded every wrapper in
its 24 h window (`cache_hit=0`, ~300 decodes / 5 min) from ONE static IP, the
first page of every decode answered 429 and at 12:40 UTC Google hard-blocked the
IP (`google.com/sorry`): `resolve=308(ok=0)`, scan after scan.

These tests drive the real `_resolve_google_news_url` with a scripted
`gnewsdecoder`, so the breaker sees the decoder's own failure dicts.

Run from repo root: python -m pytest tests/test_gnews_guard.py -v
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
from datetime import datetime, timedelta, timezone

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import news_hunter_service as service  # noqa: E402
from news_hunter import enrich, gnews_guard, pipeline  # noqa: E402
from news_hunter.fetcher import RawItem  # noqa: E402

_NOW = datetime.now(timezone.utc)
_DOM = "www.reuters.com"
_SORRY = ("Request error in decode_url: 429 Client Error: Too Many Requests for url: "
          "https://www.google.com/sorry/index?continue=https://news.google.com/")
_429 = ("Request error in get_decoding_params with RSS URL: 429 Client Error: Too Many Requests "
        "for url: https://news.google.com/rss/articles/X")


def _items(ids, dom=_DOM, age_min=5):
    return [
        RawItem(
            url=f"https://news.google.com/rss/articles/CBM{i}?oc=5",
            title=f"Petrobras headline {i}", summary="",
            published_at=_NOW - timedelta(minutes=age_min),
            source_domain=dom, feed_domain="news.google.com",
        )
        for i in ids
    ]


class Decoder:
    """Scripted gnewsdecoder: `mode` is ok | 429 | sorry | fail; counts calls."""

    def __init__(self, mode="ok"):
        self.mode, self.calls, self._lock = mode, [], threading.Lock()

    def __call__(self, url, interval=None):
        with self._lock:
            self.calls.append(url)
        if self.mode == "ok":
            i = gnews_guard.wrapper_key(url).rsplit("CBM", 1)[-1]
            return {"status": True, "decoded_url": f"https://{_DOM}/business/story-{i}"}
        if self.mode == "429":
            return {"status": False, "message": _429}
        if self.mode == "sorry":
            return {"status": False, "message": _SORRY}
        return {"status": False, "message": "Failed to fetch data attributes from Google News"}


def _stubs(monkeypatch, feed, decoder, enriched):
    monkeypatch.setattr(pipeline, "get_config",
                        lambda: {"keywords": ["Petrobras"], "exact_keywords": set(), "window_hours": 24})
    monkeypatch.setattr(pipeline, "upsert_articles", lambda arts: len(arts))
    monkeypatch.setattr(pipeline, "iter_collect", lambda kw, hours, **k: iter([("news.google.com", feed(), None)]))
    monkeypatch.setattr(enrich, "gnewsdecoder", decoder)

    def _fake_enrich(item, **_kw):
        enriched.append(item.url)
        return ("Petrobras said on Monday", item.published_at, item.url, item.source_domain, item.title)

    monkeypatch.setattr(pipeline, "enrich_item", _fake_enrich)
    monkeypatch.setattr(pipeline, "source_name_for", lambda d: d)


def _run():
    return pipeline.run_search(include_google_news=True, fast_mode=True, hours_override=24)


def _state():
    with open(os.path.join(gnews_guard.state_dir(), gnews_guard.STATE_FILE), encoding="utf-8") as f:
        return json.load(f)


def test_a_wrapper_is_decoded_once_then_served_from_the_cache(monkeypatch):
    dec, enriched = Decoder("ok"), []
    _stubs(monkeypatch, lambda: _items(range(8)), dec, enriched)
    first = _run()
    assert len(dec.calls) == 8 and len(enriched) == 8
    assert first["gnews_blocked"] is None
    dec.calls.clear(), enriched.clear()
    second = _run()
    assert dec.calls == [], "the second scan must not call Google for the same wrappers"
    assert sorted(enriched) == sorted(f"https://{_DOM}/business/story-{i}" for i in range(8))
    assert second["gnews_guard"]["cache_hit"] == 8
    # The cache key is the article id: /articles/<id> and /rss/articles/<id>?oc=5 are one story.
    assert gnews_guard.wrapper_key("https://news.google.com/articles/CBM3") == "CBM3"


def test_a_run_of_429s_opens_the_breaker_defers_the_rest_and_holds_the_decoder(monkeypatch):
    dec, enriched = Decoder("429"), []
    _stubs(monkeypatch, lambda: _items(range(15)) + _items(range(50, 65), dom="www.ft.com"), dec, enriched)
    t = time.time()
    res = _run()
    # The breaker opened after THROTTLE_RUN answers; workers already in flight may
    # add at most RESOLVE_WORKERS more calls, never the whole list.
    assert gnews_guard.THROTTLE_RUN <= len(dec.calls) < gnews_guard.THROTTLE_RUN + pipeline.RESOLVE_WORKERS
    blk = res["gnews_blocked"]
    assert blk["state"] == "tripped" and blk["strikes"] == 1 and blk["minutes"] == gnews_guard.BLOCK_BASE_MIN
    assert "429" in blk["reason"]
    assert blk["until"] >= t + 60 * gnews_guard.BLOCK_BASE_MIN - 5
    # Every wrapper is carried over (none lost), and the hold is on disk.
    st = _state()
    assert len(st["pending"]) == 30
    assert st["block"]["until"] == pytest.approx(blk["until"])
    # 30 submitted, all 30 deferred by the guard: nothing judged as a decoder failure.
    assert res["stage_stats"]["gnews_resolve"] == {"ok": 0, "total": 0}
    # Deferred wrappers are not a zero yield: the exit is the block's, not 3.
    assert service._zero_yield_exit(res) == service.GNEWS_BLOCKED_EXIT


def test_a_sorry_redirect_opens_the_breaker_at_once(monkeypatch):
    dec, enriched = Decoder("sorry"), []
    _stubs(monkeypatch, lambda: _items(range(15)), dec, enriched)
    res = _run()
    assert len(dec.calls) < 1 + pipeline.RESOLVE_WORKERS
    assert res["gnews_blocked"]["state"] == "tripped" and "sorry" in res["gnews_blocked"]["reason"]


def test_while_held_no_scan_calls_google_and_every_scan_is_red(monkeypatch, capsys):
    dec, enriched = Decoder("429"), []
    _stubs(monkeypatch, lambda: _items(range(15)), dec, enriched)
    _run()
    dec.mode, dec.calls[:] = "ok", []
    res = _run()                                   # Google would answer now, but the hold is on
    assert dec.calls == [], "a held decoder sends nothing to Google"
    assert res["gnews_blocked"]["state"] == "held"
    assert len(_state()["pending"]) == 15
    assert service._zero_yield_exit(res) == service.GNEWS_BLOCKED_EXIT
    out = capsys.readouterr().out
    assert "::error title=Google News decoder blocked::held" in out


def test_after_the_hold_the_carried_over_wrappers_go_first_even_if_the_feed_dropped_them(monkeypatch):
    dec, enriched = Decoder("429"), []
    feed = {"items": _items(range(15))}
    _stubs(monkeypatch, lambda: feed["items"], dec, enriched)
    _run()
    st = _state()
    st["block"]["until"] = time.time() - 1         # the hold has lapsed
    with open(os.path.join(gnews_guard.state_dir(), gnews_guard.STATE_FILE), "w", encoding="utf-8") as f:
        json.dump(st, f)
    dec.mode, dec.calls[:] = "ok", []
    feed["items"] = _items(range(100, 103))        # the feed no longer lists the 15
    res = _run()
    assert res["gnews_blocked"] is None
    carried = {f"https://news.google.com/rss/articles/CBM{i}?oc=5" for i in range(15)}
    assert carried <= set(dec.calls) and len(dec.calls) == 18
    assert res["gnews_guard"]["pending_in"] == 15
    st = _state()
    assert st["pending"] == {} and st["block"] == {}, "a healthy scan clears the hold and the backlog"


def test_the_hold_doubles_per_consecutive_tripped_scan_up_to_the_cap():
    st = gnews_guard.GNewsState(directory=None)
    minutes = []
    for _ in range(6):
        st.block = st.trip("429", 0.0)
        minutes.append(st.block["minutes"])
    assert minutes == [15, 30, 60, 120, 120, 120]


def test_the_per_scan_decode_budget_carries_the_excess_over(monkeypatch):
    monkeypatch.setattr(gnews_guard, "DECODES_PER_SCAN", 10)
    dec, enriched = Decoder("ok"), []
    doms = [f"www.site{i}.com" for i in range(4)]
    _stubs(monkeypatch, lambda: [it for n, d in enumerate(doms) for it in _items(range(100 * n, 100 * n + 6), dom=d)],
           dec, enriched)
    res = _run()
    assert len(dec.calls) == 10
    assert res["gnews_guard"]["deferred"] == 14
    assert len(_state()["pending"]) == 14
    assert res["gnews_blocked"] is None, "a spent budget is not a block"


def test_a_wrapper_cancelled_by_the_resolve_deadline_is_carried_over(monkeypatch):
    monkeypatch.setattr(pipeline, "RESOLVE_EXTRA", 0.05)
    gate = threading.Event()

    class Slow(Decoder):
        def __call__(self, url, interval=None):
            gate.wait(2)
            return super().__call__(url, interval)

    dec, enriched = Slow("ok"), []
    _stubs(monkeypatch, lambda: _items(range(20)), dec, enriched)
    try:
        _run()
    finally:
        gate.set()
        time.sleep(0.3)      # let the in-flight decodes finish before the next test's breaker
    # Queued AND in-flight-at-the-deadline wrappers are carried over.
    assert len(_state()["pending"]) == 20


def test_state_is_atomic_private_pruned_and_survives_a_corrupt_file(monkeypatch, tmp_path):
    d = gnews_guard.state_dir()
    st = gnews_guard.load()
    now = time.time()
    st.remember("https://news.google.com/rss/articles/OLD", "https://a.com/x", "a.com", now - 73 * 3600)
    st.remember("https://news.google.com/rss/articles/NEW", "https://a.com/y", "a.com", now)
    st.defer({"url": "https://news.google.com/rss/articles/P1"}, now - 25 * 3600)
    st.defer({"url": "https://news.google.com/rss/articles/P2"}, now)
    out = gnews_guard.save(st, now)
    assert out["pruned_resolved"] == 1
    data = _state()
    # The resolved cache is pruned at save; pending is not (the scan expires
    # and COUNTS it, see the gnews_pending_expired tests).
    assert set(data["resolved"]) == {"NEW"} and set(data["pending"]) == {"P1", "P2"}
    assert not [f for f in os.listdir(d) if f.startswith(".gnews_state.")], "no temp file left"
    if os.name == "posix":
        assert os.stat(os.path.join(d, gnews_guard.STATE_FILE)).st_mode & 0o777 == 0o600
    with open(os.path.join(d, gnews_guard.STATE_FILE), "w", encoding="utf-8") as f:
        f.write("{not json")
    assert gnews_guard.load().resolved == {}


def test_save_merges_with_what_another_job_wrote_since_load():
    a = gnews_guard.load()
    b = gnews_guard.load()
    now = time.time()
    a.remember("https://news.google.com/rss/articles/A", "https://a.com/1", "a.com", now)
    gnews_guard.save(a, now)
    b.remember("https://news.google.com/rss/articles/B", "https://b.com/1", "b.com", now)
    gnews_guard.save(b, now)
    assert set(_state()["resolved"]) == {"A", "B"}


def test_no_state_dir_still_guards_in_memory(monkeypatch, tmp_path):
    blocker = tmp_path / "a-file"
    blocker.write_text("x")
    monkeypatch.setenv("NEWS_HUNTER_STATE_DIR", str(blocker / "sub"))   # cannot be created
    dec, enriched = Decoder("429"), []
    _stubs(monkeypatch, lambda: _items(range(15)), dec, enriched)
    res = _run()
    assert res["gnews_blocked"]["state"] == "tripped"
    assert len(dec.calls) < gnews_guard.THROTTLE_RUN + pipeline.RESOLVE_WORKERS


def test_an_allowlist_run_honours_the_hold_but_never_writes_the_state(monkeypatch):
    dec, enriched = Decoder("429"), []
    _stubs(monkeypatch, lambda: _items(range(15)), dec, enriched)
    _run()
    before = _state()
    monkeypatch.setattr(pipeline, "is_allowlist_run", lambda: True)
    dec.mode, dec.calls[:] = "ok", []
    res = _run()
    assert dec.calls == [] and res["gnews_blocked"]["state"] == "held"
    assert _state() == before


def test_a_plain_decode_failure_is_not_a_block(monkeypatch):
    dec, enriched = Decoder("fail"), []
    _stubs(monkeypatch, lambda: _items(range(25)), dec, enriched)
    res = _run()
    assert len(dec.calls) == 20                      # per-domain resolve cap, as before
    assert res["gnews_blocked"] is None
    assert res["stage_stats"]["gnews_resolve"] == {"ok": 0, "total": 20}
    assert service._zero_yield_exit(res) == service.ZERO_YIELD_EXIT, "a broken decoder still trips"


# -- commit 2: decoded / completed, expired-pending count, keep-alive -------------

def _seed_pending(n, *, age_h=0.0, published_age_h=0.1, start=0):
    st = gnews_guard.load()
    now = time.time()
    for i in range(start, start + n):
        it = _items([i], age_min=int(published_age_h * 60))[0]
        st.defer({"url": it.url, "title": it.title, "summary": "", "published_at": it.published_at.isoformat(),
                  "source_domain": f"www.p{i % 4}.com", "feed_domain": "news.google.com",
                  "source_lang": None, "matched": ["Petrobras"]}, now - age_h * 3600)
    gnews_guard.save(st, now)


def test_wrappers_cut_by_the_deadline_are_not_failed_attempts(monkeypatch):
    monkeypatch.setattr(pipeline, "RESOLVE_EXTRA", 0.05)
    gate = threading.Event()

    class Slow(Decoder):
        def __call__(self, url, interval=None):
            gate.wait(2)
            return super().__call__(url, interval)

    dec, enriched = Slow("ok"), []
    _stubs(monkeypatch, lambda: _items(range(20)) + _items(range(50, 70), dom="www.ft.com"), dec, enriched)
    try:
        res = _run()
    finally:
        gate.set()
        time.sleep(0.3)
    # 40 submitted, none came back before the deadline: 0 completed attempts, so
    # nothing to judge -- the 40 are carried over, not a zero yield.
    assert res["stage_stats"]["gnews_resolve"] == {"ok": 0, "total": 0}
    assert res["gnews_guard"]["completed"] == 0
    assert service._zero_yield_exit(res) == 0


@pytest.mark.parametrize("n, trips", [(19, False), (20, True)])
def test_twenty_carried_over_wrappers_expiring_unresolved_turn_the_scan_red(monkeypatch, n, trips):
    _seed_pending(n, age_h=25)                       # older than PENDING_TTL_S
    dec, enriched = Decoder("ok"), []
    _stubs(monkeypatch, lambda: [], dec, enriched)
    res = _run()
    assert dec.calls == [], "an expired wrapper is not decoded"
    assert res["stage_stats"]["gnews_pending_expired"] == {"count": n}
    assert res["gnews_guard"]["pending_expired"] == n
    assert _state()["pending"] == {}
    assert (service._zero_yield_exit(res) == service.ZERO_YIELD_EXIT) is trips


def test_a_carried_over_wrapper_whose_story_left_the_window_counts_as_expired(monkeypatch):
    _seed_pending(20, age_h=1, published_age_h=30)   # young entry, story older than the 24 h window
    dec, enriched = Decoder("ok"), []
    _stubs(monkeypatch, lambda: [], dec, enriched)
    res = _run()
    assert res["stage_stats"]["gnews_pending_expired"] == {"count": 20}
    assert service._zero_yield_exit(res) == service.ZERO_YIELD_EXIT


def test_a_carried_over_wrapper_google_cannot_decode_leaves_the_queue(monkeypatch):
    _seed_pending(3)
    dec, enriched = Decoder("fail"), []
    _stubs(monkeypatch, lambda: [], dec, enriched)
    res = _run()
    assert len(dec.calls) == 3
    assert res["stage_stats"]["gnews_resolve"] == {"ok": 0, "total": 3}
    assert _state()["pending"] == {}, "a decode failure is not retried forever (and never 'expires')"


def test_a_carried_over_wrapper_resolves_from_the_queue_and_is_enriched(monkeypatch):
    _seed_pending(3)
    dec, enriched = Decoder("ok"), []
    _stubs(monkeypatch, lambda: [], dec, enriched)
    res = _run()
    assert sorted(enriched) == sorted(f"https://{_DOM}/business/story-{i}" for i in range(3))
    assert res["gnews_guard"]["pending_in"] == 3 and _state()["pending"] == {}
    assert set(_state()["resolved"]) == {f"CBM{i}" for i in range(3)}


class _Resp:
    def __init__(self, status, text=""):
        self.status_code, self.text = status, text
        self.content = text.encode()

    def raise_for_status(self):
        import requests

        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code} Client Error: Too Many Requests for url: x")


class _FakeSession:
    """Answers like Google did from the A1: /articles/ 429, /rss/articles/ the page, then batchexecute."""
    made: list = []

    def __init__(self):
        self.cookies = _Jar()
        self.calls = []
        _FakeSession.made.append(self)

    def get(self, url, **kw):
        self.calls.append(("get", url, kw, self.cookies.cleared))
        if "/rss/articles/" not in url:
            return _Resp(429)
        return _Resp(200, '<html><c-wiz><div jscontroller="x" data-n-a-sg="SIG" data-n-a-ts="123"></div></c-wiz></html>')

    def post(self, url, **kw):
        self.calls.append(("post", url, kw, self.cookies.cleared))
        inner = json.dumps(["garturlres", "https://www.reuters.com/business/decoded", 1])
        body = json.dumps([["wrb.fr", "Fbv4je", inner, None, None, None, "generic"], ["di", 10], ["af.httprm", 10, "", 1]])
        return _Resp(200, ")]}'\n\n" + body)


class _Jar:
    def __init__(self):
        self.cleared = 0

    def clear(self):
        self.cleared += 1


def test_the_decoder_library_runs_on_kept_alive_sessions():
    import googlenewsdecoder.new_decoderv2 as impl

    assert isinstance(impl.requests, gnews_guard.KeepAliveRequests), "enrich.py must install the shim"


def test_keepalive_one_session_per_thread_cookies_cleared_per_call_timeout_on_every_request(monkeypatch):
    import googlenewsdecoder.new_decoderv2 as impl
    import requests
    from googlenewsdecoder import gnewsdecoder

    _FakeSession.made = []
    monkeypatch.setattr(impl, "requests", gnews_guard.KeepAliveRequests(requests, session_factory=_FakeSession))
    out = []

    def work():
        for i in range(3):
            out.append(gnewsdecoder(f"https://news.google.com/rss/articles/CBM{i}?oc=5", interval=0))

    threads = [threading.Thread(target=work) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert [r["decoded_url"] for r in out] == ["https://www.reuters.com/business/decoded"] * 6, out
    assert len(_FakeSession.made) == 2, "one Session per thread, reused across that thread's decodes"
    for s in _FakeSession.made:
        assert len(s.calls) == 9                         # 3 decodes x (429 page, fallback page, POST)
        # The jar is cleared before EVERY request (counter increments call by call).
        assert [c[3] for c in s.calls] == list(range(1, 10))
        assert all(c[2].get("timeout") == gnews_guard.HTTP_TIMEOUT_S for c in s.calls)
    assert impl.requests.exceptions is requests.exceptions


def test_keepalive_keeps_an_explicit_timeout_and_install_is_idempotent():
    import requests

    shim = gnews_guard.KeepAliveRequests(requests, session_factory=_FakeSession)
    _FakeSession.made = []
    shim.get("https://news.google.com/rss/articles/X", timeout=1.5)
    assert _FakeSession.made[0].calls[0][2]["timeout"] == 1.5

    class Mod:
        pass

    m = Mod()
    m.requests = requests
    assert gnews_guard.install_keepalive(m) and isinstance(m.requests, gnews_guard.KeepAliveRequests)
    first = m.requests
    assert gnews_guard.install_keepalive(m) and m.requests is first
    assert not gnews_guard.install_keepalive(Mod())
