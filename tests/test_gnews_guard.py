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
    assert st["block"]["until"] == pytest.approx(blk["until"], abs=1)
    # 30 submitted, all 30 deferred by the guard: nothing judged as a decoder failure.
    assert (res["stage_stats"]["gnews_resolve"]["ok"], res["stage_stats"]["gnews_resolve"]["total"]) == (0, 0)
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
    assert dec.calls == [], "an allowlist run honours the hold"
    assert res["gnews_blocked"] is None, "but the block verdict is the full scan's (fix1 F1)"
    assert _state() == before


def test_a_plain_decode_failure_is_not_a_block(monkeypatch):
    dec, enriched = Decoder("fail"), []
    _stubs(monkeypatch, lambda: _items(range(25)), dec, enriched)
    res = _run()
    assert len(dec.calls) == 20                      # per-domain resolve cap, as before
    assert res["gnews_blocked"] is None
    assert (res["stage_stats"]["gnews_resolve"]["ok"], res["stage_stats"]["gnews_resolve"]["total"]) == (0, 20)
    assert service._zero_yield_exit(res) == service.ZERO_YIELD_EXIT, "a broken decoder still trips"


# -- review round 1 (fix1): F1-F6 ----------------------------------------------------

def _write_state(doc):
    d = gnews_guard.state_dir()
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, gnews_guard.STATE_FILE), "w", encoding="utf-8") as f:
        json.dump(doc, f)


def _be_items():
    return [RawItem(url="https://brasilenergia.com.br/noticia/petrobras-1", title="Petrobras x", summary="",
                    published_at=_NOW - timedelta(minutes=5),
                    source_domain="brasilenergia.com.br", feed_domain="brasilenergia.com.br")]


def test_f1_an_allowlist_run_is_not_red_for_a_hold_it_only_honours(monkeypatch):
    _write_state({"version": 1, "resolved": {}, "pending": {},
                  "block": {"until": time.time() + 900, "strikes": 1, "reason": "sorry"}})
    dec, enriched = Decoder("ok"), []
    _stubs(monkeypatch, lambda: _be_items() + _items(range(3)), dec, enriched)
    monkeypatch.setattr(pipeline, "is_allowlist_run", lambda: True)
    res = _run()
    assert dec.calls == [], "the hold is still honoured"
    assert res["gnews_blocked"] is None
    assert service._zero_yield_exit(res) == 0


def test_f1_an_allowlist_run_that_meets_429s_is_not_red_either(monkeypatch):
    dec, enriched = Decoder("429"), []
    _stubs(monkeypatch, lambda: _items(range(15)), dec, enriched)
    monkeypatch.setattr(pipeline, "is_allowlist_run", lambda: True)
    res = _run()
    assert res["gnews_blocked"] is None and service._zero_yield_exit(res) != service.GNEWS_BLOCKED_EXIT
    assert not os.path.exists(os.path.join(gnews_guard.state_dir(), gnews_guard.STATE_FILE))


def test_f2_a_scan_whose_every_answer_was_a_429_trips_even_below_the_run(monkeypatch):
    dec, enriched = Decoder("429"), []
    _stubs(monkeypatch, lambda: _items(range(4)), dec, enriched)      # 4 < THROTTLE_RUN
    res = _run()
    assert res["gnews_blocked"]["state"] == "tripped" and "all 4" in res["gnews_blocked"]["reason"]
    assert service._zero_yield_exit(res) == service.GNEWS_BLOCKED_EXIT
    assert _state()["block"]["strikes"] == 1


class _Alternating(Decoder):
    """One success every `every` calls, 429 otherwise (a throttled IP letting some through)."""

    def __init__(self, every):
        super().__init__("ok")
        self.every, self.n = every, 0

    def __call__(self, url, interval=None):
        with self._lock:
            self.n += 1
            n = self.n
        if n % self.every == 0:
            return super().__call__(url, interval)
        with self._lock:
            self.calls.append(url)
        return {"status": False, "message": _429}


def test_f2_one_success_in_four_still_trips_and_keeps_the_strikes(monkeypatch):
    _write_state({"version": 1, "resolved": {}, "pending": {},
                  "block": {"until": time.time() - 1, "strikes": 3, "reason": "sorry", "since": 1.0}})
    monkeypatch.setattr(pipeline, "RESOLVE_WORKERS", 1)
    dec, enriched = _Alternating(4), []
    _stubs(monkeypatch, lambda: _items(range(16)), dec, enriched)
    res = _run()
    assert res["gnews_blocked"]["state"] == "tripped" and "against" in res["gnews_blocked"]["reason"]
    st = _state()
    assert st["block"]["strikes"] == 4 and st["block"]["minutes"] == 120


def test_f2_a_scan_with_any_429_does_not_lift_a_lapsed_hold(monkeypatch):
    _write_state({"version": 1, "resolved": {}, "pending": {},
                  "block": {"until": time.time() - 1, "strikes": 2, "reason": "sorry", "since": 1.0}})
    monkeypatch.setattr(pipeline, "RESOLVE_WORKERS", 1)
    # Calls 1-4 answer 429, call 5 decodes: under the run of 5 and the share floor
    # of 8, so no trip -- but not a clean scan either.
    dec, enriched = _Alternating(5), []
    _stubs(monkeypatch, lambda: _items(range(5)), dec, enriched)
    res = _run()
    assert res["gnews_blocked"] is None
    assert _state()["block"]["strikes"] == 2, "only a scan without a single 429 lifts the hold"


def test_f2_no_decoder_answer_at_all_does_not_lift_a_lapsed_hold(monkeypatch):
    # M2: every wrapper is a cache hit, the decoder is never asked: ok == 0.
    _write_state({"version": 1, "resolved": {f"CBM{i}": [f"https://{_DOM}/s{i}", _DOM, time.time()] for i in range(3)},
                  "pending": {}, "block": {"until": time.time() - 1, "strikes": 2, "reason": "sorry", "since": 1.0}})
    dec, enriched = Decoder("ok"), []
    _stubs(monkeypatch, lambda: _items(range(3)), dec, enriched)
    res = _run()
    assert dec.calls == [] and res["gnews_blocked"] is None
    assert _state()["block"]["strikes"] == 2


@pytest.mark.parametrize("doc", [
    {"version": 1, "resolved": {}, "pending": {}, "block": {"until": "soon"}},
    {"version": 1, "resolved": {}, "pending": {"k": "x"}, "block": {}},
    {"version": 1, "resolved": {"a": "b", "c": [1, 2]}, "pending": [], "block": []},
    {"version": 1, "resolved": {}, "pending": {"k": {"url": 3}}, "block": {"until": 1e12, "strikes": "x"}},
])
def test_f3_a_type_skewed_state_file_is_repaired_not_fatal(monkeypatch, doc):
    _write_state(doc)
    dec, enriched = Decoder("ok"), []
    _stubs(monkeypatch, lambda: _items(range(3)), dec, enriched)
    res = _run()
    assert not any(str(e).startswith("fatal:") for e in res["errors"]), res["errors"]
    assert service._zero_yield_exit(res) == 0
    st = _state()
    assert st["pending"] == {} and st["block"] == {} and set(st["resolved"]) == {"CBM0", "CBM1", "CBM2"}


def test_f4_a_concurrent_clear_or_unrelated_save_never_erases_a_fresh_hold():
    lapsed = {"until": time.time() - 1, "strikes": 2, "reason": "429", "since": 1.0}
    _write_state({"version": 1, "resolved": {}, "pending": {}, "block": lapsed})
    a, b, c = gnews_guard.load(), gnews_guard.load(), gnews_guard.load()
    fresh = a.trip("sorry", time.time())
    gnews_guard.save(a)
    b.clear_block()                                   # b decoded before the IP got blocked
    gnews_guard.save(b)
    assert _state()["block"]["until"] == pytest.approx(fresh["until"], abs=1)
    c.remember("https://news.google.com/rss/articles/Z", "https://z.com/1", "z.com", time.time())
    gnews_guard.save(c)                               # M9: a save that does not touch the block
    assert _state()["block"]["until"] == pytest.approx(fresh["until"], abs=1)
    assert _state()["block"]["strikes"] == 3


def test_f4_a_later_trip_still_replaces_an_earlier_hold():
    _write_state({"version": 1, "resolved": {}, "pending": {}, "block": {}})
    a, b = gnews_guard.load(), gnews_guard.load()
    a.trip("429", time.time())
    gnews_guard.save(a)
    longer = b.trip("sorry", time.time() + 600)
    gnews_guard.save(b)
    assert _state()["block"]["until"] == pytest.approx(longer["until"], abs=1)


def test_f5_only_requests_wording_is_a_429():
    assert gnews_guard.classify_failure({"message": "Failed to fetch data attributes for CBM429x"}) == "failed"
    assert gnews_guard.classify_failure({"message": "ts 1742917429 bad"}) == "failed"
    assert gnews_guard.classify_failure({"message": _429}) == "throttled"
    assert gnews_guard.classify_failure({"message": "HTTPError: Too Many Requests"}) == "throttled"
    assert gnews_guard.classify_failure({"message": _SORRY}) == "sorry"


def test_f6_the_annotation_escapes_percent_cr_and_lf(capsys):
    res = {"errors": [], "stage_stats": {}, "gnews_blocked": {
        "state": "tripped", "reason": "50% of answers\r\n::warning::injected", "until": 0}}
    assert service._zero_yield_exit(res) == service.GNEWS_BLOCKED_EXIT
    lines = [ln for ln in capsys.readouterr().out.splitlines() if ln.startswith("::")]
    assert len(lines) == 1 and "50%25 of answers%0D%0A::warning::injected" in lines[0]


def test_f6_a_crashed_writers_temp_file_is_swept_at_save():
    d = gnews_guard.state_dir()
    os.makedirs(d, exist_ok=True)
    stale = os.path.join(d, ".gnews_state.dead1234")
    open(stale, "w").close()
    st = gnews_guard.load()
    st.remember("https://news.google.com/rss/articles/A", "https://a.com/1", "a.com", time.time())
    gnews_guard.save(st)
    assert not os.path.exists(stale)


def test_f6_save_writes_under_the_exclusive_lock(monkeypatch):
    events = []

    class FakeFcntl:
        LOCK_EX, LOCK_UN = 2, 8

        @staticmethod
        def flock(fd, op):
            events.append({2: "EX", 8: "UN"}[op])

    real_replace = gnews_guard.os.replace
    monkeypatch.setattr(gnews_guard, "fcntl", FakeFcntl)
    monkeypatch.setattr(gnews_guard.os, "replace", lambda a, b: (events.append("replace"), real_replace(a, b)))
    st = gnews_guard.load()
    st.remember("https://news.google.com/rss/articles/A", "https://a.com/1", "a.com", time.time())
    gnews_guard.save(st)
    assert events == ["EX", "replace", "UN"]


def test_f6_a_carried_over_wrapper_also_in_the_feed_is_decoded_once(monkeypatch):
    # M8: the carried-over copy marks the url seen, so the feed's copy is skipped.
    dec, enriched = Decoder("429"), []
    _stubs(monkeypatch, lambda: _items(range(3)), dec, enriched)
    _run()                                            # all 3 carried over (all-429 trip)
    st = _state()
    st["block"] = {}
    _write_state(st)
    dec.mode, dec.calls[:] = "ok", []
    _run()                                            # the feed still lists the same 3
    assert sorted(dec.calls) == sorted(f"https://news.google.com/rss/articles/CBM{i}?oc=5" for i in range(3))


def test_f6_a_carried_over_wrapper_found_in_the_cache_leaves_the_queue(monkeypatch):
    # M1: resolved meanwhile (cache) -> enriched from the cache AND dropped from pending.
    now = time.time()
    it = _items([7])[0]
    _write_state({"version": 1, "resolved": {"CBM7": [f"https://{_DOM}/s7", _DOM, now]}, "block": {},
                  "pending": {"CBM7": {"url": it.url, "title": it.title, "summary": "",
                                       "published_at": it.published_at.isoformat(), "source_domain": _DOM,
                                       "feed_domain": "news.google.com", "source_lang": None,
                                       "matched": ["Petrobras"], "first_seen": now - 60, "tries": 1}}})
    dec, enriched = Decoder("ok"), []
    _stubs(monkeypatch, lambda: [], dec, enriched)
    _run()
    assert dec.calls == [] and enriched == [f"https://{_DOM}/s7"]
    assert _state()["pending"] == {}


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
    assert (res["stage_stats"]["gnews_resolve"]["ok"], res["stage_stats"]["gnews_resolve"]["total"]) == (0, 0)
    assert res["gnews_guard"]["completed"] == 0
    assert service._zero_yield_exit(res) == 0


@pytest.mark.parametrize("n, trips", [(19, False), (20, True)])
def test_twenty_carried_over_wrappers_expiring_unresolved_turn_the_scan_red(monkeypatch, n, trips):
    _seed_pending(n, age_h=25)                       # older than PENDING_TTL_S
    dec, enriched = Decoder("ok"), []
    _stubs(monkeypatch, lambda: [], dec, enriched)
    res = _run()
    assert dec.calls == [], "an expired wrapper is not decoded"
    assert res["stage_stats"]["gnews_pending_expired"]["count"] == n
    assert res["gnews_guard"]["pending_expired"] == n
    assert _state()["pending"] == {}
    assert (service._zero_yield_exit(res) == service.ZERO_YIELD_EXIT) is trips


def test_a_carried_over_wrapper_whose_story_left_the_window_counts_as_expired(monkeypatch):
    _seed_pending(20, age_h=1, published_age_h=30)   # young entry, story older than the 24 h window
    dec, enriched = Decoder("ok"), []
    _stubs(monkeypatch, lambda: [], dec, enriched)
    res = _run()
    assert res["stage_stats"]["gnews_pending_expired"]["count"] == 20
    assert service._zero_yield_exit(res) == service.ZERO_YIELD_EXIT


def _proven(age_s=60):
    """A decode in the rolling window `age_s` ago: the decoder demonstrably works."""
    _seed_history([[time.time() - age_s, 1, 1, 0]])


def test_a_carried_over_wrapper_google_cannot_decode_leaves_the_queue(monkeypatch):
    _seed_pending(3)
    _proven()
    dec, enriched = Decoder("fail"), []
    _stubs(monkeypatch, lambda: [], dec, enriched)
    res = _run()
    assert len(dec.calls) == 3
    assert (res["stage_stats"]["gnews_resolve"]["ok"], res["stage_stats"]["gnews_resolve"]["total"]) == (0, 3)
    assert _state()["pending"] == {}, "a decode failure is not retried forever (and never 'expires')"
    assert len(_state()["undecodable"]) == 3
    assert (res["gnews_guard"]["cannot_decode"], res["gnews_guard"]["cannot_decode_kept"]) == (3, 0)


@pytest.mark.parametrize("history", [None, 31 * 60], ids=["no-history", "decode-out-of-window"])
def test_without_a_decode_in_30_min_cannot_decode_keeps_the_link_queued(monkeypatch, history):
    _seed_pending(3)
    if history:
        _proven(history)
    dec, enriched = Decoder("fail"), []
    _stubs(monkeypatch, lambda: [], dec, enriched)
    res = _run()
    assert (res["stage_stats"]["gnews_resolve"]["ok"], res["stage_stats"]["gnews_resolve"]["total"]) == (0, 3)
    st = _state()
    assert st["undecodable"] == {} and {e["tries"] for e in st["pending"].values()} == {2}
    assert (res["gnews_guard"]["cannot_decode"], res["gnews_guard"]["cannot_decode_kept"]) == (3, 3)
    dec.calls.clear()
    _run()
    assert len(dec.calls) == 3, "sent again next scan: its failures add up toward red"


def test_one_decode_in_the_same_scan_proves_the_decoder(monkeypatch):
    monkeypatch.setattr(pipeline, "RESOLVE_WORKERS", 1)
    dec, enriched = _Script(["fail", "ok", "fail"]), []
    _stubs(monkeypatch, lambda: _items(range(3)), dec, enriched)
    res = _run()
    assert (res["gnews_guard"]["cannot_decode"], res["gnews_guard"]["cannot_decode_kept"]) == (2, 0)
    assert _state()["pending"] == {} and len(_state()["undecodable"]) == 2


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


# -- review round 1, part 2: F7-F11 -----------------------------------------------------

class Hang(Decoder):
    def __init__(self, secs, mode="ok"):
        super().__init__(mode)
        self.secs = secs

    def __call__(self, url, interval=None):
        time.sleep(self.secs)
        return super().__call__(url, interval)


class Transport(Decoder):
    """Google never answered: what requests reports for a dropped connection or a 5xx."""

    def __init__(self, message):
        super().__init__("ok")
        self.message = message

    def __call__(self, url, interval=None):
        with self._lock:
            self.calls.append(url)
        return {"status": False, "message": self.message}


def _spread(n):
    return [it for d in range(4) for it in _items(range(100 * d, 100 * d + n // 4), dom=f"www.s{d}.com")]


def test_f9_timeouts_are_completed_failures_and_trip(monkeypatch):
    # The reviewer's P1: the real resolver, every decode outliving its timeout.
    # Since review round 2 (B1) a scan Google never answered is also a block.
    monkeypatch.setattr(gnews_guard, "PACE_FLOOR", 100)
    monkeypatch.setattr(enrich, "_GNEWS_TIMEOUT", 0.05)
    dec, enriched = Hang(0.4), []
    _stubs(monkeypatch, lambda: _spread(40), dec, enriched)
    try:
        res = _run()
    finally:
        time.sleep(0.5)
    rs = res["stage_stats"]["gnews_resolve"]
    assert (rs["ok"], rs["total"]) == (0, 40), "timeouts are completed (failed) attempts"
    assert res["gnews_blocked"]["state"] == "tripped" and "no answer from Google in 40" in res["gnews_blocked"]["reason"]
    assert service._zero_yield_exit(res) == service.GNEWS_BLOCKED_EXIT
    assert len(_state()["pending"]) == 40, "and every one stays queued"


@pytest.mark.parametrize("message", [
    "Request error in get_decoding_params with RSS URL: HTTPSConnectionPool(host='news.google.com', port=443): Read timed out.",
    "Request error in decode_url: 502 Server Error: Bad Gateway for url: https://news.google.com/_/x",
    "Request error in get_decoding_params with RSS URL: ('Connection aborted.', ConnectionResetError(104))",
])
def test_f7_a_carried_over_wrapper_survives_a_transport_error_but_counts_as_failed(monkeypatch, message):
    _seed_pending(5)
    dec, enriched = Transport(message), []
    _stubs(monkeypatch, lambda: [], dec, enriched)
    res = _run()
    assert len(dec.calls) == 5
    rs = res["stage_stats"]["gnews_resolve"]
    assert (rs["ok"], rs["total"]) == (0, 5), "completed failures, in the ratio"
    st = _state()
    assert len(st["pending"]) == 5 and all(e["tries"] == 2 for e in st["pending"].values())


def test_f7_a_timed_out_wrapper_stays_queued_even_when_the_feed_dropped_it(monkeypatch):
    _seed_pending(5)
    monkeypatch.setattr(enrich, "_GNEWS_TIMEOUT", 0.05)
    dec, enriched = Hang(0.3), []
    _stubs(monkeypatch, lambda: [], dec, enriched)
    try:
        res = _run()
    finally:
        time.sleep(0.4)
    assert len(_state()["pending"]) == 5
    assert res["stage_stats"]["gnews_resolve"]["total"] == 5


def test_f7_googles_own_answers_are_definitive():
    for msg in ("Failed to fetch data attributes from Google News with the RSS URL.",
                "Parsing error in decode_url: Expecting value: line 1 column 1",
                "Unexpected error in get_decoding_params: boom",
                "Error in decode_url: boom",
                "Request error in get_decoding_params with RSS URL: 404 Client Error: Not Found for url: x"):
        assert gnews_guard.classify_failure({"message": msg}) == "failed", msg
    assert gnews_guard.classify_failure({"message": "Request error in decode_url: 502 Server Error: x"}) == "transport"


def _seed_history(rows):
    st = gnews_guard.load()
    st.new_history = [list(map(float, r)) for r in rows]
    gnews_guard.save(st)


class _Mixed(Decoder):
    """Every `every`-th call decodes, the others get Google's "cannot decode" answer."""

    def __init__(self, every):
        super().__init__("ok")
        self.every, self.n = every, 0

    def __call__(self, url, interval=None):
        with self._lock:
            self.n += 1
            n = self.n
        if n % self.every == 0:
            return super().__call__(url, interval)
        with self._lock:
            self.calls.append(url)
        return {"status": False, "message": "Failed to fetch data attributes from Google News"}


def test_f8_a_warm_cache_failing_decoder_is_judged_on_the_last_30_minutes(monkeypatch):
    monkeypatch.setattr(pipeline, "RESOLVE_WORKERS", 1)
    dec, enriched = _Mixed(4), []                     # 25% decoded: under min_ratio, never ok == 0
    feed = {"ids": range(0, 8)}
    _stubs(monkeypatch, lambda: _items(feed["ids"]), dec, enriched)
    exits = []
    for k in range(3):                                # 8 new wrappers a scan: under min_total=20 alone
        feed["ids"] = range(10 * k, 10 * k + 8)
        res = _run()
        exits.append(service._zero_yield_exit(res))
        assert res["stage_stats"]["gnews_resolve"]["total"] == 8
    assert exits == [0, 0, service.ZERO_YIELD_EXIT], exits       # 2/8, 4/16, then 6/24 over 30 min
    assert res["stage_stats"]["gnews_resolve"]["rolling_total"] == 24


def test_f8_old_scans_fall_out_of_the_window_and_good_ones_dilute(monkeypatch):
    now = time.time()
    # Written directly, as a save made an hour ago would have left it: the
    # hour-old row is still on disk and must be out of the window at read time.
    _write_state({"version": 1, "resolved": {}, "pending": {}, "block": {},
                  "history": [[now - 3600, 0, 100, 0], [now - 300, 30, 30, 0]]})  # old failure, recent success
    dec, enriched = Decoder("fail"), []
    _stubs(monkeypatch, lambda: _items(range(8)), dec, enriched)
    res = _run()
    rs = res["stage_stats"]["gnews_resolve"]
    assert (rs["rolling_ok"], rs["rolling_total"]) == (30, 38)
    assert service._zero_yield_exit(res) == 0
    assert len(_state()["history"]) == 2, "the hour-old row is pruned at save"


def test_f8_an_allowlist_run_is_not_judged_on_the_full_scans_history(monkeypatch):
    now = time.time()
    _write_state({"version": 1, "resolved": {}, "pending": {}, "block": {},
                  "history": [[now - 300, 0, 30, 25]]})        # full scans: broken decoder, 25 expired
    dec, enriched = Decoder("ok"), []
    _stubs(monkeypatch, lambda: _be_items() + _items(range(3)), dec, enriched)
    monkeypatch.setattr(pipeline, "is_allowlist_run", lambda: True)
    res = _run()
    assert "rolling_total" not in res["stage_stats"]["gnews_resolve"]
    assert "rolling_count" not in res["stage_stats"]["gnews_pending_expired"]
    assert service._zero_yield_exit(res) == 0


def test_f11_expired_wrappers_add_up_over_the_window(monkeypatch):
    now = time.time()
    _seed_history([[now - 600, 0, 0, 12]])
    _seed_pending(10, age_h=25)
    dec, enriched = Decoder("ok"), []
    _stubs(monkeypatch, lambda: [], dec, enriched)
    res = _run()
    ex = res["stage_stats"]["gnews_pending_expired"]
    assert ex["count"] == 10 and ex["rolling_count"] == 22
    assert service._zero_yield_exit(res) == service.ZERO_YIELD_EXIT


def test_f10_the_decoder_timeout_fits_inside_the_resolve_deadline():
    # A timeout longer than the deadline turns every slow decode into a
    # carried-over wrapper that is never judged (the reviewer's P1b).
    assert enrich._GNEWS_TIMEOUT < pipeline.RESOLVE_EXTRA


def test_f10_a_decode_still_queued_at_its_timeout_never_runs_late(monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    monkeypatch.setattr(enrich, "_GNEWS_TIMEOUT", 0.05)
    monkeypatch.setattr(enrich, "_gnews_ex", ThreadPoolExecutor(max_workers=1))
    dec = Hang(0.4)
    monkeypatch.setattr(enrich, "gnewsdecoder", dec)
    for i in range(2):                                # the 2nd waits behind the 1st, then times out
        with pytest.raises(gnews_guard.GNewsTransient):
            enrich._resolve_google_news_url(f"https://news.google.com/rss/articles/CBM{i}")
    time.sleep(1.3)
    assert len(dec.calls) == 1, "the queued decode was cancelled, not run after its caller gave up"


def test_f10_the_shim_leaves_the_global_requests_module_alone():
    # The reviewer's P3: only the decoder module's `requests` is wrapped.
    import googlenewsdecoder.new_decoderv2 as impl
    import requests

    from news_hunter import fetcher

    assert isinstance(impl.requests, gnews_guard.KeepAliveRequests)
    assert fetcher.requests is requests and requests.get.__module__ == "requests.api"


# -- review round 2: B1-B4, pacing, A1-A4 ------------------------------------------------

class _Script(Decoder):
    """Answers from a script, in call order (use with RESOLVE_WORKERS=1): "ok" decodes,
    "429" / "403" / "503" / "404" / "timeout" / "fail" are Google's failure dicts."""

    MESSAGES = {
        "429": _429,
        "403": "Request error in get_decoding_params with RSS URL: 403 Client Error: Forbidden for url: "
               "https://news.google.com/rss/articles/X",
        "503": "Request error in decode_url: 503 Server Error: Service Unavailable for url: "
               "https://news.google.com/_/DotsSplashUi/data/batchexecute",
        "404": "Request error in get_decoding_params with RSS URL: 404 Client Error: Not Found for url: "
               "https://news.google.com/rss/articles/X",
        "timeout": "Request error in get_decoding_params with RSS URL: HTTPSConnectionPool(host='news.google.com', "
                   "port=443): Read timed out. (read timeout=6.0)",
        "fail": "Failed to fetch data attributes from Google News with the articles URL.",
    }

    def __init__(self, script):
        super().__init__("ok")
        self.script = list(script)

    def __call__(self, url, interval=None):
        with self._lock:
            step = self.script.pop(0) if self.script else "ok"
        if step == "ok":
            return super().__call__(url, interval)
        with self._lock:
            self.calls.append(url)
        return {"status": False, "message": self.MESSAGES[step]}


def _spread_doms(n, doms=4, start=0):
    return [it for i in range(start, start + n) for it in _items([i], dom=f"www.d{i % doms}.com")]


@pytest.mark.parametrize("code", ["403", "503"])
def test_b1_a_block_answering_403_or_503_backs_off_like_a_429(monkeypatch, code):
    dec, enriched = _Script([code] * 100), []
    _stubs(monkeypatch, lambda: _spread_doms(40), dec, enriched)
    res = _run()
    assert gnews_guard.THROTTLE_RUN <= len(dec.calls) < gnews_guard.THROTTLE_RUN + pipeline.RESOLVE_WORKERS
    assert res["gnews_blocked"]["state"] == "tripped" and "throttled" in res["gnews_blocked"]["reason"]
    assert service._zero_yield_exit(res) == service.GNEWS_BLOCKED_EXIT
    assert len(_state()["pending"]) == 40, "nothing dropped: Google refused the client, not the links"
    dec.calls.clear()
    res = _run()
    assert dec.calls == [] and res["gnews_blocked"]["state"] == "held"


@pytest.mark.parametrize("msg, outcome", [
    ("Request error in decode_url: 403 Client Error: Forbidden for url: https://news.google.com/x", "throttled"),
    ("Request error in decode_url: 503 Server Error: Service Unavailable for url: https://news.google.com/x",
     "throttled"),
    ("Request error in decode_url: 403 Client Error: Forbidden for url: https://example.com/x", "failed"),
    ("Request error in decode_url: 400 Client Error: Bad Request for url: https://news.google.com/x", "failed"),
    ("Request error in decode_url: 404 Client Error: Not Found for url: https://news.google.com/x", "failed"),
    ("Request error in decode_url: 410 Client Error: Gone for url: https://news.google.com/x", "failed"),
    ("Request error in decode_url: 500 Server Error: Internal Server Error for url: https://news.google.com/x",
     "transport"),
    ("Error in decode_google_news_url: 'NoneType' object is not subscriptable", "local"),
    ("Invalid Google News URL format.", "local"),
    ("Error in get_base64_str: bad", "local"),
    # A 403 is a block only from a google.com host, parsed after "for url:", never a substring.
    ("Request error in get_decoding_params with RSS URL: 403 Client Error: Forbidden for url: "
     "https://notgoogle.com.evil/x", "failed"),
    ("Request error in decode_url: 403 Client Error: Forbidden for url: https://evil.example/?next=google.com",
     "failed"),
    ("Request error in decode_url: 403 Client Error: Forbidden for url: https://mygoogle.com/x", "failed"),
    ("Request error in decode_url: 403 Client Error: Forbidden for url: https://www.google.com.attacker.example/x",
     "failed"),
    ("Request error in decode_url: 403 Client Error: Forbidden (google.com)", "failed"),
    ("Request error in decode_url: 403 Client Error: Forbidden for url: https://consent.google.com/m?x=1",
     "throttled"),
    ("Request error in decode_url: 403 Client Error: Forbidden for url: https://google.com/x", "throttled"),
    ("Request error in decode_url: 403 Client Error: Forbidden for url: https://NEWS.Google.COM/x", "throttled"),
    # any google.com/sorry page is the hard block, not only /sorry/index
    ("Request error in decode_url: 429 Client Error: Too Many Requests for url: "
     "https://www.google.com/sorry/Captcha?continue=https://news.google.com/", "sorry"),
])
def test_b1_classification(msg, outcome):
    assert gnews_guard.classify_failure({"message": msg}) == outcome


def test_b1_400_404_410_answers_drop_the_link(monkeypatch):
    monkeypatch.setattr(pipeline, "RESOLVE_WORKERS", 1)
    _proven()
    dec, enriched = _Script(["404"] * 10), []
    _stubs(monkeypatch, lambda: _items(range(10)), dec, enriched)
    res = _run()
    assert res["gnews_blocked"] is None
    assert _state()["pending"] == {} and len(_state()["undecodable"]) == 10


@pytest.mark.parametrize("n, trips", [(4, False), (5, True)])
def test_b1_a_scan_google_never_answered_trips_from_no_answer_trip(monkeypatch, n, trips):
    monkeypatch.setattr(pipeline, "RESOLVE_WORKERS", 1)
    dec, enriched = _Script(["timeout"] * n), []
    _stubs(monkeypatch, lambda: _items(range(n)), dec, enriched)
    res = _run()
    assert (res["gnews_blocked"] is not None) is trips
    assert len(_state()["pending"]) == n, "timeouts stay queued either way"
    if trips:
        assert "no answer from Google in 5 decoder calls (5 timeouts" in res["gnews_blocked"]["reason"]


def test_b1_one_real_answer_means_google_is_answering(monkeypatch):
    monkeypatch.setattr(pipeline, "RESOLVE_WORKERS", 1)
    dec, enriched = _Script(["fail"] + ["timeout"] * 6), []
    _stubs(monkeypatch, lambda: _items(range(7)), dec, enriched)
    assert _run()["gnews_blocked"] is None


@pytest.mark.parametrize("local", ["Invalid Google News URL format.", "Error in get_base64_str: x",
                                   "Error in decode_google_news_url: 'NoneType' object is not subscriptable"])
def test_a_local_rejection_is_no_answer_from_google(monkeypatch, local):
    # The reviewer's R6: one rejection the decoder made before asking Google must
    # not switch the no-answer trip off for a scan Google never answered.
    monkeypatch.setattr(pipeline, "RESOLVE_WORKERS", 1)
    monkeypatch.setitem(_Script.MESSAGES, "local", local)
    dec, enriched = _Script(["local"] + ["timeout"] * gnews_guard.NO_ANSWER_TRIP), []
    _stubs(monkeypatch, lambda: _items(range(1 + gnews_guard.NO_ANSWER_TRIP)), dec, enriched)
    res = _run()
    assert res["gnews_blocked"]["state"] == "tripped", res["gnews_blocked"]
    assert f"no answer from Google in {gnews_guard.NO_ANSWER_TRIP} decoder calls" in res["gnews_blocked"]["reason"]
    assert service._zero_yield_exit(res) == service.GNEWS_BLOCKED_EXIT


def test_the_breaker_counts_a_local_rejection_apart_from_googles_answers():
    b = gnews_guard.DecoderBreaker()
    b.record("local")
    b.record("failed")
    assert (b.local, b.failed, b.ok, b.transport, b.throttled) == (1, 1, 0, 0, 0)


@pytest.mark.parametrize("n, trips", [(1, False), (2, True)])
def test_a1_one_stray_429_is_not_a_block_two_are(monkeypatch, n, trips):
    monkeypatch.setattr(pipeline, "RESOLVE_WORKERS", 1)
    dec, enriched = _Script(["429"] * n), []
    _stubs(monkeypatch, lambda: _items(range(n)), dec, enriched)
    res = _run()
    assert (res["gnews_blocked"] is not None) is trips
    assert service._zero_yield_exit(res) == (service.GNEWS_BLOCKED_EXIT if trips else 0)
    assert len(_state()["pending"]) == n, "a throttled link is carried over either way"


@pytest.mark.parametrize("script, trips", [
    (["ok", "429"] * 8, True),                 # 8 throttled against 8 decodes: the share trips at >=
    (["ok", "ok"] + ["429", "ok"] * 7 + ["429"], False),   # 8 against 9
])
def test_a4_the_share_trip_boundary(monkeypatch, script, trips):
    monkeypatch.setattr(pipeline, "RESOLVE_WORKERS", 1)
    dec, enriched = _Script(script), []
    _stubs(monkeypatch, lambda: _spread_doms(len(script)), dec, enriched)
    res = _run()
    assert (res["gnews_blocked"] is not None) is trips, res["gnews_blocked"]
    if trips:
        assert "8 throttled answers (429/403/503) against 8 decodes" in res["gnews_blocked"]["reason"]


def test_a2_every_pending_field_is_coerced_so_a_bad_file_is_never_fatal(monkeypatch):
    now = time.time()
    pub = (datetime.now(timezone.utc) - timedelta(minutes=30)).isoformat()
    base = {"url": "https://news.google.com/rss/articles/CBM7?oc=5", "published_at": pub,
            "source_domain": _DOM, "feed_domain": "news.google.com", "matched": ["Petrobras"],
            "first_seen": now - 60}
    _write_state({"version": 1, "resolved": {}, "block": {}, "pending": {
        "CBM7": dict(base, title=5, summary=None, tries="x", source_lang=7, matched="Petrobras", first_seen="y"),
        "CBM8": dict(base, url="https://news.google.com/rss/articles/CBM8?oc=5", published_at="yesterday"),
        "CBM9": dict(base, url="https://news.google.com/rss/articles/CBM9?oc=5", published_at=12),
    }})
    st = gnews_guard.load()
    e = st.pending["CBM7"]
    assert (e["title"], e["summary"], e["tries"], e["source_lang"], e["matched"]) == ("5", "", 0, None, [])
    assert isinstance(e["first_seen"], float) and set(st.pending) == {"CBM7"}
    dec, enriched = Decoder("429"), []               # 429: the defer path reads `tries`
    _stubs(monkeypatch, lambda: _items(range(2)), dec, enriched)
    res = _run()
    assert not [x for x in res["errors"] if str(x).startswith("fatal")], res["errors"]
    assert _state()["pending"]["CBM7"]["tries"] == 1


def test_b2_a_broken_decoder_behind_a_warm_cache_at_the_5_min_cadence(monkeypatch):
    """The reviewer's cadence simulation: k new links per scan, the failed ones staying
    in the feed or leaving it; history aged 5 min per scan. Red at the scan where the
    30-min window holds zero_floor (5) failed attempts and no decode. With no decode
    in the window nothing is marked undecodable, so every failed link is sent again
    each scan (from the queue when the feed dropped it): 1+2+3 = 6 attempts at k=1."""
    def age(secs):
        d = _state()
        d["history"] = [[r[0] - secs] + r[1:] for r in d.get("history", [])]
        d["undecodable"] = {k: v - secs for k, v in d.get("undecodable", {}).items()}
        _write_state(d)

    results = {}
    for k in (1, 3):
        for stays in (True, False):
            st_dir = gnews_guard.state_dir()
            if os.path.isdir(st_dir):
                for f in os.listdir(st_dir):
                    os.remove(os.path.join(st_dir, f))
            dec = Decoder("ok")
            feed = {"ids": list(range(60))}
            _stubs(monkeypatch, lambda: [it for i in feed["ids"] for it in _items([i], dom=f"www.d{i % 6}.com")],
                   dec, [])
            monkeypatch.setattr(gnews_guard, "PACE_FLOOR", 100)
            _run()
            age(31 * 60)                                  # warm cache, filled > 30 min ago
            dec.mode = "fail"
            nxt, red_at = 1000, None
            for scan in range(1, 15):
                new = list(range(nxt, nxt + k))
                nxt += k
                feed["ids"] = (feed["ids"] + new) if stays else (list(range(60)) + new)
                res = _run()
                if service._zero_yield_exit(res):
                    red_at = scan
                    break
                age(300)
            results[(k, stays)] = red_at
    assert results == {(1, True): 3, (1, False): 3, (3, True): 2, (3, False): 2}, results


def _age_state(secs):
    d = _state()
    d["history"] = [[r[0] - secs] + r[1:] for r in d.get("history", [])]
    d["undecodable"] = {k: v - secs for k, v in d.get("undecodable", {}).items()}
    if d.get("block"):
        d["block"]["until"] -= secs
    _write_state(d)


@pytest.mark.parametrize("every", [1, 2], ids=["1-per-5min", "1-per-10min"])
def test_quiet_night_broken_decoder_is_red_within_an_hour_and_a_fix_retries_at_once(monkeypatch, every):
    """The reviewer's R1/R2: a warm cache, then the decoder answers "cannot decode" for
    everything (a changed protocol, a 200 captcha page) while one new link arrives
    every `every` scans. Red within an hour (12 scans); the moment it is fixed, every
    link it failed is sent at once (none sits out UNDECODABLE_TTL_S)."""
    monkeypatch.setattr(gnews_guard, "PACE_FLOOR", 100)
    dec = Decoder("ok")
    feed = {"ids": list(range(60))}
    _stubs(monkeypatch, lambda: [it for i in feed["ids"] for it in _items([i], dom=f"www.d{i % 6}.com")],
           dec, [])
    _run()
    _age_state(31 * 60)
    dec.mode = "fail"
    exits, broken, nxt = [], [], 1000
    for scan in range(12):
        if scan % every == 0:
            broken.append(nxt)
            feed["ids"] = feed["ids"] + [nxt]
            nxt += 1
        res = _run()
        exits.append(service._zero_yield_exit(res))
        _age_state(300)
    red_at = next(i + 1 for i, e in enumerate(exits) if e)
    assert red_at <= 12 and all(exits[red_at - 1:]), exits
    assert red_at == {1: 3, 2: 4}[every], exits
    assert _state()["undecodable"] == {}, "nothing marked while no decode proves the decoder"
    dec.mode, dec.calls = "ok", []
    res = _run()
    assert {gnews_guard.wrapper_key(u) for u in dec.calls} >= {f"CBM{i}" for i in broken}
    assert res["gnews_guard"]["undecodable"] == 0 and _state()["pending"] == {}


def test_b2_an_undecodable_link_is_sent_once_not_every_scan(monkeypatch):
    _proven()
    dec, enriched = Decoder("fail"), []
    _stubs(monkeypatch, lambda: _items(range(3)), dec, enriched)
    _run()
    assert len(dec.calls) == 3
    dec.calls.clear()
    res = _run()
    assert dec.calls == [] and res["gnews_guard"]["undecodable"] == 3
    d = _state()
    d["undecodable"] = {k: v - gnews_guard.UNDECODABLE_TTL_S - 1 for k, v in d["undecodable"].items()}
    _write_state(d)
    _run()
    assert len(dec.calls) == 3, "after UNDECODABLE_TTL_S it is tried again (a fixed decoder gets it back)"


# -- pacing ------------------------------------------------------------------------------

def _paced(budget=None, pending=0, block=None):
    doc = {"version": 1, "resolved": {}, "pending": {}, "block": block or {}}
    if budget is not None:
        doc["pace"] = {"budget": budget}
    _write_state(doc)
    if pending:
        _seed_pending(pending, start=5000)


def test_pace_a_fresh_state_starts_at_the_floor_and_carries_the_rest_over(monkeypatch):
    dec, enriched = Decoder("ok"), []
    _stubs(monkeypatch, lambda: _spread_doms(50), dec, enriched)
    res = _run()
    assert len(dec.calls) == gnews_guard.PACE_FLOOR == 30
    assert res["gnews_guard"]["budget"] == 30 and len(_state()["pending"]) == 20
    assert _state()["pace"] == {"budget": 40}, "a clean scan that spent its budget ramps by PACE_STEP"


@pytest.mark.parametrize("start, script, n_links, nxt", [
    (60, ["ok"] * 60, 60, 70),                   # clean, spent: +10
    (60, ["ok"] * 10, 10, 60),                   # clean, not spent: no evidence, unchanged
    (80, ["ok", "429"] + ["ok"] * 58, 60, 40),   # one throttled answer: halved
    (40, ["ok", "429"] + ["ok"] * 58, 60, 30),   # ... not below the floor
    (60, ["ok", "timeout"] + ["ok"] * 58, 60, 60),   # a transport error: not clean, unchanged
    (90, ["429"] * 10, 10, 30),                  # a trip: back to the floor
    (100, ["ok"] * 100, 100, 100),               # the ceiling
])
def test_pace_aimd(monkeypatch, start, script, n_links, nxt):
    monkeypatch.setattr(pipeline, "RESOLVE_WORKERS", 1)
    _paced(start)
    dec, enriched = _Script(script), []
    _stubs(monkeypatch, lambda: _spread_doms(n_links, doms=8), dec, enriched)
    res = _run()
    assert res["gnews_guard"]["budget"] == start
    assert _state()["pace"] == {"budget": nxt}


def test_pace_a_large_queue_is_drained_at_the_drain_ceiling(monkeypatch):
    _paced(100, pending=gnews_guard.PACE_QUEUE_LARGE + 1)
    dec, enriched = Decoder("ok"), []
    _stubs(monkeypatch, lambda: [], dec, enriched)
    res = _run()
    assert res["gnews_guard"]["budget"] == gnews_guard.PACE_DRAIN_CEILING == 60 == len(dec.calls)
    assert _state()["pace"] == {"budget": 100}, "the base budget is not lowered by a clean scan"


def test_pace_the_first_scan_after_a_hold_lapses_probes_at_the_floor(monkeypatch):
    _paced(100, block={"until": time.time() - 1, "strikes": 2, "reason": "sorry", "since": 1.0})
    dec, enriched = Decoder("ok"), []
    _stubs(monkeypatch, lambda: _spread_doms(80), dec, enriched)
    res = _run()
    assert res["gnews_guard"]["budget"] == 30 == len(dec.calls)
    assert _state()["block"] == {}, "a clean probe lifts the hold"


def test_pace_a_held_scan_and_an_allowlist_run_do_not_re_pace(monkeypatch):
    _paced(70, block={"until": time.time() + 900, "strikes": 1, "reason": "sorry", "since": 1.0})
    dec, enriched = Decoder("ok"), []
    _stubs(monkeypatch, lambda: _spread_doms(10), dec, enriched)
    _run()                                            # held: no decoder answer, nothing to learn
    assert dec.calls == [] and _state()["pace"] == {"budget": 70}
    _paced(70)
    dec2 = Decoder("ok")
    _stubs(monkeypatch, lambda: _spread_doms(80), dec2, enriched)
    monkeypatch.setattr(pipeline, "is_allowlist_run", lambda: True)
    res = _run()                                      # a clean allowlist scan that spent its budget
    assert len(dec2.calls) == 70 and res["gnews_guard"]["next_budget"] == 70
    assert _state()["pace"] == {"budget": 70}


def test_pace_overlapping_jobs_the_lower_budget_wins():
    _paced(60)
    a, b = gnews_guard.load(), gnews_guard.load()
    a.update_pace(budget=60, tripped=True, throttled=True, clean=False, spent=True)       # -> 30
    gnews_guard.save(a)
    b.update_pace(budget=60, tripped=False, throttled=False, clean=True, spent=True)      # -> 70
    gnews_guard.save(b)
    assert _state()["pace"] == {"budget": 30}


@pytest.mark.parametrize("pace", [{"budget": "x"}, "fast", {"budget": None}])
def test_pace_a_malformed_pace_is_dropped(pace):
    _write_state({"version": 1, "resolved": {}, "pending": {}, "block": {}, "pace": pace})
    assert gnews_guard.load().pace == {} and gnews_guard.load().decode_budget() == gnews_guard.PACE_FLOOR


# -- B4: a decoder that raises ------------------------------------------------------------

def test_b4_a_decoder_that_raises_is_a_transient_failure(monkeypatch):
    def boom(url, interval=None):
        raise RuntimeError("selectolax exploded")

    monkeypatch.setattr(enrich, "gnewsdecoder", boom)
    with pytest.raises(gnews_guard.GNewsTransient, match="RuntimeError: selectolax exploded"):
        enrich._resolve_google_news_url("https://news.google.com/rss/articles/CBM1")
    dec, enriched = Decoder("ok"), []
    _stubs(monkeypatch, lambda: _items(range(3)), dec, enriched)
    monkeypatch.setattr(enrich, "gnewsdecoder", boom)
    res = _run()
    rs = res["stage_stats"]["gnews_resolve"]
    assert (rs["ok"], rs["total"]) == (0, 3), "counted as failed attempts"
    assert len(_state()["pending"]) == 3, "and kept queued"


def test_b3_both_private_writers_share_one_implementation():
    from news_hunter import brasilenergia_auth, private_file

    assert gnews_guard.atomic_private_write is private_file.atomic_private_write
    assert brasilenergia_auth.atomic_private_write is private_file.atomic_private_write
    assert not hasattr(brasilenergia_auth, "_atomic_private_write")


def test_save_prunes_the_undecodable_map_by_its_ttl():
    now = time.time()
    ttl = gnews_guard.UNDECODABLE_TTL_S
    _write_state({"version": 1, "resolved": {}, "pending": {}, "block": {},
                  "undecodable": {"OLD": now - ttl - 5, "EDGE": now - ttl + 5, "FRESH": now - 60}})
    st = gnews_guard.load()
    st.mark_undecodable("https://news.google.com/rss/articles/NEW?oc=5", now)
    gnews_guard.save(st, now)
    assert set(_state()["undecodable"]) == {"EDGE", "FRESH", "NEW"}
    # A writer that loaded before another job marked a link keeps that link.
    a = gnews_guard.load()
    b = gnews_guard.load()
    b.mark_undecodable("https://news.google.com/rss/articles/B?oc=5", now)
    gnews_guard.save(b, now)
    a.mark_undecodable("https://news.google.com/rss/articles/A?oc=5", now)
    gnews_guard.save(a, now + ttl - 1)
    assert set(_state()["undecodable"]) == {"NEW", "A", "B"}, "EDGE and FRESH aged out, A and B merged"


def test_history_from_two_writers_merges_and_prunes():
    # The reviewer's B3 probe.
    now = time.time()
    a, b = gnews_guard.load(), gnews_guard.load()
    a.record_scan(now, 1, 2, 0)
    b.record_scan(now + 1, 3, 4, 0)
    gnews_guard.save(a, now)
    gnews_guard.save(b, now + 1)
    assert len(_state()["history"]) == 2
    c = gnews_guard.load()
    c.record_scan(now + 31 * 60, 0, 0, 0)
    gnews_guard.save(c, now + 31 * 60)
    assert len(_state()["history"]) == 1



# -- ephemeral mode: GitHub-hosted runners again (2026-12-16) ---------------------------------

@pytest.mark.parametrize("env, runner, want", [
    (None, "github-hosted", "ephemeral"),
    (None, "self-hosted", "persistent"),
    (None, None, "persistent"),
    ("ephemeral", "self-hosted", "ephemeral"),
    ("persistent", "github-hosted", "persistent"),
    (" Ephemeral ", None, "ephemeral"),
    ("nonsense", "github-hosted", "ephemeral"),       # ignored: the runner decides
    ("nonsense", None, "persistent"),
])
def test_the_guard_mode(monkeypatch, env, runner, want):
    for k, v in ((gnews_guard.MODE_ENV, env), ("RUNNER_ENVIRONMENT", runner)):
        if v is None:
            monkeypatch.delenv(k, raising=False)
        else:
            monkeypatch.setenv(k, v)
    assert gnews_guard.mode() == want


def test_an_ephemeral_run_is_unpaced_and_writes_nothing(monkeypatch):
    monkeypatch.setenv("RUNNER_ENVIRONMENT", "github-hosted")
    dec, enriched = Decoder("ok"), []
    _stubs(monkeypatch, lambda: _spread_doms(240, doms=12), dec, enriched)   # 20 a domain: the per-domain cap
    res = _run()
    assert len(dec.calls) == 240 > gnews_guard.DECODES_PER_SCAN > gnews_guard.PACE_FLOOR
    g = res["gnews_guard"]
    assert g["budget"] == gnews_guard.UNPACED_BUDGET and g["next_budget"] == gnews_guard.UNPACED_BUDGET
    assert (g["deferred"], res["gnews_blocked"]) == (0, None) and service._zero_yield_exit(res) == 0
    assert not os.path.exists(os.path.join(gnews_guard.state_dir(), gnews_guard.STATE_FILE))


def test_an_ephemeral_run_ignores_a_hold_and_a_queue_on_disk(monkeypatch):
    doc = {"version": 1, "resolved": {}, "pending": {}, "pace": {"budget": 30},
           "block": {"until": time.time() + 3600, "strikes": 5, "reason": "sorry", "since": 1.0}}
    _write_state(doc)
    _seed_pending(5)
    before = open(os.path.join(gnews_guard.state_dir(), gnews_guard.STATE_FILE), encoding="utf-8").read()
    monkeypatch.setenv(gnews_guard.MODE_ENV, "ephemeral")
    dec, enriched = Decoder("ok"), []
    _stubs(monkeypatch, lambda: _spread_doms(60, doms=4), dec, enriched)
    res = _run()
    assert len(dec.calls) == 60 and res["gnews_blocked"] is None and res["gnews_guard"]["pending_in"] == 0
    assert open(os.path.join(gnews_guard.state_dir(), gnews_guard.STATE_FILE), encoding="utf-8").read() == before


def test_an_ephemeral_trip_skips_the_rest_of_this_run_only(monkeypatch, capsys):
    monkeypatch.setenv("RUNNER_ENVIRONMENT", "github-hosted")
    monkeypatch.setattr(pipeline, "RESOLVE_WORKERS", 1)
    dec, enriched = _Script(["429"] * 5), []
    _stubs(monkeypatch, lambda: _spread_doms(40), dec, enriched)
    res = _run()
    assert len(dec.calls) == gnews_guard.THROTTLE_RUN, "the per-run breaker still trips"
    assert res["gnews_blocked"] == {"state": "tripped", "until": None,
                                    "reason": res["gnews_blocked"]["reason"]}
    assert service._zero_yield_exit(res) == service.GNEWS_BLOCKED_EXIT
    out = capsys.readouterr().out
    assert "::error title=Google News decoder blocked::tripped: 5 consecutive throttled" in out
    assert "(this run only: no hold on an ephemeral runner)" in out
    assert not os.path.exists(os.path.join(gnews_guard.state_dir(), gnews_guard.STATE_FILE))
    gnews_guard.DECODER_BREAKER.reset()
    dec.calls.clear()
    res = _run()                                      # the next run: a fresh runner, nothing held
    assert len(dec.calls) == 40 and res["gnews_blocked"] is None
