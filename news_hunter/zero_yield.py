"""Zero-yield guard: fail the scan LOUDLY when a whole stage produces nothing.

Why this exists (2026-10-19 incident): googlenewsdecoder 0.2.x renamed its
result flag `status` -> `success` on 2026-09-20. The resolver kept reading
`status`, every Google News wrapper stayed undecoded and was dropped, and the
scan logged `resolve=400(ok=0)` every five minutes for four weeks while the run
stayed GREEN. Every GNews-only source (Reuters, Bloomberg, the five foreign
languages, ~110 international domains) went silent and nobody was paged.

The guard compares, per scan, how much each stage got against how much it was
asked to do. A stage tripping is a whole-stage failure, not a dead source:
single dead feeds are already named by the fetcher's "feeds returning 0 items"
line and are not this module's business.

Checks (each needs a minimum sample, so a quiet night cannot trip them):
* gnews_resolve -- decoded wrappers / decode attempts that COMPLETED (an
  answer or a timeout). Healthy is ~95%; 0% means the decoder is broken.
  Wrappers carried over to the next scan (resolve deadline, per-scan budget,
  a held or tripped decoder: news_hunter/gnews_guard.py) are not attempts; a
  blocked decoder is its own exit (GNEWS_BLOCKED_EXIT, 4).
* gnews_pending_expired (a COUNT, not a ratio) -- carried-over wrappers
  dropped unresolved (older than gnews_guard.PENDING_TTL_S, or their story
  left the window). Trips at 20: deferral that never drains is data loss, and
  the ratio above cannot see it.
* registered_feeds -- RSS/sitemap/homepage tasks that returned >= 1 item /
  tasks submitted. Healthy is ~94% (7 of ~120 return 0 on 2026-10-19).
* gnews_queries -- Google News `site:` queries that returned >= 1 item /
  queries submitted. Healthy is ~95%; near 0 means Google blocks the runner.

Rolling judgement (full scans only, gnews_guard.ROLLING_WINDOW_S = 30 min):
with a warm resolved-link cache a scan completes few decodes, under
gnews_resolve's minimum sample, so a broken decoder would never be judged; a
stage below its minimum is judged on `rolling_ok`/`rolling_total` (the last
30 min of scans) when present, and, still below it, trips when not one of
`zero_floor` (5) attempts succeeded: 1 new link per scan goes red at the 5th
scan. Google's "cannot decode" answers are not re-sent for 6 h
(gnews_guard.UNDECODABLE_TTL_S), so a few bad links that stay in the feed count
once, not once per scan, and cannot fill the floor on a quiet night. The expired COUNT is judged on the larger of the
scan's `count` and `rolling_count`, so a slow leak (5 an hour...) adds up while
one burst keeps the job red for at most the window (a recovered decoder too:
its first small scans are judged with the bad ones before them).

Allowlist runs (SCAN_ONLY_SOURCES, news_hunter/source_filter.py) scan one or a
few sources, so the three stage-wide rules above never reach their minimum
sample and cannot judge them. Two extra rules exist for those runs only; their
counters are recorded ONLY when an allowlist is active, so a full scan is never
judged by them (and a one-source run never trips on the other sources' absence):
* selected_sources -- selected sources whose own tasks (registered feed,
  sitemap, homepage scraper; GNews `site:` queries excluded) returned >= 1
  item / selected sources with an own task. Every one must yield: a BE-only
  run whose listing is blocked (Cloudflare 403, failed login) is ok=0/1 and
  exits 3. A selected source covered ONLY by Google News has no own task and
  is not judged here.
* selected_pages -- listing items of the selected sources that reached a real
  article page (title or body) / listing items that reached Stage 4. Catches a
  listing that answers while every article fetch fails (session lost mid-scan).

The scan still persists whatever it got; the guard only decides the exit code
and writes one ERROR line per tripped stage (grep `ZERO-YIELD`).
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class StageRule:
    name: str
    min_total: int      # below this many attempts the ratio is not judged
    min_ratio: float    # trip when ok/total falls below this
    zero_floor: int | None = None   # below min_total: trip on ok == 0 from this many attempts


RULES: tuple[StageRule, ...] = (
    StageRule("gnews_resolve", min_total=20, min_ratio=0.5, zero_floor=5),
    StageRule("registered_feeds", min_total=20, min_ratio=0.5),
    StageRule("gnews_queries", min_total=20, min_ratio=0.25),
    # Allowlist runs only (counters absent otherwise, see the module docstring).
    StageRule("selected_sources", min_total=1, min_ratio=1.0),
    StageRule("selected_pages", min_total=5, min_ratio=0.2),
)


@dataclass(frozen=True)
class CountRule:
    name: str
    trip_at: int        # trip when the stage's "count" reaches this


COUNT_RULES: tuple[CountRule, ...] = (
    CountRule("gnews_pending_expired", trip_at=20),
)


def new_stage_stats() -> dict[str, dict[str, int]]:
    """Empty counters: {"ok", "total"} per ratio rule, {"count"} per count rule."""
    out: dict[str, dict[str, int]] = {r.name: {"ok": 0, "total": 0} for r in RULES}
    out.update({r.name: {"count": 0} for r in COUNT_RULES})
    return out


def violations(stage_stats: dict[str, dict[str, int]] | None) -> list[str]:
    """One human-readable message per tripped stage; empty list = healthy.

    A stage absent from `stage_stats`, or below its minimum sample, is not
    judged (e.g. a scan run with include_google_news=False).
    """
    out: list[str] = []
    stats = stage_stats or {}
    for rule in RULES:
        s = stats.get(rule.name)
        if not s:
            continue
        total = s.get("total", 0)
        ok = s.get("ok", 0)
        where = ""
        if total < rule.min_total and "rolling_total" in s:
            ok, total, where = s.get("rolling_ok", 0), s["rolling_total"], " over the last 30 min"
        if total < rule.min_total:
            # A small sample: its ratio says little, but not one success out of
            # zero_floor attempts does (a broken decoder behind a warm cache).
            if rule.zero_floor is not None and total >= rule.zero_floor and ok == 0:
                out.append(f"{rule.name} ok=0/{total}{where}: not one success in {rule.zero_floor}+ attempts")
            continue
        ratio = ok / total
        if ratio < rule.min_ratio:
            msg = f"{rule.name} ok={ok}/{total} ({ratio:.0%}) below {rule.min_ratio:.0%}{where}"
            dead = s.get("dead")
            if dead:
                msg += f" (no items: {', '.join(dead)})"
            out.append(msg)
    for crule in COUNT_RULES:
        s = stats.get(crule.name) or {}
        n, rolled = s.get("count", 0), s.get("rolling_count", 0)
        if max(n, rolled) >= crule.trip_at:
            out.append(f"{crule.name} count={n} (last 30 min: {max(n, rolled)}) reached {crule.trip_at}")
    return out
