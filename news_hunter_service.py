"""News Hunter scanner — modo `--once` (1 scan e sai) para GitHub Actions.

Sem flag: roda em loop com intervalo SCAN_INTERVAL_SECONDS (modo daemon).
Com `--once`: roda um scan e retorna. Usado pelo workflow GHA scan.yml.
"""
from __future__ import annotations

import logging
import os
import signal
import sys
import time

# Load a local .env for local runs (`python news_hunter_service.py --once`).
# In CI/cloud (GitHub Actions) no .env exists, so this is a no-op and the
# variables come from the workflow `env:` block instead. Brings SUPABASE_* and
# BRASIL_ENERGIA_USER/PASS into os.environ when a local .env file is present —
# without it, a local run has no credentials and Brasil Energia silently falls
# back to anonymous (paywalled) fetching.
try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
    stream=sys.stdout,
)
log = logging.getLogger("news_hunter_service")

SCAN_INTERVAL = int(os.environ.get("SCAN_INTERVAL_SECONDS", "30"))

_shutdown = False


def _sigterm(_sig, _frame):
    global _shutdown
    log.info("SIGTERM/SIGINT recebido — saindo apos o scan atual")
    _shutdown = True


signal.signal(signal.SIGTERM, _sigterm)
signal.signal(signal.SIGINT, _sigterm)


# Exit code of a scan that persisted what it got but had a whole stage yield
# (almost) nothing. Distinct from 1 (crash) so the run log tells them apart.
ZERO_YIELD_EXIT = 3
# Exit code of a scan whose run_search caught a fatal error (collect crash,
# save that wrote nothing): run_search returns normally with a `fatal: ...`
# entry in errors, so without this the job would end green.
FATAL_EXIT = 1
# Exit code of a scan whose Google News decoder was blocked: the breaker
# tripped on Google's 429s / `sorry` redirect, or a previous trip's hold is
# still on (news_hunter/gnews_guard.py). An outage, red, and told apart from a
# zero yield (3); the wrappers are carried over, not lost.
GNEWS_BLOCKED_EXIT = 4


def _report_direct_path(problem: str) -> None:
    """The scan gave up the direct path to the market database (news_hunter/market_route.py).

    Not an exit code: SectorData's pager tells failures apart by the STEP that failed, so a scan
    red for this alone would hide a later one that saves nothing. `direct_path=down` goes to
    $GITHUB_OUTPUT and scan.yml's second step fails on it; when the scan step itself fails, that
    second step is skipped and the scan's own problem is the one named.
    """
    log.error("DIRECT-PATH the direct path to the market database was given up (%s): requests after that "
              "were sent to Vercel's /db. Whether rows were saved is told by the save lines, not by this one",
              problem)
    path = os.environ.get("GITHUB_OUTPUT")
    if not path:
        return
    try:
        with open(path, "a", encoding="utf-8") as f:
            f.write("direct_path=down\n")
    except OSError as e:
        log.error("DIRECT-PATH could not write $GITHUB_OUTPUT: %s", type(e).__name__)


def _zero_yield_exit(result: dict) -> int:
    """0 when the scan is healthy. Otherwise one ERROR line per problem and:
    FATAL_EXIT when run_search recorded a `fatal:` error, else GNEWS_BLOCKED_EXIT
    when the Google News decoder was blocked, else ZERO_YIELD_EXIT when a
    guarded stage tripped (see news_hunter/zero_yield.py). A direct path to the
    market database that was given up is reported apart: _report_direct_path.
    """
    from news_hunter.supabase_sync import direct_path_problem
    from news_hunter.zero_yield import violations

    fatal = [e for e in result.get("errors") or [] if str(e).startswith("fatal:")]
    for err in fatal:
        log.error("FATAL scan error: %s", err)
    tripped = violations(result.get("stage_stats"))
    for msg in tripped:
        log.error("ZERO-YIELD stage tripped: %s", msg)
    blocked = result.get("gnews_blocked")
    if blocked:
        if blocked.get("until"):
            until = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(float(blocked["until"])))
            msg = f"{blocked.get('state')}: {blocked.get('reason')} (decoder held until {until})"
        else:   # an ephemeral runner (gnews_guard.mode()) holds nothing past this run
            msg = f"{blocked.get('state')}: {blocked.get('reason')} (this run only: no hold on an ephemeral runner)"
        log.error("GNEWS-BLOCKED Google News decoder blocked, %s", msg)
        # A workflow-command annotation: the run summary names the outage.
        # Workflow-command data escaping (%, CR, LF), or a newline in the
        # reason would end the annotation and run the rest as a new command.
        data = msg.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")
        print(f"::error title=Google News decoder blocked::{data}", flush=True)
    path_problem = direct_path_problem()
    if path_problem:
        _report_direct_path(path_problem)
    if fatal:
        return FATAL_EXIT
    if blocked:
        return GNEWS_BLOCKED_EXIT
    if tripped:
        return ZERO_YIELD_EXIT
    return 0


def _run_once() -> int:
    from news_hunter.pipeline import run_search

    t0 = time.time()
    try:
        result = run_search(
            include_google_news=True,
            fast_mode=True,
            hours_override=24,
        )
        log.info(
            "scan done: n_new=%s n_total=%s lede_rescued=%s snippets=%s translated=%s excluded=%s errors=%s keywords=%s dt=%.1fs",
            result.get("n_new"),
            result.get("n_total"),
            result.get("lede_rescued"),
            result.get("snippets_backfilled"),
            result.get("translated"),
            result.get("excluded"),
            len(result.get("errors", [])),
            result.get("keywords_count"),
            time.time() - t0,
        )
        return _zero_yield_exit(result)
    except Exception:
        log.exception("scan crashed")
        return 1


def main() -> int:
    if not os.environ.get("SUPABASE_URL") or not os.environ.get("SUPABASE_SERVICE_KEY"):
        log.error("SUPABASE_URL / SUPABASE_SERVICE_KEY ausentes — abortando")
        return 2

    # MARKET_DB_TARGET=vm without MARKET_DB_URL / MARKET_DB_NEWS_KEY (or a bad
    # MARKET_DB_TARGET value) is a configuration error, before anything is
    # fetched, never a quiet fallback to Supabase (news_hunter/db_clients.py).
    from news_hunter.db_clients import DbConfigError, resolve

    try:
        resolve()
    except DbConfigError as e:
        log.error("database target misconfigured: %s", e)
        return 2

    # SCAN_ONLY_SOURCES / SCAN_SKIP_SOURCES naming no registered source is a
    # configuration error, not a quiet scan (news_hunter/source_filter.py).
    from news_hunter.source_filter import SourceFilterError, describe

    try:
        desc = describe()
    except SourceFilterError as e:
        log.error("source filter misconfigured: %s", e)
        return 2
    if desc:
        log.info("source filter: %s", desc)

    once = "--once" in sys.argv[1:]
    if once:
        log.info("scanner: single-shot mode")
        return _run_once()

    log.info("scanner up — interval=%ss", SCAN_INTERVAL)
    while not _shutdown:
        t0 = time.time()
        _run_once()
        if _shutdown:
            break
        sleep_for = max(0.0, SCAN_INTERVAL - (time.time() - t0))
        if sleep_for > 0:
            time.sleep(sleep_for)

    log.info("bye")
    return 0


if __name__ == "__main__":
    sys.exit(main())
