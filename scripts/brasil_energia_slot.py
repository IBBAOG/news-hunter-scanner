"""Brasil Energia's 30-minute clock: scan.yml dispatches scan_brasil_energia.yml.

scan_brasil_energia.yml's native cron ('27,57 * * * *') drops slots: not one
fired between the job's move to this repo (12:34 UTC 2026-12-16) and 15:00.
The punctual clock this repo has is cron-job.org's workflow_dispatch of
scan.yml every 5 minutes; its runs are created 3-9 s past :00, :05, ...
(measured 2026-12-16), so exactly one of them falls in each SLOT_WINDOWS
window. That run's job `dispatch_brasil_energia` calls this script, which
dispatches scan_brasil_energia.yml on main: about every 30 min, with no
skipped runs in either workflow's list.

* GITHUB_TOKEN may start it: events made with the built-in token create no
  workflow run, EXCEPT workflow_dispatch and repository_dispatch (GitHub docs,
  "Triggering a workflow"). The POST needs `actions: write`, which only that
  short job holds; the scan job keeps `contents: read`.
* The run's created_at decides, not the clock when the job starts: a job that
  queued behind a busy runner still dispatches for its slot. A re-run attempt
  never dispatches again.
* The BE workflow's native cron stays as a backup; its concurrency group
  (cancel-in-progress: false) queues a cron run behind a dispatched one, never
  beside it.

Run: python -m scripts.brasil_energia_slot dispatch
"""
from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.request
from datetime import datetime
from typing import Callable, Mapping

API = "https://api.github.com"
BE_WORKFLOW = "scan_brasil_energia.yml"
#: Minutes past the hour (inclusive) whose scan.yml run dispatches the BE scan.
SLOT_WINDOWS = ((25, 29), (55, 59))


def _annotation(msg: str) -> str:
    """Workflow-command data escaping: a newline would end the ::error line."""
    return msg.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")


def in_slot(created_at: str) -> bool:
    """True when a run created at `created_at` (GitHub's ISO UTC) is in a BE window."""
    minute = datetime.strptime(created_at, "%Y-%m-%dT%H:%M:%SZ").minute
    return any(lo <= minute <= hi for lo, hi in SLOT_WINDOWS)


def _api(method: str, path: str, token: str, body: dict | None = None) -> tuple[int, dict | None]:
    req = urllib.request.Request(
        f"{API}{path}", method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json",
                 "X-GitHub-Api-Version": "2022-11-28", "User-Agent": "news-hunter-scanner"},
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:  # noqa: S310 - fixed https host
            raw = resp.read()
            return resp.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as e:  # 4xx/5xx: report the status, not a traceback
        return e.code, None


def dispatch(env: Mapping[str, str] | None = None, api: Callable = _api) -> int:
    """0 = dispatched, or not this run's slot; 1 = the API refused or failed."""
    env = os.environ if env is None else env
    repo, run_id, token = env["GITHUB_REPOSITORY"], env["GITHUB_RUN_ID"], env["GH_TOKEN"]
    if env.get("GITHUB_RUN_ATTEMPT", "1") != "1":
        print("a re-run attempt: attempt 1 handled the Brasil Energia slot")
        return 0
    status, run = api("GET", f"/repos/{repo}/actions/runs/{run_id}", token)
    if status != 200 or not isinstance(run, dict) or not isinstance(run.get("created_at"), str):
        print("::error title=Brasil Energia dispatch::"
              + _annotation(f"reading run {run_id} answered HTTP {status}"))
        return 1
    created = run["created_at"]
    if not in_slot(created):
        print(f"scan.yml run created {created}: not a Brasil Energia slot")
        return 0
    status, _ = api("POST", f"/repos/{repo}/actions/workflows/{BE_WORKFLOW}/dispatches", token,
                    {"ref": "main"})
    if status not in (200, 204):
        print("::error title=Brasil Energia dispatch::"
              + _annotation(f"{BE_WORKFLOW} dispatch answered HTTP {status}"))
        return 1
    print(f"scan.yml run created {created}: dispatched {BE_WORKFLOW} on main")
    return 0


def main(argv: list[str]) -> int:
    if argv[1:] != ["dispatch"]:
        print("usage: python -m scripts.brasil_energia_slot dispatch", file=sys.stderr)
        return 2
    try:
        return dispatch()
    except (OSError, KeyError, ValueError) as e:  # URLError is an OSError
        print("::error title=Brasil Energia dispatch::" + _annotation(f"{type(e).__name__}: {e}"))
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
