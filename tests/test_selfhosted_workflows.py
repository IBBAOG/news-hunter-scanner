"""Every workflow of this repo runs on its self-hosted runner (Oracle A1, 2026-12).

The repo is private from the switch on, and a private repo's GitHub-hosted minutes
come out of the account's monthly allowance (each job rounded UP to a whole
minute: the 5-minute scan alone would be ~576 billed minutes a day). So no job
may fall back to a GitHub-hosted image, and the self-hosted contract is pinned:

* every job: runs-on exactly [self-hosted, linux, scanner];
* checkout first (persist-credentials: false), then .github/actions/scanner-venv
  (the scanner's own venv, TZ=UTC, the BE session cache), and no setup-python or
  per-run pip install anywhere;
* no pull_request / pull_request_target trigger (a PR's workflow code would run
  on the host);
* no raw `${{ inputs.X }}` / `${{ github.event.inputs.X }}` inside a `run:`
  script (inputs travel through `env:`: an inlined input is shell code on the host);
* the venv action's import check covers every requirement;
* Brasil Energia keeps its own allowlist job and the full scan keeps skipping it.
"""
from __future__ import annotations

import re
from pathlib import Path

import yaml  # declared in requirements.txt: these tests must never skip

ROOT = Path(__file__).resolve().parents[1]
WORKFLOWS = sorted((ROOT / ".github" / "workflows").glob("*.yml"))
ACTION = ROOT / ".github" / "actions" / "scanner-venv" / "action.yml"
LABELS = ["self-hosted", "linux", "scanner"]
RAW_INPUT = re.compile(r"\$\{\{\s*(github\.event\.)?inputs\.[A-Za-z0-9_-]+\s*\}\}")

# requirements.txt distribution name -> the module the venv check imports.
IMPORT_NAME = {
    "requests": "requests", "beautifulsoup4": "bs4", "lxml": "lxml", "curl_cffi": "curl_cffi",
    "feedparser": "feedparser", "python-dateutil": "dateutil", "googlenewsdecoder": "googlenewsdecoder",
    "selectolax": "selectolax", "PySocks": "socks", "supabase": "supabase", "python-dotenv": "dotenv",
    "deep-translator": "deep_translator", "PyYAML": "yaml",
}


def _load(path: Path) -> dict:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def _triggers(wf: dict) -> dict:
    on = wf.get("on", wf.get(True))   # YAML 1.1 reads a bare `on` key as True
    return on if isinstance(on, dict) else {name: None for name in ([on] if isinstance(on, str) else on)}


def test_there_are_workflows_to_check():
    names = {p.name for p in WORKFLOWS}
    assert {"scan.yml", "scan_brasil_energia.yml", "backfill_snippets.yml"} <= names, names


def test_every_job_runs_on_the_scanner_runner_with_the_venv_action():
    for path in WORKFLOWS:
        for job_id, job in _load(path)["jobs"].items():
            where = f"{path.name}:{job_id}"
            assert job["runs-on"] == LABELS, where
            steps = job["steps"]
            assert steps[0]["uses"] == "actions/checkout@v4", where
            assert steps[0].get("with", {}).get("persist-credentials") is False, where
            assert steps[1]["uses"] == "./.github/actions/scanner-venv", where
            for step in steps:
                assert "setup-python" not in step.get("uses", ""), where
                assert "pip install" not in step.get("run", ""), where


def test_no_workflow_runs_pull_request_code():
    for path in WORKFLOWS:
        triggers = _triggers(_load(path))
        assert not {"pull_request", "pull_request_target"} & set(triggers), path.name


def test_no_raw_input_is_inlined_into_a_run_script():
    for path in WORKFLOWS:
        for job_id, job in _load(path)["jobs"].items():
            for step in job["steps"]:
                assert not RAW_INPUT.search(step.get("run", "")), (path.name, job_id, step.get("run"))


def test_the_venv_action_checks_every_requirement():
    reqs = []
    for line in (ROOT / "requirements.txt").read_text(encoding="utf-8").splitlines():
        line = line.split("#", 1)[0].strip()
        if line:
            reqs.append(re.split(r"[=<>!~\[ ]", line, maxsplit=1)[0])
    assert set(reqs) == set(IMPORT_NAME), "map every new requirement to its import name"
    run = _load(ACTION)["runs"]["steps"][0]["run"]
    check = re.search(r"check='import ([^']+)'", run).group(1)
    assert {m.strip() for m in check.split(",")} == set(IMPORT_NAME.values())
    assert "--only-binary :all:" in run and "/usr/bin/python3.12 -m venv" in run
    assert 'echo "TZ=UTC" >> "$GITHUB_ENV"' in run
    assert "BRASIL_ENERGIA_SESSION_CACHE=$HOME/.cache/news-hunter-scanner/be_session.json" in run
    # The stamp is written only after the import check passed (a half build rebuilds).
    assert run.index('"$VENV/bin/python" -c "$check"\n') < run.index('> "$stamp"')


def test_brasil_energia_keeps_its_own_allowlist_job():
    scan = _load(ROOT / ".github" / "workflows" / "scan.yml")["jobs"]["scan"]["steps"]
    assert any(s.get("env", {}).get("SCAN_SKIP_SOURCES") == "brasil_energia" for s in scan)
    be = _load(ROOT / ".github" / "workflows" / "scan_brasil_energia.yml")
    steps = be["jobs"]["scan"]["steps"]
    env = next(s["env"] for s in steps if "news_hunter_service.py" in s.get("run", ""))
    assert env["SCAN_ONLY_SOURCES"] == "brasil_energia"
    assert {"BRASIL_ENERGIA_USER", "BRASIL_ENERGIA_PASS", "SUPABASE_URL", "SUPABASE_SERVICE_KEY"} <= set(env)
    assert "workflow_dispatch" in _triggers(be)
    assert be["concurrency"]["cancel-in-progress"] is False
