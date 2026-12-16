"""Every workflow of this repo runs on its self-hosted runners (Oracle A1, 2026-12).

The repo is private from the switch on, and a private repo's GitHub-hosted minutes
come out of the account's monthly allowance (each job rounded UP to a whole
minute: the 5-minute scan alone would be ~576 billed minutes a day). So no job
may fall back to a GitHub-hosted image, and the self-hosted contract is pinned
(.github/actions/scanner-venv/action.yml explains it once):

* every job: runs-on exactly [self-hosted, linux, scanner];
* checkout first (persist-credentials: false), then .github/actions/scanner-venv
  (the content-addressed venv, TZ=UTC, the BE session cache), and no
  setup-python or per-run pip install anywhere;
* triggers: workflow_dispatch and schedule ONLY (an allowlist: no pull_request,
  pull_request_target, workflow_run, issue_comment... ever reaches the host);
* `permissions: contents: read` on every workflow, nothing wider on a job,
  except scan.yml's dispatch_brasil_energia (`actions: write`, one step that
  only runs scripts/brasil_energia_slot.py: the job that gives Brasil Energia
  its 30-min clock, since that workflow's native cron drops slots);
* no `${{ ... }}` that mentions `inputs` or `github.event` anywhere inside a
  `run:` script, in any letter case and whatever the expression around it (`||`,
  `&&`, format(), toJSON(), index syntax `inputs['url']`):
  inputs travel through `env:`, an inlined input is shell code on the host;
* the long maintenance workflows share the job-level concurrency group
  `scanner-maintenance` (two instances: they never hold both, so scan.yml
  always has one); scan.yml and the BE scan stay out of it;
* the venv action: wheels only, import check before the atomic rename, readers
  never see a partial venv and a live venv is never deleted;
* Brasil Energia keeps its own allowlist job and the full scan keeps skipping it;
  its native cron stays as a backup and its concurrency group never runs two at once.
"""
from __future__ import annotations

import re
from pathlib import Path

import yaml  # declared in requirements.txt: these tests must never skip

ROOT = Path(__file__).resolve().parents[1]
WORKFLOWS = sorted((ROOT / ".github" / "workflows").glob("*.yml"))
ACTION = ROOT / ".github" / "actions" / "scanner-venv" / "action.yml"
LABELS = ["self-hosted", "linux", "scanner"]
ALLOWED_TRIGGERS = {"workflow_dispatch", "schedule"}
MAINTENANCE = {
    "purge_keyword_sense_exclusions.yml", "dedupe_canonical_urls.yml", "repair_foreign_titles.yml",
    "backfill_snippets.yml", "diagnose_date_credibility.yml", "measure_source.yml",
}
EXPRESSION = re.compile(r"\$\{\{(.*?)\}\}", re.S)
# Any mention, whatever follows (`.`, `[`, `)`, end) and in any letter case (expressions are
# case-insensitive): inputs['url'], toJSON(inputs), github.event['inputs'], INPUTS.url.
TAINTED = re.compile(r"(?i)\b(inputs|github\.event)\b")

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


def inlined_inputs(script: str) -> list[str]:
    """Every `${{ ... }}` of a run: script whose expression mentions inputs. or github.event."""
    return [m.group(0) for m in EXPRESSION.finditer(script) if TAINTED.search(m.group(1))]


def _runs():
    for path in WORKFLOWS:
        for job_id, job in _load(path)["jobs"].items():
            for step in job["steps"]:
                if "run" in step:
                    yield f"{path.name}:{job_id}", step["run"]
    for step in _load(ACTION)["runs"]["steps"]:
        if "run" in step:
            yield ACTION.name, step["run"]


def test_there_are_workflows_to_check():
    names = {p.name for p in WORKFLOWS}
    assert {"scan.yml", "scan_brasil_energia.yml", "backfill_snippets.yml"} <= names, names
    assert MAINTENANCE <= names, MAINTENANCE - names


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


def test_triggers_are_an_allowlist():
    for path in WORKFLOWS:
        triggers = set(_triggers(_load(path)))
        assert triggers and triggers <= ALLOWED_TRIGGERS, (path.name, triggers - ALLOWED_TRIGGERS)


# The one job with more than contents: read, and exactly what it may hold.
WIDER_JOBS = {("scan.yml", "dispatch_brasil_energia"): {"contents": "read", "actions": "write"}}


def test_every_workflow_reads_contents_only():
    for path in WORKFLOWS:
        wf = _load(path)
        assert wf.get("permissions") == {"contents": "read"}, path.name
        for job_id, job in wf["jobs"].items():
            want = WIDER_JOBS.get((path.name, job_id), {"contents": "read"})
            assert job.get("permissions", {"contents": "read"}) == want, (path.name, job_id)


def test_only_the_dispatch_step_sees_the_token():
    for path in WORKFLOWS:
        text = path.read_text(encoding="utf-8")
        hits = len(re.findall(r"(?i)github\.token|secrets\.GITHUB_TOKEN", text))
        assert hits == (1 if path.name == "scan.yml" else 0), (path.name, hits)
    job = _load(ROOT / ".github" / "workflows" / "scan.yml")["jobs"]["dispatch_brasil_energia"]
    runs = [s for s in job["steps"] if "run" in s]
    assert runs == [{"name": "Dispatch the Brasil Energia scan in its slot",
                     "env": {"GH_TOKEN": "${{ github.token }}"},
                     "run": "python -m scripts.brasil_energia_slot dispatch"}]


def test_no_input_or_event_expression_is_inlined_into_a_run_script():
    offenders = [(where, hit) for where, run in _runs() for hit in inlined_inputs(run)]
    assert not offenders, offenders


def test_the_inline_check_catches_every_shape():
    # The exact lines this repo's workflows carried before 2026-12-15 (ffc5397 removed them) ...
    for line in [
        'python -m scripts.diagnose_feed "${{ inputs.url }}" --timeout "${{ inputs.timeout }}"',
        "${{ inputs.feed_timeout && format('--feed-timeout {0}', inputs.feed_timeout) || '' }} \\",
        'python -m scripts.translate_probe --per-call-timeout "${{ inputs.per_call_timeout }}"',
        "${{ inputs.lede && '--lede' || '' }} \\",
    ]:
        assert inlined_inputs(line), line
    # ... and the shapes a narrower pattern would miss.
    for line in [
        "curl ${{ github.event.inputs.url || 'x' }}",
        "echo ${{github.event.inputs.url}}",
        "echo ${{ toJSON(github.event.client_payload) }}",
        "echo ${{ format('{0}', inputs.x) }}",
        "echo ${{\n  inputs.multi_line }}",
        "echo ${{ github.event.head_commit.message }}",
        # Third review round: index syntax, whole-object serialisation, letter case.
        "echo ${{ inputs['url'] }}",
        "echo ${{ toJSON(inputs) }}",
        "echo ${{ toJSON(github.event) }}",
        "echo ${{ github.event['inputs']['url'] }}",
        "echo ${{ INPUTS.url }}",
        "echo ${{ GitHub.Event.inputs.url }}",
    ]:
        assert inlined_inputs(line), line
    for line in ["echo ${{ runner.temp }}", "echo $INPUTS_URL", "echo ${{ github.run_id }}",
                 "echo ${{ github.event_name }}", "echo ${{ steps.x.outputs.inputs_seen }}"]:
        assert not inlined_inputs(line), line


def test_long_maintenance_shares_one_job_level_group_and_the_scans_stay_out():
    for path in WORKFLOWS:
        wf = _load(path)
        groups = [job.get("concurrency") for job in wf["jobs"].values()]
        if path.name in MAINTENANCE:
            assert groups == [{"group": "scanner-maintenance", "cancel-in-progress": False}], path.name
        else:
            assert all(g is None for g in groups), path.name
            assert (wf.get("concurrency") or {}).get("group") != "scanner-maintenance", path.name


def test_the_venv_action_is_content_addressed_and_never_shows_a_partial_venv():
    reqs = []
    for line in (ROOT / "requirements.txt").read_text(encoding="utf-8").splitlines():
        line = line.split("#", 1)[0].strip()
        if line:
            reqs.append(re.split(r"[=<>!~\[ ]", line, maxsplit=1)[0])
    assert set(reqs) == set(IMPORT_NAME), "map every new requirement to its import name"
    action = _load(ACTION)
    assert action["inputs"]["venv-root"]["default"] == "/opt/scanner/venv"
    run = action["runs"]["steps"][0]["run"]
    check = re.search(r"\"\$tmp/bin/python\" -c 'import ([^']+)'", run).group(1)
    assert {m.strip() for m in check.split(",")} == set(IMPORT_NAME.values())
    assert "--only-binary :all:" in run and '"$py" -m venv "$tmp"' in run and "py=/usr/bin/python3.12" in run
    assert re.search(r"key=.*cat requirements\.txt", run), "the venv dir is named by requirements.txt"
    # Build in a temp dir, import-check, mark, then ONE atomic rename into place.
    order = [run.index(s) for s in ('tmp="$(mktemp -d "$root/.build-', '"$tmp/bin/python" -c \'import ',
                                    'touch "$tmp/.last-used" "$tmp/.verified"', 'mv -T "$tmp" "$venv"')]
    assert order == sorted(order)
    # Readers: shared lock, the .verified marker; builder / pruner: exclusive. No in-place rebuild.
    assert "flock -s 9" in run and 'if [ -f "$venv/.verified" ]' in run
    assert 'rm -rf "$venv"' not in run
    assert "-mmin -4320" in run, "a venv is pruned only after 3 days unused"
    assert 'echo "TZ=UTC" >> "$GITHUB_ENV"' in run
    assert "BRASIL_ENERGIA_SESSION_CACHE=$HOME/.cache/news-hunter-scanner/be_session.json" in run


def test_brasil_energia_keeps_its_own_allowlist_job():
    scan = _load(ROOT / ".github" / "workflows" / "scan.yml")["jobs"]["scan"]["steps"]
    assert any(s.get("env", {}).get("SCAN_SKIP_SOURCES") == "brasil_energia" for s in scan)
    be = _load(ROOT / ".github" / "workflows" / "scan_brasil_energia.yml")
    steps = be["jobs"]["scan"]["steps"]
    env = next(s["env"] for s in steps if "news_hunter_service.py" in s.get("run", ""))
    assert env["SCAN_ONLY_SOURCES"] == "brasil_energia"
    assert {"BRASIL_ENERGIA_USER", "BRASIL_ENERGIA_PASS", "SUPABASE_URL", "SUPABASE_SERVICE_KEY"} <= set(env)
    assert "workflow_dispatch" in _triggers(be)
    assert be["concurrency"] == {"group": "news-hunter-brasil-energia-scan", "cancel-in-progress": False}


def test_scan_yml_dispatches_brasil_energia_beside_the_scan():
    wf = _load(ROOT / ".github" / "workflows" / "scan.yml")
    job = wf["jobs"]["dispatch_brasil_energia"]
    # Beside the scan, never after it: the next 5-min dispatch cancels the whole run.
    assert "needs" not in job and all("needs" not in j for j in wf["jobs"].values())
    assert job["continue-on-error"] is True, "a failed dispatch must not turn the scan red"
    assert job["timeout-minutes"] <= 3
    be = _load(ROOT / ".github" / "workflows" / "scan_brasil_energia.yml")
    # The dispatch sends no inputs: a required one would make every dispatch fail.
    assert not (_triggers(be)["workflow_dispatch"] or {}).get("inputs")
    # The native cron stays as the backup clock, on the dispatched slots.
    assert _triggers(be)["schedule"] == [{"cron": "27,57 * * * *"}]
