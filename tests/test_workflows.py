"""Every workflow of this repo runs on a GitHub-hosted runner (back from the A1, 2026-12-16).

The repo is PUBLIC: a self-hosted runner registered to a public repo runs any
fork's code on its host, so no job may ask for one (the A1 runners were
deregistered before the repo went public again). Pinned here:

* every job: runs-on exactly ubuntu-latest, never a self-hosted label;
* checkout first (persist-credentials: false), actions/setup-python 3.12 and a
  `pip install --no-cache-dir -r requirements.txt` (no `cache: pip`: with an
  uncached install its post step fails a green job);
* triggers: workflow_dispatch and schedule ONLY (no pull_request,
  pull_request_target, workflow_run, issue_comment... on a public repo);
* `permissions: contents: read` on every workflow, nothing wider on a job;
* no `${{ ... }}` that mentions `inputs` or `github.event` anywhere inside a
  `run:` script, in any letter case and whatever the expression around it:
  inputs travel through `env:`, an inlined input is shell code on the runner;
* scan.yml: the Google News guard in its ephemeral mode (a fresh IP per run)
  and Brasil Energia skipped (its scan runs in IBBAOG/SectorData,
  news_hunter_brasil_energia_scan.yml, on SectorData's own runners).
"""
from __future__ import annotations

import re
from pathlib import Path

import yaml  # declared in requirements.txt: these tests must never skip

ROOT = Path(__file__).resolve().parents[1]
WORKFLOWS = sorted((ROOT / ".github" / "workflows").glob("*.yml"))
ALLOWED_TRIGGERS = {"workflow_dispatch", "schedule"}
EXPRESSION = re.compile(r"\$\{\{(.*?)\}\}", re.S)
# Any mention, whatever follows (`.`, `[`, `)`, end) and in any letter case (expressions are
# case-insensitive): inputs['url'], toJSON(inputs), github.event['inputs'], INPUTS.url.
TAINTED = re.compile(r"(?i)\b(inputs|github\.event)\b")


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


def test_there_are_workflows_to_check():
    names = {p.name for p in WORKFLOWS}
    assert {"scan.yml", "backfill_snippets.yml", "purge_keyword_sense_exclusions.yml"} <= names, names
    assert "scan_brasil_energia.yml" not in names, "Brasil Energia is scanned from IBBAOG/SectorData"
    assert not (ROOT / ".github" / "actions" / "scanner-venv").exists()


def test_no_job_asks_for_a_self_hosted_runner():
    for path in WORKFLOWS:
        text = path.read_text(encoding="utf-8")
        assert not re.search(r"(?m)^\s*runs-on:.*self-hosted", text), path.name
        for job_id, job in _load(path)["jobs"].items():
            assert job["runs-on"] == "ubuntu-latest", f"{path.name}:{job_id}"


def test_every_job_checks_out_then_installs_python_and_the_requirements():
    for path in WORKFLOWS:
        for job_id, job in _load(path)["jobs"].items():
            where = f"{path.name}:{job_id}"
            steps = job["steps"]
            assert steps[0]["uses"] == "actions/checkout@v4", where
            assert steps[0].get("with", {}).get("persist-credentials") is False, where
            setup = [s for s in steps if s.get("uses", "").startswith("actions/setup-python")]
            assert len(setup) == 1 and setup[0]["uses"] == "actions/setup-python@v5", where
            assert str(setup[0]["with"]["python-version"]) == "3.12", where
            assert "cache" not in setup[0]["with"] or path.name != "scan.yml", where
            pip = "pip install --no-cache-dir " + ("deep-translator" if path.name == "translate_probe.yml"
                                                  else "-r requirements.txt")
            assert any(pip in s.get("run", "") for s in steps), where


def test_triggers_are_an_allowlist():
    for path in WORKFLOWS:
        triggers = set(_triggers(_load(path)))
        assert triggers and triggers <= ALLOWED_TRIGGERS, (path.name, triggers - ALLOWED_TRIGGERS)


def test_every_workflow_reads_contents_only():
    for path in WORKFLOWS:
        wf = _load(path)
        assert wf.get("permissions") == {"contents": "read"}, path.name
        for job_id, job in wf["jobs"].items():
            assert job.get("permissions", {"contents": "read"}) == {"contents": "read"}, (path.name, job_id)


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



def test_scan_yml_is_one_ephemeral_job_that_skips_brasil_energia():
    wf = _load(ROOT / ".github" / "workflows" / "scan.yml")
    assert list(wf["jobs"]) == ["scan"]
    assert wf["concurrency"] == {"group": "scanner", "cancel-in-progress": True}
    assert set(_triggers(wf)) == {"workflow_dispatch"}, "dispatched every 5 min by the SectorData scheduler via workflow_dispatch"
    env = next(s["env"] for s in wf["jobs"]["scan"]["steps"] if "news_hunter_service.py" in s.get("run", ""))
    assert env["SCAN_SKIP_SOURCES"] == "brasil_energia"
    assert env["NEWS_HUNTER_GNEWS_GUARD"] == "ephemeral"


#: Every workflow that reads or writes news_articles (SectorData docs/supabase/vm-selfhost/
#: 02-host.md § 4.4): each step carrying the Supabase pair also carries the news_articles
#: store switch (news_hunter/db_clients.py). refresh_brasil_energia_cookie.yml writes
#: clipping_cookies and stays on Supabase only.
NEWS_ARTICLES_WORKFLOWS = {
    "scan.yml", "backfill_snippets.yml", "dedupe_canonical_urls.yml", "repair_foreign_titles.yml",
    "purge_keyword_sense_exclusions.yml", "measure_source.yml", "diagnose_date_credibility.yml",
}
#: The target and the url are repository VARIABLES; the news_writer JWT is a SECRET.
MARKET_DB_ENV = {
    "MARKET_DB_TARGET": "${{ vars.MARKET_DB_TARGET }}",
    "MARKET_DB_URL": "${{ vars.MARKET_DB_URL }}",
    "MARKET_DB_NEWS_KEY": "${{ secrets.MARKET_DB_NEWS_KEY }}",
}
PUBLIC_WRITE_PING = {"HC_DB_PUBLIC_WRITE_URL": "${{ secrets.HC_DB_PUBLIC_WRITE_URL }}"}


def _step_envs():
    for path in WORKFLOWS:
        for job_id, job in _load(path)["jobs"].items():
            for i, step in enumerate(job["steps"]):
                yield path.name, f"{path.name}:{job_id}:step{i}", step.get("env") or {}


def test_news_articles_workflows_carry_the_store_switch_on_every_database_step():
    touched = set()
    for name, where, env in _step_envs():
        if "SUPABASE_SERVICE_KEY" in env and name != "refresh_brasil_energia_cookie.yml":
            touched.add(name)
            assert {k: env.get(k) for k in MARKET_DB_ENV} == MARKET_DB_ENV, where
        elif any(k.startswith("MARKET_DB_") for k in env):
            raise AssertionError(f"MARKET_DB_* on a step without the Supabase pair: {where}")
    assert touched == NEWS_ARTICLES_WORKFLOWS
    for path in WORKFLOWS:   # nowhere else either (workflow- or job-level env)
        assert ("MARKET_DB_" in path.read_text(encoding="utf-8")) == (path.name in NEWS_ARTICLES_WORKFLOWS), path.name


def test_only_the_scan_step_gets_the_direct_origin():
    """It holds the edge's path secret (news_hunter/market_route.py): a secret, never a variable, and
    in no other workflow, whose manual inputs and scripts are more ways for it to leak."""
    carriers = [(where, env) for _n, where, env in _step_envs() if "MARKET_DB_DIRECT_ORIGIN" in env]
    assert [where for where, _ in carriers] == ["scan.yml:scan:step3"]
    assert carriers[0][1]["MARKET_DB_DIRECT_ORIGIN"] == "${{ secrets.MARKET_DB_DIRECT_ORIGIN }}"
    assert [p.name for p in WORKFLOWS if "DIRECT_ORIGIN" in p.read_text(encoding="utf-8")] == ["scan.yml"]


def test_a_direct_path_that_is_down_fails_a_step_of_its_own_and_never_a_failed_scans():
    """SectorData's pager re-pages when the failing step changes: "the scan depended on Vercel" and "the
    scan saved nothing" must not be the same step. A red scan step skips the second one."""
    steps = _load(ROOT / ".github" / "workflows" / "scan.yml")["jobs"]["scan"]["steps"]
    scan = next(i for i, s in enumerate(steps) if "news_hunter_service.py" in s.get("run", ""))
    assert steps[scan]["id"] == "scan" and "name" not in steps[scan], "the pager's history knows it as `Run python ...`"
    assert not steps[scan].get("continue-on-error")
    (signal,) = steps[scan + 1:]
    assert signal["name"] == "Direct path to the market database"
    assert signal["if"] == "steps.scan.outputs.direct_path == 'down'"      # no always()/failure(): implies success()
    assert signal["run"].rstrip().endswith("exit 1") and "env" not in signal


def test_only_the_scan_pings_the_public_write_check():
    carriers = [(name, env) for name, _w, env in _step_envs() if "HC_DB_PUBLIC_WRITE_URL" in env]
    assert [name for name, _ in carriers] == ["scan.yml"]
    assert {k: carriers[0][1][k] for k in PUBLIC_WRITE_PING} == PUBLIC_WRITE_PING
