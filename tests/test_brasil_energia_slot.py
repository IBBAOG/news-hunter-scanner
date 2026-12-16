"""scan.yml's dispatch of the Brasil Energia scan (scripts/brasil_energia_slot.py).

The clock is cron-job.org's 5-minute dispatch of scan.yml (runs created 3-9 s
past each tick, 2026-12-16): exactly the :25 and :55 runs of every hour may
dispatch, even when GitHub creates the run up to ~4 min late, and nothing else.
"""
from __future__ import annotations

import io
import urllib.error

import pytest

import scripts.brasil_energia_slot as slot

ENV = {"GITHUB_REPOSITORY": "IBBAOG/news-hunter-scanner", "GITHUB_RUN_ID": "42",
       "GH_TOKEN": "t", "GITHUB_RUN_ATTEMPT": "1"}


class _Api:
    def __init__(self, created="2026-12-16T15:25:04Z", get_status=200, post_status=204, body_on_error=False):
        self.created, self.get_status, self.post_status = created, get_status, post_status
        self.body_on_error = body_on_error
        self.calls = []

    def __call__(self, method, path, token, body=None):
        self.calls.append((method, path, token, body))
        if method == "GET":
            ok = self.get_status == 200 or self.body_on_error
            return self.get_status, ({"created_at": self.created} if ok else None)
        return self.post_status, None


@pytest.mark.parametrize("late", ["00:03", "00:09", "00:59", "03:59", "04:59"])
def test_exactly_the_25_and_55_ticks_of_every_hour_dispatch(late):
    for hour in (0, 13, 23):
        hits = [tick for tick in range(0, 60, 5)
                if slot.in_slot(f"2026-12-16T{hour:02d}:{tick + int(late[:2]):02d}:{late[3:]}Z")]
        assert hits == [25, 55], (hour, late, hits)


def test_the_neighbouring_minutes_do_not_dispatch():
    for minute in (20, 24, 30, 50, 54, 0, 4):
        assert not slot.in_slot(f"2026-12-16T15:{minute:02d}:05Z"), minute


def test_a_slot_run_dispatches_the_be_workflow_on_main(capsys):
    api = _Api()
    assert slot.dispatch(ENV, api) == 0
    assert api.calls == [
        ("GET", "/repos/IBBAOG/news-hunter-scanner/actions/runs/42", "t", None),
        ("POST", "/repos/IBBAOG/news-hunter-scanner/actions/workflows/scan_brasil_energia.yml/dispatches",
         "t", {"ref": "main"}),
    ]
    assert "dispatched scan_brasil_energia.yml" in capsys.readouterr().out


def test_a_run_outside_the_windows_only_reads_its_own_run(capsys):
    api = _Api(created="2026-12-16T15:30:05Z")
    assert slot.dispatch(ENV, api) == 0
    assert [c[0] for c in api.calls] == ["GET"]
    assert "not a Brasil Energia slot" in capsys.readouterr().out


def test_a_re_run_attempt_never_dispatches_again():
    api = _Api()
    assert slot.dispatch({**ENV, "GITHUB_RUN_ATTEMPT": "2"}, api) == 0
    assert api.calls == []


@pytest.mark.parametrize("post_status", [200, 204])
def test_both_documented_success_answers_are_accepted(post_status):
    assert slot.dispatch(ENV, _Api(post_status=post_status)) == 0


@pytest.mark.parametrize("api", [_Api(post_status=403), _Api(post_status=422), _Api(get_status=404),
                                 _Api(get_status=500, body_on_error=True)])
def test_a_refused_call_fails_the_job_with_an_annotation(api, capsys):
    assert slot.dispatch(ENV, api) == 1
    out = capsys.readouterr().out
    assert out.startswith("::error title=Brasil Energia dispatch::") and out.count("\n") == 1
    assert [c[0] for c in api.calls].count("POST") <= (1 if api.get_status == 200 else 0)


def test_an_http_error_is_a_status_not_a_traceback(monkeypatch):
    def refuse(req, timeout):
        raise urllib.error.HTTPError(req.full_url, 403, "Forbidden", {}, io.BytesIO(b"{}"))
    monkeypatch.setattr(slot.urllib.request, "urlopen", refuse)
    assert slot._api("POST", "/x", "t", {"ref": "main"}) == (403, None)


def test_main_turns_network_and_env_errors_into_a_red_annotated_job(monkeypatch, capsys):
    def down(req, timeout):
        raise urllib.error.URLError("Name or service\nnot known")
    monkeypatch.setattr(slot.urllib.request, "urlopen", down)
    for k, v in ENV.items():
        monkeypatch.setenv(k, v)
    assert slot.main(["x", "dispatch"]) == 1
    out = capsys.readouterr().out
    assert out.startswith("::error title=Brasil Energia dispatch::URLError") and out.count("\n") == 1
    monkeypatch.delenv("GH_TOKEN")
    assert slot.main(["x", "dispatch"]) == 1
    assert "KeyError" in capsys.readouterr().out
    assert slot.main(["x"]) == 2
