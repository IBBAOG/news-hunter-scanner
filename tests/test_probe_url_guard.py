"""The probe workflows (diagnose_feed, diagnose_snippet, measure_source, diagnose_date_credibility's
--dry-run / --feeds) refuse URLs that do not
point at the public internet before anything is fetched: they run on a self-hosted runner, and a
dispatch input naming the host, the cloud metadata service (169.254.169.254) or a private range
would otherwise read the host's network and print it into the job log (scripts/_public_url.py)."""
from __future__ import annotations

import socket

import pytest

from scripts import _public_url as guard
from scripts import diagnose_date_credibility, diagnose_feed, diagnose_snippet, measure_source


def _resolver(mapping):
    def resolve(host, port, type=0):      # noqa: A002 -- getaddrinfo's own keyword
        if host not in mapping:
            raise socket.gaierror("no such host")
        return [(socket.AF_INET6 if ":" in a else socket.AF_INET, socket.SOCK_STREAM, 6, "", (a, port))
                for a in mapping[host]]
    return resolve


@pytest.mark.parametrize("url", [
    "http://127.0.0.1/", "http://localhost/feed", "http://169.254.169.254/opc/v1/instance/",
    "http://[::1]:8080/", "http://[::ffff:169.254.169.254]/", "http://10.0.0.111:22/",
    "https://192.168.1.1/rss", "http://172.16.5.5/", "http://100.64.0.1/", "http://0.0.0.0/",
    "http://[fe80::1]/", "http://[fd00::1]/", "http://224.0.0.1/",
    "http://inward.example/", "http://mixed.example/",
    "file:///etc/passwd", "gopher://example.com/", "dict://example.com:11211/", "ftp://example.com/x",
    "example.com/feed", "http:///nohost", "http://[::1/",
])
def test_non_public_or_non_http_urls_are_refused(url):
    resolve = _resolver({"localhost": ["127.0.0.1"], "inward.example": ["10.1.2.3"],
                         "mixed.example": ["93.184.215.14", "169.254.169.254"]})
    assert guard.refusal(url, resolve) is not None, url


@pytest.mark.parametrize("url", [
    "https://www.reuters.com/rss", "http://93.184.215.14/feed", "https://[2606:4700::6810:84e5]/",
    "https://news.google.com/rss/search?q=petrobras&hl=en-US&gl=US&ceid=US:en",
    "https://unresolvable.invalid/feed",   # nothing to reach: the probe reports the DNS failure
])
def test_public_urls_pass(url):
    resolve = _resolver({"www.reuters.com": ["104.18.0.1"], "news.google.com": ["142.250.0.1", "2a00:1450::1"]})
    assert guard.refusal(url, resolve) is None, url


def test_refuse_non_public_names_the_first_offender(monkeypatch):
    monkeypatch.setattr(socket, "getaddrinfo", _resolver({"ok.example": ["8.8.8.8"]}))
    assert guard.refuse_non_public(["https://ok.example/a"]) is None
    msg = guard.refuse_non_public(["https://ok.example/a", "http://169.254.169.254/", "http://10.0.0.1/"])
    assert msg.startswith("REFUSING 'http://169.254.169.254/'") and "non-public" in msg


@pytest.mark.parametrize("main, argv", [
    (diagnose_feed.main, ["http://169.254.169.254/opc/v1/instance/"]),
    (diagnose_snippet.main, ["https://ok.example/a", "http://127.0.0.1:8080/"]),
    (measure_source.main, ["http://10.0.0.111/feed", "--allow-fallback-keywords"]),
    (diagnose_date_credibility.main, ["--dry-run", "http://169.254.169.254/opc/v1/instance/"]),
    (diagnose_date_credibility.main, ["--feeds", "https://ok.example/rss", "http://[::1]:5432/"]),
])
def test_each_probe_refuses_before_fetching_anything(monkeypatch, capsys, main, argv):
    monkeypatch.setattr(socket, "getaddrinfo", _resolver({"ok.example": ["8.8.8.8"]}))

    def no_network(*_a, **_k):
        raise AssertionError("nothing may be fetched or read for a refused URL")

    for mod in (diagnose_feed, diagnose_snippet, measure_source, diagnose_date_credibility):
        for name in ("_fetch_one", "fetch_html", "enrich_item", "get_config", "requests", "run_dry", "run_feeds",
                     "_fetch_standard_sitemap"):
            if hasattr(mod, name):
                monkeypatch.setattr(mod, name, no_network)
    assert main(argv) == 2
    assert "REFUSING" in capsys.readouterr().out
