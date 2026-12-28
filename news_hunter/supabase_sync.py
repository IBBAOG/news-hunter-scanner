"""Push de artigos novos para uma tabela `news_articles` no Supabase.

Integracao opcional: sem SUPABASE_URL + SUPABASE_SERVICE_KEY no ambiente, o
scanner segue funcionando 100% em modo local (SQLite). Falhas de rede/auth
tambem sao silenciosas — nunca derrubam o pipeline local.

Two stores (news_hunter/db_clients.py): the sink holds `client`, the client of
every `news_articles` read and write (A, the A1's PostgREST, when
MARKET_DB_TARGET=vm; else B, Supabase), and `state_client`, always B (the
keyword reads of store.get_config). Under the default target they are the SAME
client, so nothing changes until the variable flips. Under vm a missing
MARKET_DB_* variable raises DbConfigError from get_sink(): never a quiet
fallback to B. After a fully successful push through A, the external-vantage
check HC_DB_PUBLIC_WRITE_URL is pinged when set (02-host.md § 5).

Bandwidth budget (Supabase free = 5 GB/mes):
- So pushamos artigos NOVOS (flag `is_new` devolvido pelo upsert SQLite).
- Atualizacoes de titulo/snippet em artigos ja persistidos nao re-pushamos
  (raras apos o primeiro enrich — economia relevante em polls de 30s).
- Batch upsert: uma requisicao por scan, independente do tamanho da lista.
"""
from __future__ import annotations

import logging
import os
import re
import threading
import time
from typing import TYPE_CHECKING
from urllib.parse import quote

from .db_clients import TARGET_VM, DbConfigError, describe, resolve

if TYPE_CHECKING:
    from .date_credibility import StoredLookup
    from .store import Article

log = logging.getLogger(__name__)

# Cap de seguranca: nunca pusha mais que isso de uma vez. Defensivo contra
# primeiro-scan-da-vida (DB vazio) que pode produzir 200+ artigos novos.
MAX_BATCH = 100

_lock = threading.Lock()
_sink: "_SupabaseSink | None" = None


# Um `url=in.(...)` do PostgREST viaja na QUERY STRING, entao o limite real nao e
# a contagem de urls e sim o comprimento da requisicao depois do percent-encoding
# — e o encoding NAO e uniforme: uma url latina custa ~150 chars, uma url arabe
# ou chinesa custa ~257 (cada caractere vira %XX%XX). Chunks de 100 itens fixos
# passavam com fontes latinas e estouravam quando o lote pegava attaqa/alarabiya/
# yicai, devolvendo `{"message": "JSON could not be generated", "code": 400}` —
# uma mensagem que nao menciona tamanho nenhum e nao parece um erro de limite.
#
# O efeito era silencioso e caro: `_existing_translations` devolvia None, o
# `_preserve_translations` caia no ramo defensivo e ADIAVA as linhas em risco
# (133 por scan, medido 2026-08-20), ou seja, a protecao write-once das
# traducoes vivia degradada — e a mesma armadilha esperava qualquer lookup novo.
#
# Medido contra o projeto (2026-08-20, urls arabes reais): 95 urls / 24.400 chars
# passam, 100 / 25.680 dao 400. O teto fica em ~25 KB. Orcamos METADE disso, para
# caber base + demais parametros + headers e sobrar folga se o gateway apertar.
_MAX_QUERY_URL_CHARS = 12000
_MAX_QUERY_URLS = 100
# Database A (MARKET_DB_TARGET=vm) sits behind nginx on the A1, whose default
# `large_client_header_buffers 4 8k` caps the REQUEST LINE at 8,192 bytes and
# answers 414 past it. The budget above undercounts each url by 6 (the quotes
# and the comma are percent-encoded too: %22..%22%2C), so a full 12,000 chunk
# is a ~12.4-12.5 KB request line there. With 6,000 the widest request line is
# ~6.4 KB (measured on the wire from the real supabase-py client, Latin and
# Arabic urls, every in_ shape incl. dedupe's: tests/test_two_stores.py), and a
# 414 still splits instead of failing (_lookup_rows). B keeps the budget above.
_MAX_QUERY_URL_CHARS_A = 6000


def query_url_budget(sink) -> int:
    """The `url=in.(...)` budget of the store this sink's news_articles client talks to."""
    return _MAX_QUERY_URL_CHARS_A if getattr(sink, "store", None) == "A" else _MAX_QUERY_URL_CHARS

# The stored-date lookups of the date-credibility phase
# (_SupabaseSink._existing_dates). A 4xx is about THIS query (a Cloudflare 400,
# an over-long query string) and is bisected; LOOKUP_FAILURE_BUDGET caps the
# failed requests one lookup may spend doing that: enough to isolate one bad
# url in a 100-url chunk twice over (~9 failures each). A timeout, a 5xx or a
# transport error is about the DATABASE: the lookup stops at once, and bisecting
# would only multiply the load on a database that is already struggling.
LOOKUP_FAILURE_BUDGET = 20
# One request of a lookup, on a client of its own (the shared client waits up
# to supabase-py's default 120 s). Measured on the runner 2026-09-25: the two
# lookups of a full scan (~375 urls, 4-5 chunks) took 1.6-1.9 s in all, so a
# healthy chunk answers in well under a second.
LOOKUP_REQUEST_TIMEOUT = 4.0
# supabase-py's own default (DEFAULT_POSTGREST_CLIENT_TIMEOUT), restated because a client that
# brings its own httpx client (market_route) does not get it.
PUSH_REQUEST_TIMEOUT = 120.0
# Wall clock of one lookup, ~8x a healthy one. Past it, the urls not asked yet
# count as unanswered -- the pipeline then checks their pages as never seen.
# Two lookups per scan: a sick database adds at most ~2 x (8 + 4) s to a scan
# of ~30-51 s, far from the 5 minutes after which the next dispatch cancels it.
LOOKUP_DEADLINE = 8.0
# 4xx answers that are not about the query: bisecting them only spends requests.
_NOT_QUERY_4XX = frozenset({401, 407, 408, 429})
_STATUS_RE = re.compile(r"^\s*(?:HTTP Error )?([1-5]\d\d)\b")


def _lookup_failure_kind(exc: BaseException) -> str:
    """"query" when the request itself was refused (a 4xx), else "database".

    postgrest raises APIError with `code` = the HTTP status when the error body
    is not JSON (a Cloudflare page), or PostgREST's own code (PGRST1xx/2xx are
    request errors, PGRST0xx connection errors) or a Postgres SQLSTATE (class
    22 / 42: this query's data or syntax; 57014 statement timeout, 53xxx out
    of resources, 08xxx connection: the database). httpx timeouts and
    transport errors carry no status at all.
    """
    code = getattr(exc, "code", None)
    status: int | None = None
    if isinstance(code, int):
        status = code
    elif isinstance(code, str) and code.strip():
        c = code.strip().upper()
        if c.isdigit() and len(c) == 3:
            status = int(c)
        elif c.startswith("PGRST"):
            return "query" if c[5:6] in ("1", "2") else "database"
        else:
            return "query" if c[:2] in ("22", "42") else "database"
    if status is None:
        status = getattr(getattr(exc, "response", None), "status_code", None)
    if not isinstance(status, int):
        m = _STATUS_RE.match(str(exc))
        status = int(m.group(1)) if m else None
    if isinstance(status, int) and 400 <= status < 500 and status not in _NOT_QUERY_4XX:
        return "query"
    return "database"


def _chunk_urls_for_query(
    urls: list[str], max_chars: int = _MAX_QUERY_URL_CHARS
) -> list[list[str]]:
    """Divide urls em lotes que cabem numa query string do PostgREST.

    Corta por comprimento PERCENT-ENCODED (ver _MAX_QUERY_URL_CHARS; `max_chars`
    = query_url_budget(sink) for the store being asked), com um teto
    de itens por lote por seguranca. Uma url sozinha maior que o orcamento ainda
    sai no seu proprio lote: e melhor tentar e falhar naquela do que descartar
    silenciosamente uma linha do lookup.
    """
    chunks: list[list[str]] = []
    current: list[str] = []
    size = 0
    for u in urls:
        cost = len(quote(u, safe="")) + 3  # aspas + virgula
        if current and (size + cost > max_chars or len(current) >= _MAX_QUERY_URLS):
            chunks.append(current)
            current, size = [], 0
        current.append(u)
        size += cost
    if current:
        chunks.append(current)
    return chunks


def _lookup_rows(urls: list[str], max_chars: int, fetch, what: str) -> list[dict] | None:
    """Rows of `fetch(chunk)` over every chunk of `urls`, or None (lookup failed).

    A refusal about the QUERY (a 4xx: 414 from a request line over the gateway's
    limit, the Supabase 400 of an over-long query) splits the chunk in half and
    asks again, as _existing_dates does, so a mis-sized budget degrades into more
    requests instead of every scan deferring its rows. Still None, exactly as
    before the split existed: a database error (timeout, 5xx, transport), one
    url refused on its own, or LOOKUP_FAILURE_BUDGET refused requests spent.
    """
    from collections import deque

    rows: list[dict] = []
    queue = deque(_chunk_urls_for_query(urls, max_chars))
    refused = 0
    while queue:
        chunk = queue.popleft()
        try:
            rows.extend(fetch(chunk))
        except Exception as e:  # noqa: BLE001
            if (_lookup_failure_kind(e) == "query" and len(chunk) > 1
                    and refused < LOOKUP_FAILURE_BUDGET):
                refused += 1
                log.warning("lookup de %s: consulta recusada (%d urls), divido em duas: %s",
                            what, len(chunk), str(e)[:160])
                mid = len(chunk) // 2
                queue.appendleft(chunk[mid:])
                queue.appendleft(chunk[:mid])
                continue
            log.warning("lookup de %s falhou (%d urls): %s", what, len(chunk), e)
            return None
    return rows


#: healthchecks.io ping url of the check "SectorData A public write" (02-host.md
#: § 5, external vantage): pinged after each fully successful push through A, so
#: its silence means the Vercel -> VM path (rewrite, DNS, TLS, firewall, nginx)
#: or the scanner is broken; with MARKET_DB_DIRECT_ORIGIN set, the direct path instead
#: (market_route). A capability url: a secret, never logged.
PUBLIC_WRITE_PING_ENV = "HC_DB_PUBLIC_WRITE_URL"
PUBLIC_WRITE_PING_TIMEOUT = 5.0


def _create_client(url: str, key: str, options=None):
    """supabase-py's create_client, imported late (the scanner runs without it
    in local mode) and in ONE place, so tests can see every client made."""
    from supabase import create_client  # type: ignore[import-untyped]

    return create_client(url, key, options=options)


def _ping_public_write(url: str, rows: int) -> None:
    """Fail-soft GET of the external-vantage check. Never raises, never logs the
    url (requests puts it in its exception text, hence the type name only)."""
    try:
        import requests

        r = requests.get(url, timeout=PUBLIC_WRITE_PING_TIMEOUT)
    except Exception as e:  # noqa: BLE001
        log.warning("public write ping failed (%s)", type(e).__name__)
        return
    if r.status_code >= 400:
        log.warning("public write ping answered HTTP %d", r.status_code)
        return
    log.info("public write ping sent (%d rows upserted through A)", rows)


def _routed_options(route, timeout: float):
    """ClientOptions of a client whose requests take market_route's two paths."""
    from supabase import ClientOptions  # type: ignore[import-untyped]

    from .market_route import http_client

    return ClientOptions(httpx_client=http_client(route, timeout))


class _SupabaseSink:
    """Clientes lazy. Silencioso quando nao configurado (alvo padrao).

    `client`: news_articles (A under MARKET_DB_TARGET=vm, else B).
    `state_client`: the keyword reads, always B. The same object under the
    default target. DbConfigError (vm misconfigured) propagates.
    """

    def __init__(self) -> None:
        self.client = None
        self.state_client = None
        self.table = "news_articles"
        self.lookup_client = None
        self.store: str | None = None
        self.route = None        # market_route.Route when A has a direct path
        self._ping_url = ""
        targets = resolve()      # DbConfigError: vm without its variables
        if targets.target == TARGET_VM:
            self._init_two_stores(targets)
            return
        # Default target: B for everything, exactly as before the two-store split.
        ep = targets.news
        url, key = (ep.url, ep.key) if ep is not None else ("", "")
        self._url, self._key = url, key
        if not url or not key:
            log.info("Supabase desabilitado (SUPABASE_URL/SUPABASE_SERVICE_KEY ausentes)")
            return
        try:
            self.client = _create_client(url, key)
            self.state_client = self.client
            self.store = "B"
            log.info("Supabase habilitado (target: %s)", url)
        except ImportError:
            log.warning("Pacote 'supabase' nao instalado — pip install supabase")
        except Exception as e:  # noqa: BLE001
            log.warning("Supabase init falhou: %s", e)

    def _init_two_stores(self, targets) -> None:
        """MARKET_DB_TARGET=vm: news_articles on A, keywords on B. A client that
        cannot be built is a configuration error, not a disabled sink."""
        news, state = targets.news, targets.state
        self._url, self._key = news.url, news.key
        try:
            if news.direct:
                from .market_route import Route

                self.route = Route(news.direct, news.url)
                self.client = _create_client(news.url, news.key,
                                             options=_routed_options(self.route, PUSH_REQUEST_TIMEOUT))
            else:
                self.client = _create_client(news.url, news.key)
            self.state_client = _create_client(state.url, state.key)
        except Exception as e:  # noqa: BLE001
            raise DbConfigError(
                f"MARKET_DB_TARGET=vm: could not build the clients ({type(e).__name__}: {e})"
            ) from e
        self.store = news.store
        self._ping_url = os.environ.get(PUBLIC_WRITE_PING_ENV, "").strip()
        log.info("two stores: %s", describe(targets))

    def _existing_published_at(self, urls: list[str]) -> dict[str, str] | None:
        """Le published_at das linhas que JA existem. None se a consulta falhar.

        Devolve o valor cru (ISO string) — vai direto de volta no payload do
        upsert, sem round-trip por datetime.
        """
        if self.client is None or not urls:
            return {}
        rows = _lookup_rows(
            urls, query_url_budget(self),
            lambda chunk: self.client.table(self.table).select("url, published_at")
            .in_("url", chunk).execute().data or [],
            "published_at",
        )
        if rows is None:
            return None
        out: dict[str, str] = {}
        for r in rows:
            url, pub = r.get("url"), r.get("published_at")
            if url and pub:
                out[url] = pub
        return out

    def _lookup_client(self):
        """The client the date lookups use: its own, with LOOKUP_REQUEST_TIMEOUT.

        A separate connection, too: a lookup abandoned on its timeout never
        shares a stream with the upsert that follows. Falls back to the shared
        client when a second one cannot be built (and in tests).
        """
        lc = getattr(self, "lookup_client", None)
        if lc is not None:
            return lc
        url, key = getattr(self, "_url", ""), getattr(self, "_key", "")
        if url and key and self.client is not None:
            route = getattr(self, "route", None)
            try:
                from supabase import ClientOptions  # type: ignore[import-untyped]

                lc = _create_client(url, key, options=(
                    _routed_options(route, LOOKUP_REQUEST_TIMEOUT) if route is not None
                    else ClientOptions(postgrest_client_timeout=LOOKUP_REQUEST_TIMEOUT)))
            except Exception as e:  # noqa: BLE001
                log.warning("cliente de lookup (timeout curto) falhou, uso o compartilhado: %s", e)
        self.lookup_client = lc or self.client
        return self.lookup_client

    def _existing_dates(self, urls: list[str]) -> "StoredLookup":
        """published_at + created_at of the rows that already exist, per url.

        The date-credibility phase (pipeline._run_date_credibility) needs both:
        a feed that dates a stored url later than min(published_at, created_at)
        + tolerance is re-stamping. created_at is write-once (column DEFAULT
        now(), never in an upsert payload), so it still holds the first-seen
        time of a row whose published_at an earlier re-stamp already pushed
        forward. Empty when the client is not configured (local runs).

        Failure is per url, never "all or nothing" (StoredLookup.failed; the
        caller treats those urls as never seen and checks their pages):
          * a 4xx is about the query -- the chunk is bisected (no retry: a 4xx
            repeats), so one url whose query keeps failing (a Cloudflare 400,
            an over-long query) ends up alone in StoredLookup.bad; once
            LOOKUP_FAILURE_BUDGET refused requests are spent, the rest is
            failed without asking;
          * a timeout, a 5xx or a transport error is about the database -- the
            lookup stops at once and every url not answered yet is failed
            (StoredLookup.unavailable says why);
          * past LOOKUP_DEADLINE of wall clock the lookup stops the same way.

        Sequential, on purpose. Measured on the runner 2026-09-25: the same
        chunks sent from 4 threads over the client's shared HTTP/2 connection
        failed with `ConnectionTerminated` and Cloudflare "400 Bad Request".
        """
        from collections import deque

        from .date_credibility import StoredDates, StoredLookup, parse_stored_timestamp

        out = StoredLookup()
        client = self._lookup_client() if self.client is not None else None
        if client is None or not urls:
            return out
        t0 = time.monotonic()
        budget = LOOKUP_FAILURE_BUDGET
        queue = deque(_chunk_urls_for_query(urls, query_url_budget(self)))

        def _give_up(reason: str, chunk: list[str]) -> None:
            out.unavailable = reason
            out.failed.update(chunk)
            while queue:
                out.failed.update(queue.popleft())

        while queue:
            chunk = queue.popleft()
            if time.monotonic() - t0 > LOOKUP_DEADLINE:
                _give_up(f"deadline {LOOKUP_DEADLINE:.0f}s", chunk)
                break
            try:
                res = (
                    client.table(self.table)
                    .select("url, published_at, created_at")
                    .in_("url", chunk)
                    .execute()
                )
            except Exception as e:  # noqa: BLE001
                if _lookup_failure_kind(e) == "database":
                    _give_up(f"{type(e).__name__}: {e!s}"[:160], chunk)
                    break
                budget -= 1
                if len(chunk) == 1:
                    out.failed.update(chunk)
                    out.bad.update(chunk)
                    log.warning("lookup de datas gravadas: url recusada pela consulta (%s): %s",
                                chunk[0][:120], e)
                    if budget <= 0:
                        _give_up(f"budget of {LOOKUP_FAILURE_BUDGET} refused queries spent", [])
                        break
                elif budget <= 0:
                    _give_up(f"budget of {LOOKUP_FAILURE_BUDGET} refused queries spent", chunk)
                    break
                else:
                    mid = len(chunk) // 2
                    queue.appendleft(chunk[mid:])
                    queue.appendleft(chunk[:mid])
                continue
            for r in res.data or []:
                url = r.get("url")
                if url:
                    out.found[url] = StoredDates(
                        published_at=parse_stored_timestamp(r.get("published_at")),
                        created_at=parse_stored_timestamp(r.get("created_at")),
                    )
        out.seconds = time.monotonic() - t0
        if out.failed:
            log.warning(
                "lookup de datas gravadas: %d de %d urls sem resposta em %.1fs (%s)",
                len(out.failed), len(urls), out.seconds,
                out.unavailable or f"{len(out.bad)} url(s) recusada(s)",
            )
        return out

    def _freeze_approx_dates(
        self, articles: list["Article"]
    ) -> tuple[list["Article"], dict[str, str]]:
        """Write-once para datas fabricadas.

        Um published_at aproximado (now() de primeira descoberta, ou clamp de
        timestamp futuro) e um CHUTE, nao um fato. Re-aplica-lo a cada scan faz
        o artigo se auto-renovar para sempre: como a data e sempre "agora", ele
        nunca sai da janela de 24h, logo continua sendo re-descoberto e
        re-carimbado — foi assim que noticias do Brasil Energia de 28-29/07
        apareceram no topo do feed em 04/08 como "13m ago".

        Regra: se a linha ja existe com uma data, ela vence. Se e nova, o
        carimbo aproximado entra (uma unica vez).

        A REAL date found by a later scan only lands when it is EARLIER than the
        stored one. Since migration 20272100000000 (trigger
        trg_news_articles_published_at_monotone, BEFORE UPDATE OF published_at,
        live in production) an UPDATE can only move published_at backwards: a
        later value is silently replaced by the stored one in the database,
        unless the session sets news_hunter.allow_published_at_forward. A row
        stamped too late stays curable (the earlier real date lands); a row
        stamped too early is no longer "corrected forward" by a scan.

        Se o lookup falhar, os aproximados sao deixados de fora deste push (o
        proximo scan tenta de novo em ~5 min): perder uma insercao e reversivel,
        re-carimbar nao e.
        """
        approx = [a for a in articles if a.published_is_approx]
        if not approx:
            return articles, {}
        known = self._existing_published_at([a.url for a in approx])
        if known is None:
            log.warning(
                "push: %d artigos com data aproximada adiados (lookup indisponivel)",
                len(approx),
            )
            return [a for a in articles if not a.published_is_approx], {}
        overrides = {a.url: known[a.url] for a in approx if known.get(a.url)}
        if overrides:
            log.info(
                "push: %d/%d datas aproximadas preservadas da linha existente",
                len(overrides), len(approx),
            )
        return articles, overrides

    def _existing_translations(
        self, urls: list[str]
    ) -> dict[str, dict] | None:
        """Le o overlay multilingue das linhas que JA existem.

        Devolve {url: {source_lang, title_original, title_en, snippet_en}} para
        as urls encontradas (dicts crus do PostgREST). {} quando o cliente nao
        esta configurado. None quando a consulta FALHA — o chamador entao adia
        as linhas em risco, igual _freeze_approx_dates faz com datas.
        """
        if self.client is None or not urls:
            return {}
        rows = _lookup_rows(
            urls, query_url_budget(self),
            lambda chunk: self.client.table(self.table)
            .select("url, source_lang, title_original, title_en, snippet_en")
            .in_("url", chunk).execute().data or [],
            "traducoes",
        )
        if rows is None:
            return None
        return {r["url"]: r for r in rows if r.get("url")}

    def _preserve_translations(
        self, articles: list["Article"]
    ) -> tuple[list["Article"], dict[str, dict]]:
        """Write-once para traducoes: nunca sobrescreve uma traducao com NULL.

        Uma linha estrangeira traduzida no scan N, re-vista no scan N+1 enquanto
        ACIMA do cap de traducao (nao selecionada), chega aqui com title_en/
        snippet_en None. Escrita crua, ela ANULA o overlay ingles ja gravado — a
        manchete do feed /news-hunter volta a piscar no idioma nativo. Espelha o
        _freeze_approx_dates: le o overlay gravado e faz COALESCE por baixo dos
        campos vazios do candidato (o valor gravado vence quando o novo e vazio;
        uma re-traducao legitima, com title_en preenchido, ainda sobrescreve).

        So linhas que PODEM regredir sao consultadas: estrangeiras ou de tag
        legada (nunca pt/en, que jamais carregam overlay ingles) cujo title_en
        OU snippet_en de entrada esteja vazio.

        Devolve (articles_a_enviar, overrides), overrides[url] = so os campos a
        restaurar do banco. Em falha de lookup, as linhas em risco (title_en de
        entrada vazio) sao adiadas DESTE push e re-tentadas no proximo scan —
        adiar um update e reversivel, regredir uma manchete nao e.
        """
        at_risk = [a for a in articles if _may_regress_translation(a)]
        if not at_risk:
            return articles, {}
        stored = self._existing_translations([a.url for a in at_risk])
        if stored is None:
            deferred = {
                a.url for a in at_risk if not (a.title_en or "").strip()
            }
            if deferred:
                log.warning(
                    "push: %d traducoes adiadas (lookup indisponivel — nunca "
                    "sobrescrever com NULL)",
                    len(deferred),
                )
            return [a for a in articles if a.url not in deferred], {}
        overrides: dict[str, dict] = {}
        for a in at_risk:
            row = stored.get(a.url)
            if not row:
                continue  # url nova: nada gravado a preservar, escreve como esta
            keep: dict = {}
            for f in _OVERLAY_FIELDS:
                incoming = getattr(a, f, None)
                is_empty = incoming is None or (
                    isinstance(incoming, str) and not incoming.strip()
                )
                if is_empty and row.get(f):
                    keep[f] = row[f]
            if keep:
                overrides[a.url] = keep
        if overrides:
            n_titles = sum(1 for v in overrides.values() if "title_en" in v)
            log.info(
                "push: %d traducoes preservadas da linha existente "
                "(%d manchetes protegidas de regressao)",
                len(overrides), n_titles,
            )
        return articles, overrides

    def push(self, articles: list["Article"]) -> int:
        """Faz upsert em chunks de MAX_BATCH. Retorna total de rows enviadas.

        Dedup por URL é obrigatório: Postgres rejeita ON CONFLICT DO UPDATE com
        erro 21000 quando a mesma constraint key (url) aparece duas vezes no
        mesmo INSERT — o batch inteiro é abortado. Mantemos o último candidato
        de cada URL (mais recente em `found_at`).
        """
        if self.client is None or not articles:
            return 0
        deduped: dict[str, "Article"] = {}
        for a in articles:
            existing = deduped.get(a.url)
            if existing is None or a.found_at >= existing.found_at:
                deduped[a.url] = a
        unique, date_overrides = self._freeze_approx_dates(list(deduped.values()))
        unique, tx_overrides = self._preserve_translations(unique)
        total = 0
        n_snippet_protected = 0
        for i in range(0, len(unique), MAX_BATCH):
            chunk = unique[i:i + MAX_BATCH]
            rows = [
                _article_to_row(
                    a, date_overrides.get(a.url), tx_overrides.get(a.url)
                )
                for a in chunk
            ]
            with_snippet, without_snippet = _split_on_snippet(rows)
            n_snippet_protected += len(without_snippet)
            for payload in (with_snippet, without_snippet):
                if not payload:
                    continue
                try:
                    self.client.table(self.table).upsert(
                        payload, on_conflict="url"
                    ).execute()
                    total += len(payload)
                except Exception as e:  # noqa: BLE001
                    log.warning("Supabase push falhou (%d rows): %s", len(payload), e)
                    return total
        if n_snippet_protected:
            log.info(
                "push: %d linhas enviadas SEM a coluna snippet "
                "(snippet gravado preservado)",
                n_snippet_protected,
            )
        # External vantage (02-host.md § 5): only a push that went through A
        # whole (an early `return total` above never gets here) and wrote rows.
        ping_url = getattr(self, "_ping_url", "")
        if total and ping_url and getattr(self, "store", None) == "A":
            _ping_public_write(ping_url, total)
        return total


def _split_on_snippet(rows: list[dict]) -> tuple[list[dict], list[dict]]:
    """Separa as linhas em (com snippet, sem snippet) — a segunda SEM a coluna.

    Write-once para o snippet nativo, pelo mesmo motivo de _preserve_translations
    e _freeze_approx_dates, e o caso e ainda mais agudo: o scanner e stateless e
    RE-ENVIA a mesma linha a cada scan (~355 rows a cada 5 min contra ~7 artigos
    realmente novos). Um artigo cujo corpo foi buscado no scan N chega no scan
    N+1 com snippet vazio — porque o feed nao o traz e o item nao foi sorteado
    dentro do cap de backfill — e um upsert cru gravaria essa string vazia por
    cima do texto que ja custou um fetch. O trabalho se desfazia sozinho a cada
    5 minutos.

    A protecao aqui nao custa NENHUMA leitura: em vez de ler o valor gravado e
    fazer COALESCE (o que _preserve_translations precisa fazer, porque escreve
    quatro campos), simplesmente OMITIMOS a chave `snippet` do payload. O
    PostgREST monta a lista de colunas a partir das chaves presentes, entao a
    coluna some do `ON CONFLICT ... DO UPDATE SET` e o valor gravado fica
    intacto. Em INSERT de linha nova ela assume o DEFAULT '' da coluna
    (news_articles.snippet e NOT NULL DEFAULT ''), que e exatamente o que
    escreveriamos.

    A separacao em duas listas e obrigatoria: o PostgREST normaliza um payload
    heterogeneo para a UNIAO das chaves e preenche as ausentes — omitir a chave
    em ALGUMAS linhas de um mesmo batch reintroduziria a escrita vazia. Cada
    chamada leva um payload de chaves uniformes.
    """
    with_snippet: list[dict] = []
    without_snippet: list[dict] = []
    for r in rows:
        if (r.get("snippet") or "").strip():
            with_snippet.append(r)
        else:
            r.pop("snippet", None)
            without_snippet.append(r)
    return with_snippet, without_snippet


# Overlay multilingue (§4). Estes campos NUNCA podem regredir para NULL por cima
# de um valor gravado — write-once, igual ao published_at fabricado. title_en e o
# que um leitor VE piscar de volta ao idioma nativo, mas os quatro sao protegidos
# em bloco via _preserve_translations.
_OVERLAY_FIELDS = ("source_lang", "title_original", "title_en", "snippet_en")


def _may_regress_translation(a: "Article") -> bool:
    """True se escrever esta linha como esta puder ANULAR um overlay ja gravado.

    So linhas com tag ESTRANGEIRA (source_lang setado e != pt/en) carregam
    overlay ingles. Nativas pt/en e untagged/legadas (source_lang None) sao
    isentas — jamais tem traducao gravada, entao consulta-las por scan seria
    varrer o firehose PT inteiro (a maioria das linhas) a toa. Uma linha
    estrangeira com title_en OU snippet_en de entrada vazio e candidata: o banco
    pode ter uma traducao que o candidato (re-visto, acima do cap ou que falhou)
    nao traz.
    """
    lang = (a.source_lang or "").strip().lower()
    if not lang or lang in ("pt", "en"):
        return False
    return (
        not (a.title_en and a.title_en.strip())
        or not (a.snippet_en and a.snippet_en.strip())
    )


def already_translated_urls(urls: list[str]) -> set[str] | None:
    """URLs de `urls` que JA carregam title_en nao-nulo no banco.

    Deixa _run_translation pular re-traducoes: o cap por scan drena o backlog de
    itens ainda-nao-traduzidos monotonicamente, em vez de gastar cada scan nos
    mesmos primeiros N (que podem ja estar prontos) e nunca alcancar a cauda.
    Fail-soft: None quando o Supabase esta indisponivel ou o lookup falha — o
    chamador trata None (e {} vazio) como "nao pular nada" (comportamento antigo;
    o guard de _preserve_translations impede regressao de qualquer forma).
    """
    if not urls:
        return set()
    try:
        stored = get_sink()._existing_translations(urls)
    except Exception as e:  # noqa: BLE001
        log.warning("already_translated_urls falhou: %s", e)
        return None
    if stored is None:
        return None
    return {u for u, r in stored.items() if (r.get("title_en") or "").strip()}


def _article_to_row(
    a: "Article",
    published_override: str | None = None,
    tx_override: dict | None = None,
) -> dict:
    """Serializa Article para o schema da tabela `news_articles`.

    `published_override`: data ja gravada na linha existente, usada quando a
    data do candidato e aproximada (write-once — ver _freeze_approx_dates).
    `tx_override`: overlay multilingue ja gravado, a restaurar por baixo dos
    campos vazios do candidato (write-once — ver _preserve_translations). So
    contem os campos onde o candidato e vazio e o banco tem valor, entao o
    `tx.get(campo, valor_do_candidato)` faz o COALESCE (gravado vence o vazio;
    valor novo nao-vazio do candidato vence — re-traducao continua possivel).
    """
    if published_override:
        published = published_override
    else:
        published = a.published_at.isoformat() if a.published_at else None
    tx = tx_override or {}
    return {
        "url": a.url,
        "domain": a.domain,
        "source_name": a.source_name,
        "title": a.title,
        "snippet": a.snippet,
        "published_at": published,
        "found_at": a.found_at.isoformat(),
        "matched_keywords": list(a.matched_keywords),
        # Multilingual overlay (§4). None serializa para SQL NULL, entao PT/EN e
        # scans legados seguem inalterados. O write-once vive em
        # _preserve_translations: uma linha re-vista acima do cap chega com
        # title_en=None e SERIA gravada como NULL por cima da traducao existente
        # — o COALESCE via tx_override impede exatamente essa regressao.
        "source_lang": tx.get("source_lang", a.source_lang),
        "title_original": tx.get("title_original", a.title_original),
        "title_en": tx.get("title_en", a.title_en),
        "snippet_en": tx.get("snippet_en", a.snippet_en),
    }


def existing_dates(urls: list[str]) -> "StoredLookup":
    """Module-level door to _SupabaseSink._existing_dates (see there).

    Never raises and never answers "all or nothing": urls whose query failed
    come back in `.failed` and the caller decides for those rows alone.
    """
    from .date_credibility import StoredLookup

    if not urls:
        return StoredLookup()
    try:
        return get_sink()._existing_dates(urls)
    except Exception as e:  # noqa: BLE001
        log.warning("existing_dates falhou: %s", e)
        return StoredLookup(failed=set(urls), unavailable=f"{type(e).__name__}: {e!s}"[:160])


def urls_with_snippet(urls: list[str]) -> set[str] | None:
    """Quais destas URLs JA tem snippet gravado. None se a consulta falhar.

    O scanner e stateless: sem esta pergunta ele nao sabe distinguir "artigo
    novo, nunca enriquecido" de "artigo cujo corpo ja foi buscado ha tres dias",
    e gastaria o orcamento de backfill re-baixando os mesmos artigos para sempre.

    Deliberadamente devolve so a coluna `url`, nao o texto: quem chama quer
    apenas decidir se paga um fetch, e o valor gravado ja esta protegido por
    _split_on_snippet. Pedir o snippet inteiro multiplicaria por ~4 o trafego de
    um scan que roda a cada 5 minutos contra uma cota de 5 GB/mes.

    `neq("snippet", "")` cobre os dois estados de "sem snippet": a coluna e
    NOT NULL DEFAULT '', entao vazio e sempre string vazia.
    """
    sink = get_sink()
    if sink.client is None or not urls:
        return set()
    rows = _lookup_rows(
        urls, query_url_budget(sink),
        lambda chunk: sink.client.table(sink.table).select("url")
        .in_("url", chunk).neq("snippet", "").execute().data or [],
        "snippets",
    )
    if rows is None:
        return None
    return {r["url"] for r in rows if r.get("url")}


def get_sink() -> _SupabaseSink:
    """Singleton: inicializa o cliente na primeira chamada.

    A DbConfigError (MARKET_DB_TARGET=vm without its variables) is not cached:
    every call raises it again, so no caller ever gets a half-built sink.
    """
    global _sink
    if _sink is not None:
        return _sink
    with _lock:
        if _sink is None:
            _sink = _SupabaseSink()
    return _sink


def reset_sink() -> None:
    """Forget the singleton (tests; a long-lived process after an env change)."""
    global _sink
    with _lock:
        _sink = None


def direct_path_problem() -> str | None:
    """Why this process gave up the direct path to A (market_route), or None. Logs which path
    the requests took. Never builds a sink: a scan that touched no database has no path."""
    route = getattr(_sink, "route", None)
    if route is None:
        return None
    log.info("market database paths: %d requests direct, %d through /db",
             route.sent["direct"], route.sent["vercel"])
    return route.down


def push_new(articles: list["Article"]) -> int:
    """Helper de alto nivel: pega o sink e envia. Usado por store.upsert_articles.

    Envelopado em try/except — nunca aborta o pipeline local.
    """
    if not articles:
        return 0
    try:
        return get_sink().push(articles)
    except Exception as e:  # noqa: BLE001
        log.warning("push_new falhou: %s", e)
        return 0
