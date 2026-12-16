"""Orquestracao: coletar -> filtrar -> enriquecer -> persistir."""
from __future__ import annotations

import logging
import time
from concurrent.futures import ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from urllib.parse import unquote

from .date_credibility import (
    FreshSpike,
    PageEvidence,
    ParsedDate,
    clean_display_title,
    fresh_spike,
    is_batch,
    is_older,
    largest_batch,
    page_seen,
    reset_scan as reset_page_evidence,
    restamps,
    rotate_budget,
    shared_page_date,
    site_was_read,
    split_source_suffix,
)
from . import gnews_guard
from .enrich import _resolve_google_news_url, enrich_item, fetch_page_evidence, source_name_for
from .gnews_guard import DECODER_BREAKER, GNewsDeferred, GNewsTransient, wrapper_key
from .fetcher import RawItem, iter_collect

from .filter import matches_keywords, strip_related, within_window
from .keyword_senses import drop_own_name, drop_sense_excluded
from .sources import HOMEPAGE_SCRAPERS, LANGUAGES, RECENT_ONLY_SCRAPERS
from .source_filter import describe as describe_source_filter, is_allowlist_run, is_selected
from .zero_yield import new_stage_stats
from .store import (
    Article,
    excluded_url_reason,
    existing_dates,
    finish_run,
    get_cached_snippets,
    get_config,
    normalize_url,
    start_run,
    upsert_articles,
    urls_with_snippet,
)

log = logging.getLogger(__name__)

ENRICH_WORKERS = 24
# Workers de resolucao separados: gnewsdecoder sofre rate-limit acima de
# ~6 chamadas paralelas ao Google; com 6 workers cada chamada leva ~1.5s.
RESOLVE_WORKERS = 6
# Deadline de enrich sobre URLs ja resolvidas (fetch_html = 6s/item max).
ENRICH_DEADLINE = 18.0
# Deadline adicional para aguardar resolucoes pendentes apos collect.
# Was 16s, sized for 56 items. Since Wave 5 (2026-09-14) a scan submits
# 250-400 wrappers, and the 16s wait expired on most scans: Candidatos is logged
# exactly 16.0s after the feed summary (2026-09-17 14:05/14:10/14:15 and
# 2026-10-19 19:00), with the unfinished tail cancelled. The tail is not random:
# it is the domains whose site: query returns last, i.e. the END of each EN
# cohort (zawya, aljazeera, mees, interfax in cohort 1; barrons; timesofisrael,
# aa.com.tr/en; icis), which then sit at zero for whole scans while their
# measured 24h query passes 20 items (zawya, measure_source 39307905049).
# Observed throughput is ~9-10 decodes/s across the 6 workers, so 400 wrappers
# need ~40s from the start of collect; with collect taking 13-22s, 36s of extra
# wait covers the worst scan seen. Cost: up to +20s per scan on a ~75s job that
# runs every 5 min (timeout-minutes 8).
RESOLVE_EXTRA = 36.0

# --- Lede rescue (added 2026-06-09) -----------------------------------------
# Em fast_mode (o unico modo do scanner cloud) so casavamos keyword contra
# titulo + summary do RSS. Fontes editoriais (ex.: eixos "Comece seu dia")
# trazem titulos espertos e descriptions curtas (< SNIPPET_MIN_RSS_CHARS) cujo
# texto nao contem a keyword, mesmo quando o LEDE do corpo e claramente sobre
# petroleo/gas. Resultado: artigos relevantes sumiam silenciosamente.
#
# A correcao: para itens de RSS (titulo+data ja presentes) que passaram a
# janela mas NAO casaram no titulo nem no summary, buscamos o corpo (lede,
# primeiros paragrafos) de um subconjunto LIMITADO por scan e re-validamos a
# keyword. Mantem o caminho rapido rapido: so paga fetch_html nos near-miss,
# com cap global + por dominio + deadline proprio.
LEDE_RESCUE_WORKERS = 12
LEDE_RESCUE_DEADLINE = 14.0   # teto para a fase de lede (fetch_html = 6s/item)
LEDE_RESCUE_CAP = 40          # max fetches de lede por scan (global)
LEDE_RESCUE_CAP_DOMAIN = 8    # max fetches de lede por dominio por scan

# --- Stage 3d: snippet backfill (added 2026-08-20) --------------------------
# O lede rescue busca o corpo de quem NAO casou keyword. O espelho disso nunca
# existiu: um item que casou NO TITULO era guardado com snippet vazio e ninguem
# mais ia buscar o corpo dele. Como fontes cobertas so por Google News (Brasil
# 247, Agencia iNFRA, Reuters...) chegam sem description nenhuma, elas entravam
# SEMPRE assim — 1.026 das 1.383 linhas de 24h (74%) estavam sem snippet quando
# isto foi medido, e o feed mostrava so manchetes.
#
# Esta fase e o espelho: pega os itens JA APROVADOS que ainda estao sem snippet,
# do mais novo para o mais velho, e busca o corpo de um subconjunto capado.
# Ordenar por published_at DESC importa: artigo novo e sempre o mais novo, entao
# ele ganha o cap mesmo quando o backlog e grande.
#
# NAO re-valida keyword (o item ja passou) — o snippet aqui e display. E NAO
# custa um fetch por artigo por scan: urls_with_snippet() pergunta ao banco
# quais ja tem texto gravado, senao o scanner (stateless) re-baixaria os mesmos
# artigos a cada 5 minutos para sempre.
SNIPPET_BACKFILL_WORKERS = 20
SNIPPET_BACKFILL_DEADLINE = 15.0   # teto da fase (fetch_html = 6s/item)
# Cap dimensionado pela latencia MEDIDA no runner, nao por cautela: os fetches
# do backfill vieram em 0,40-2,19s (diagnose_snippet, 2026-08-20), entao 60
# fetches em 20 workers cabem folgados nos 15s. Sao ~17k fetches/dia espalhados
# por ~70 dominios (~10/hora/dominio) — educado — e e o que faz o backlog drenar
# em horas em vez de dias. O lede rescue, ao lado, ja gasta 40/scan.
SNIPPET_BACKFILL_CAP = 60          # max fetches por scan (global)
# 2, nao 6, agora que o backlog drenou. No regime permanente quase tudo que
# sobra sem corpo e dominio que o WAF recusa (reuters 401/DataDome,
# investing/alarabiya/arabnews/bloomberg 403) — eles reaparecem em todo scan e
# nunca preenchem. Com 6 cada um deles queimava seis vagas por scan para nada;
# com 2 o desperdicio cai 3x e mais dominios sao atendidos por rodada. Fonte
# alcancavel nao perde nada: ela sai da fila assim que preenche (o snippet
# gravado e write-once), e o reparo em massa e trabalho do backfill_snippets,
# que roda com per_domain=40.
SNIPPET_BACKFILL_CAP_DOMAIN = 2
# Quantos candidatos entram na pergunta ao banco (metade recencia, metade
# drenagem). Uma consulta por scan, resposta so de urls.
SNIPPET_BACKFILL_LOOKUP = 180
# Sentinela de ordenacao: artigo sem data vai para o fim da fila do backfill.
_OLDEST_TS = datetime.min.replace(tzinfo=timezone.utc)


# --- Stage 3c: translation (added Wave B1-d) --------------------------------
# POST-FILTER translation of the kept FOREIGN items only (source_lang not in
# en/pt/None): the multilingual design translates for DISPLAY, never in the
# sieve, and never the firehose (§2.5/§3). Small pool on purpose — Google's free
# endpoint rate-limits per IP, and the datacenter runner shares that pool. Every
# failure/timeout is fail-soft: the native title stays, title_en/snippet_en NULL.
TRANSLATE_WORKERS = 6
TRANSLATE_DEADLINE = 12.0    # teto da fase inteira (deep-translator ~0.4-2.6s/call)
TRANSLATE_CAP = 40           # max itens traduzidos por scan (espelha LEDE_RESCUE_CAP)

# --- Stage 3e: translation retry (added 2026-09-11) -------------------------
# The live stage only sees what THIS scan collected, so a foreign row whose
# translation failed stayed native forever once it dropped out of the source
# feed (news_hunter/translation_retry.py has the measurement). After the upsert,
# spend what is left of TRANSLATE_CAP on untranslated foreign rows from the
# DATABASE, newest and oldest of the window interleaved. Fill-only UPDATE.
TRANSLATE_RETRY_CAP = 20        # max rows retried per scan (inside TRANSLATE_CAP)
TRANSLATE_RETRY_DAYS = 7        # only rows published in the last N days
TRANSLATE_RETRY_DEADLINE = 10.0 # teto da fase


# --- Stage 4b: date credibility (added 2026-09-25) -------------------------
# Kpler's feed stamped its re-publish time on 81 of 100 old posts and 75 of them
# landed as new (date_credibility.py has the incident and the three rules).
# This stage judges the pages of a feed's NEVER-SEEN items -- the ones enrich
# or the lede rescue already read for free, the rest within a budget:
#
#   * every feed gets a small spot check (DATE_SPOT_CAP_DOMAIN pages): a page
#     that proves the item older re-dates it (the window drops it) and counts
#     as re-stamp evidence; a dateless or unreadable page, or no answer in
#     time, admits the item with the feed date. A spot check never defers.
#   * a feed whose evidence forms a BATCH (date_credibility.is_batch over its
#     stored re-dates, title contradictions and page-proven old items) is
#     flagged, in the same scan: the rest of its never-seen items are checked
#     up to DATE_VERIFY_CAP_DOMAIN, and a page read without a date, a check
#     that did not complete, or an exhausted budget DEFERS the item (not
#     persisted, counted, judged again next scan). A page we could not read
#     defers too -- unless the site answered it with a 4xx or a challenge and
#     no page of the site was read this scan: a site that blocks us admits its
#     items with the feed date, counted as unverified.
#   * a date TEMPLATE_MIN never-seen items of one feed share is a template
#     constant (date_credibility.shared_page_date): the feed's page dates are
#     ignored for the scan.
#
# Bounded like every other fetch phase: a global cap (flagged feeds first, the
# others round-robin from a start that rotates with the 5-minute scan bucket),
# a per-round deadline, and half of each feed's budget to its newest items
# while the other half rotates with the bucket (a re-stamped feed carries
# dozens of "fresh" old posts; a real new one behind them must get its turn).
# The pages download while the evidence-only lookup runs, so the stage costs
# about one lookup plus the slowest page.
DATE_CHECK_WORKERS = 8
DATE_CHECK_TIMEOUT = 5          # fetch_html timeout of one page check (s)
DATE_CHECK_DEADLINE = 6.0       # wall time of one round of page checks (s)
DATE_CHECK_CAP = 32             # page checks per scan, all feeds (round-robin)
DATE_SPOT_CAP_DOMAIN = 4        # pages per feed per scan while it is not flagged
DATE_VERIFY_CAP_DOMAIN = 8      # pages per flagged feed per scan (spot checks included)
DATE_VERIFY_BUCKET_SECONDS = 300
# Spot-check outcomes of a feed that is not flagged, in log order.
_SPOT_KINDS = ("ok", "dateless", "unread", "incomplete", "unchecked")
# Google News is not a domain's own feed: its dates are Google's, not the
# outlet's, and its outlets are the ones that refuse page fetches from the
# runner (reuters 401, bloomberg / asharq / arabnews 403 -- README "Why an
# article can reach the feed with no body"). Google re-dates stored urls of
# wsj / asharqbusiness / moneycontrol / reuters constantly (updates); replayed
# over 30 days of the clamp backup, even the batch rule would have flagged one
# of them (yicai, once). R2 still applies to those items whenever their page IS
# fetched (snippet backfill).
DATE_CHECK_EXEMPT_FEEDS: frozenset[str] = frozenset({"news.google.com"})


@dataclass(frozen=True)
class _Origin:
    """Where a persisted candidate's date came from (for Stage 4b)."""

    feed_domain: str
    feed_date: datetime | None   # the feed's own date; None when fabricated/absent
    fetch_url: str               # the url enrich fetched (pre-normalisation)


_EVIDENCE_KINDS = ("db", "title", "page")


@dataclass
class _DateStats:
    """Everything the one-line "date credibility" log reports."""

    page_older: dict[str, int] = field(default_factory=dict)   # domain -> items re-dated
    title_older: int = 0                                        # of which by the title date
    # feed -> url -> (feed date, kind): every re-stamp witness of the scan.
    #   db    a stored url the feed dates > 24 h after we first had it
    #   title a fresh item whose printed title date is > 24 h older
    #   page  a never-seen item whose own page proved it > 24 h older
    evidence: dict[str, dict[str, tuple[datetime, str]]] = field(default_factory=dict)
    verified: int = 0                                           # flagged feeds, page dated
    spot: dict[str, int] = field(default_factory=dict)          # non-flagged feeds: see _SPOT_KINDS
    deferred: dict[str, dict[str, int]] = field(default_factory=dict)    # feed -> reason -> n
    unverified: dict[str, dict[str, int]] = field(default_factory=dict)  # feed -> reason -> n
    template: dict[str, str] = field(default_factory=dict)      # feed -> the page date its items shared
    # feed -> its fetch read as a bulk re-stamp (date_credibility.fresh_spike):
    # flags the feed on its own, no page and no database needed
    spike: dict[str, FreshSpike] = field(default_factory=dict)
    # feeds judged with caution while the candidate lookup was down: re-stamp
    # evidence below the batch, and no stored dates to rule a burst out
    cautious: set[str] = field(default_factory=set)
    looked_up: int = 0             # urls asked to news_articles
    lookup_failed_candidates: int = 0
    lookup_failed_evidence: int = 0
    lookup_notes: set[str] = field(default_factory=set)         # why urls went unanswered
    lookup_seconds: float = 0.0    # wall time of the stored-date lookups
    fetched: int = 0               # pages this stage fetched itself
    reused: int = 0                # pages enrich had already read this scan
    errors: dict[str, int] = field(default_factory=dict)        # feed / phase / "item" -> failures
    error_notes: dict[str, str] = field(default_factory=dict)   # ... -> the last exception
    seconds: float = 0.0           # wall time of the stage (set by run_search)
    # (url, outcome) for every decision this stage took; read by tests and by
    # scripts/diagnose_date_credibility.py, never logged row by row.
    trace: list[tuple[str, str]] = field(default_factory=list)

    def add_evidence(self, feed_domain: str, url: str, feed_date: datetime, kind: str) -> None:
        self.evidence.setdefault(feed_domain, {}).setdefault(url, (feed_date, kind))

    def add_spike(self, feed_domain: str, spike: FreshSpike) -> None:
        kept = self.spike.get(feed_domain)
        if kept is None or spike.fresh > kept.fresh:
            self.spike[feed_domain] = spike

    def has_evidence(self, fd: str) -> bool:
        return fd in self.spike or bool(self.evidence.get(fd))

    def drop_page_evidence(self, feed_domain: str) -> None:
        wit = self.evidence.get(feed_domain)
        if wit:
            for url in [u for u, (_d, kind) in wit.items() if kind == "page"]:
                del wit[url]
            if not wit:
                del self.evidence[feed_domain]

    def older(self, domain: str, url: str = "", *, by_title: bool = False) -> None:
        self.page_older[domain] = self.page_older.get(domain, 0) + 1
        if by_title:
            self.title_older += 1
        self.trace.append((url, "older_title" if by_title else "older_page"))

    def defer(self, feed_domain: str, reason: str, url: str = "") -> None:
        per = self.deferred.setdefault(feed_domain, {})
        per[reason] = per.get(reason, 0) + 1
        self.trace.append((url, f"deferred_{reason}"))

    def admit(self, feed_domain: str, reason: str, url: str = "") -> None:
        per = self.unverified.setdefault(feed_domain, {})
        per[reason] = per.get(reason, 0) + 1
        self.trace.append((url, f"admitted_{reason}"))

    def verify(self, url: str = "") -> None:
        self.verified += 1
        self.trace.append((url, "verified"))

    def spot_outcome(self, kind: str, url: str = "") -> None:
        self.spot[kind] = self.spot.get(kind, 0) + 1
        self.trace.append((url, f"spot_{kind}"))

    def note_lookup(self, lk, *, evidence: bool) -> None:
        """Count a lookup's unanswered urls and remember why."""
        self.lookup_seconds += lk.seconds
        if evidence:
            self.lookup_failed_evidence += len(lk.failed)
        else:
            self.lookup_failed_candidates += len(lk.failed)
        if lk.unavailable:
            why = lk.unavailable.split(" ", 1)[0]
            self.lookup_notes.add({"deadline": "deadline", "budget": "query_budget"}.get(why, "db_unavailable"))
        if lk.bad:
            self.lookup_notes.add("bad_url")

    def fail(self, where: str, exc: BaseException) -> None:
        self.errors[where] = self.errors.get(where, 0) + 1
        self.error_notes[where] = f"{type(exc).__name__}: {exc!s}"[:160]

    @property
    def n_deferred(self) -> int:
        return sum(sum(v.values()) for v in self.deferred.values())

    @property
    def n_unverified(self) -> int:
        return sum(sum(v.values()) for v in self.unverified.values())

    @property
    def n_page_older(self) -> int:
        return sum(self.page_older.values())

    def is_flagged(self, fd: str) -> bool:
        """R3: a batch over every kind of evidence the feed left this scan, or
        its own fetch read as a bulk re-stamp (feed_fresh_spike)."""
        return fd in self.spike or is_batch(d for d, _kind in self.evidence.get(fd, {}).values())

    def flagged(self) -> list[str]:
        return sorted(fd for fd in set(self.evidence) | set(self.spike) if self.is_flagged(fd))

    def isolated(self) -> list[str]:
        """Feeds with some re-stamp evidence, below the batch threshold (not flagged)."""
        return sorted(fd for fd in self.evidence if self.evidence[fd] and not self.is_flagged(fd))

    def _evidence(self, fd: str) -> str:
        # kind counts, the fresh spike, then the largest 10-minute batch
        wit = self.evidence.get(fd, {})
        parts = [f"{k}={n}" for k in _EVIDENCE_KINDS
                 if (n := sum(1 for _d, kind in wit.values() if kind == k))]
        if fd in self.spike:
            parts.append(f"feed_fresh_spike={self.spike[fd].label()}")
        batch = largest_batch(d for d, _kind in wit.values())
        return f"{fd}({','.join(parts)};batch={batch})"

    def lookup_status(self) -> str:
        failed = self.lookup_failed_candidates + self.lookup_failed_evidence
        notes = ";".join(sorted(self.lookup_notes))
        if not failed:
            return "ok"
        if failed >= self.looked_up:
            return f"FAILED({notes})" if notes else "FAILED"
        return (f"PARTIAL(candidates={self.lookup_failed_candidates},"
                f"evidence={self.lookup_failed_evidence}{';' + notes if notes else ''})")

    def log_line(self) -> str:
        def _kv(d: dict[str, int]) -> str:
            return ", ".join(f"{k}={v}" for k, v in sorted(d.items(), key=lambda kv: (-kv[1], kv[0])))

        def _per_feed(d: dict[str, dict[str, int]]) -> str:
            return "; ".join(
                f"{fd}: {' '.join(f'{r}={n}' for r, n in sorted(per.items()))}"
                for fd, per in sorted(d.items())
            )

        spot = " ".join(f"{k}={self.spot[k]}" for k in _SPOT_KINDS if self.spot.get(k))
        return (
            f"date credibility: page_older={self.n_page_older} [{_kv(self.page_older)}]"
            f" (title_date={self.title_older})"
            f" template_date=[{', '.join(f'{fd}({d})' for fd, d in sorted(self.template.items()))}]"
            f" restamp_domains=[{', '.join(self._evidence(fd) for fd in self.flagged())}]"
            f" isolated=[{', '.join(self._evidence(fd) for fd in self.isolated())}]"
            f" cautious=[{', '.join(sorted(self.cautious))}]"
            f" verified={self.verified} spot=[{spot}]"
            f" unverified_admitted={self.n_unverified} [{_per_feed(self.unverified)}]"
            f" deferred={self.n_deferred} [{_per_feed(self.deferred)}]"
            f" pages={self.fetched}+{self.reused}reused looked_up={self.looked_up}"
            f" lookup={self.lookup_status()}"
            f" error={sum(self.errors.values())}"
            f" [{', '.join(w if n == 1 else f'{w}={n}' for w, n in sorted(self.errors.items()))}]"
            f" in {self.seconds:.1f}s"
        )


# Sentinela: item de RSS que passou a janela mas nao casou keyword no titulo
# nem no summary. Candidato a "lede rescue" (fetch do corpo + re-check).
LEDE_RESCUE_MARKER = "#lede"

# Folga aplicada a janela quando filtramos por `published_hint` (a data que a
# LISTAGEM imprime ao lado do link). O hint tem granularidade de DIA: um artigo
# publicado 23:00 vira 00:00 do mesmo dia, ou seja, ate 24h MAIS VELHO do que a
# realidade. Somamos 24h para nunca descartar um item que de fato esta dentro
# da janela — o filtro definitivo continua sendo o do stage 4, com a data real.
HINT_WINDOW_SLACK_HOURS = 24


def _keep_candidate(
    item: RawItem,
    keywords: list[str],
    hours: int,
    exact_keywords: set[str] | None = None,
    *,
    allow_lede_rescue: bool = False,
    own_name_only: set[str] | None = None,
) -> list[str] | None:
    """Filtragem barata pre-enriquecimento.

    Retorna a lista de keywords que casaram, ou None se deve descartar.
    Itens sem titulo E sem summary (sitemaps WordPress padrao) recebem
    ["#pending"] — keyword check real ocorre no stage 4 apos enriquecimento.

    `exact_keywords` propagado para `matches_keywords`. Default None (=
    todas substring), garantindo compat com chamadores antigos.

    `allow_lede_rescue`: quando True, itens de RSS bem-formados (titulo +
    data) que NAO casaram no titulo nem no summary retornam o sentinela
    [LEDE_RESCUE_MARKER] em vez de None. O pipeline busca o corpo de um
    subconjunto limitado desses itens e re-valida a keyword contra o lede.
    Sem esse flag o comportamento e identico ao anterior (descarta).

    A keyword that is the item's own source name does not count on that
    source's domain (keyword_senses.SOURCE_OWN_NAME_KEYWORDS: `Kpler` on
    kpler.com). An item whose only hits were its own name is treated as having
    none; its url goes into `own_name_only` (when given) and the CALLER counts
    it once the item's fate is known -- the lede rescue may still save it.
    """
    own_hit = False

    def _own(labels: list[str] | None) -> list[str] | None:
        nonlocal own_hit
        if not labels:
            return labels
        kept = drop_own_name(labels, item.source_domain)
        if not kept:
            own_hit = True
        return kept

    def _none() -> None:
        if own_hit and own_name_only is not None:
            own_name_only.add(item.url)
        return None

    # Janela primeiro: filtra a maioria dos itens sem pagar custo de regex.
    if item.published_at is not None and not within_window(item.published_at, hours):
        return None
    # Sem data propria, mas a listagem imprimiu uma: usa como filtro barato.
    # Isto e o que impede o rodape de uma listagem de arquivo (a de
    # "ultimas noticias" do Brasil Energia cobre ~7 DIAS, nao 24h) de ser
    # buscado a cada scan e — quando o fetch falha — persistido como se fosse
    # de agora. Descarta ANTES de qualquer fetch_html.
    if (
        item.published_at is None
        and item.published_hint is not None
        and not within_window(item.published_hint, hours + HINT_WINDOW_SLACK_HOURS)
    ):
        return None
    # Homepage scrapers apontam para paginas ja topicas (ex.:
    # brasilenergia.com.br/petroleoegas/ultimasnoticias). Aceita tudo sem
    # filtro de keyword — a pagina em si garante relevancia.
    if item.feed_domain in HOMEPAGE_SCRAPERS:
        return ["#topic"]
    # Items sem titulo nem summary:
    if not item.title and not item.summary:
        # Pre-filtra via URL: slug (sitemaps) ou path completo (homepage scrapers).
        # Reduz drasticamente o numero de fetches de enriquecimento.
        from urllib.parse import urlparse as _up
        path = _up(item.url).path
        if item.published_at is None:
            # Homepage scrapers: usa path inteiro (section + slug) como hint
            path_text = path.replace("-", " ").replace("/", " ")
            path_match = _own(matches_keywords(path_text, keywords, exact_keywords))
            return path_match if path_match else _none()
        # Sitemaps WordPress padrao: usa apenas o slug (ultimo segmento)
        slug = path.rstrip("/").rsplit("/", 1)[-1].replace("-", " ")
        slug_match = _own(matches_keywords(slug, keywords, exact_keywords))
        return slug_match if slug_match else _none()
    # Title-first: titulos sao curtos. Se casou, retorna imediatamente.
    # The summary rides along as SENSE context only (keyword_senses.py): a bare
    # "Compass" in the title is judged together with the "Jeep"/"SUV" of the
    # summary. It never adds hits of its own at this step.
    clean_summary = strip_related(item.summary)
    matched = _own(matches_keywords(
        item.title, keywords, exact_keywords, sense_context=clean_summary
    ))
    if matched:
        return matched
    summary_match = (
        _own(matches_keywords(
            clean_summary, keywords, exact_keywords, sense_context=item.title
        ))
        if clean_summary
        else None
    )
    if summary_match:
        return summary_match
    # Near-miss: titulo + summary nao casaram. Item de RSS bem-formado
    # (titulo + data presentes) vira candidato a lede rescue; o resto descarta.
    if allow_lede_rescue and item.title and item.published_at is not None:
        _none()   # remembered, not counted: the lede rescue may save it
        return [LEDE_RESCUE_MARKER]
    return _none()


def _run_lede_rescue(
    candidates: list[RawItem],
    keywords: list[str],
    exact_keywords: set[str],
    enriched: list,
    errors: list[str],
    rescued_urls: set[str] | None = None,
    own_name_only: set[str] | None = None,
) -> int:
    """Busca o corpo (lede) de near-miss de RSS e re-valida keyword.

    Para cada item near-miss (titulo + data presentes, mas keyword nem no
    titulo nem no summary), busca a pagina via enrich_item(need_snippet=True)
    — que roda fetch_html + extractor do dominio + meta description — e
    re-checa keyword contra titulo + snippet (lede). Os que casam sao
    anexados a `enriched` com os keywords reais; o stage 4 segue normalmente.

    Capado em tres niveis para nao estourar o orcamento do scan (~5 min,
    8 min de timeout GHA):
      - LEDE_RESCUE_CAP        : max total de fetches por scan
      - LEDE_RESCUE_CAP_DOMAIN : max por dominio (evita martelar uma fonte)
      - LEDE_RESCUE_DEADLINE   : teto de tempo da fase inteira

    Retorna o numero de itens resgatados (keyword casou no lede).
    """
    # Aplica caps ANTES de submeter (nao paga fetch alem do orcamento).
    selected: list[RawItem] = []
    per_domain: dict[str, int] = {}
    for it in candidates:
        if len(selected) >= LEDE_RESCUE_CAP:
            break
        dom = it.source_domain
        cnt = per_domain.get(dom, 0)
        if cnt >= LEDE_RESCUE_CAP_DOMAIN:
            continue
        per_domain[dom] = cnt + 1
        selected.append(it)

    if not selected:
        return 0

    log.info(
        "lede rescue: %d near-miss, %d selecionados (cap %d/%d-dom)",
        len(candidates), len(selected), LEDE_RESCUE_CAP, LEDE_RESCUE_CAP_DOMAIN,
    )

    rescued = 0
    ex = ThreadPoolExecutor(max_workers=LEDE_RESCUE_WORKERS)
    try:
        # need_snippet=True força fetch_html + extractor mesmo com title/published
        # ja presentes (caminho que o fast_mode normalmente pula).
        futs = {
            ex.submit(
                enrich_item, it,
                resolve_google_news=False,
                need_snippet=True,
            ): it
            for it in selected
        }
        done, not_done = wait(futs.keys(), timeout=LEDE_RESCUE_DEADLINE)
        for fut in done:
            it = futs[fut]
            try:
                snippet, published, resolved_url, resolved_domain, ext_title = fut.result()
            except Exception as e:  # noqa: BLE001
                errors.append(f"lede {it.url}: {e!s}")
                continue
            if not snippet:
                continue
            # Re-valida keyword contra titulo + lede. So segue se casar de fato.
            hay = f"{it.title} \n {snippet}"
            raw_match = matches_keywords(
                hay, keywords, exact_keywords,
                sense_context=strip_related(it.summary),
            )
            final_match = drop_own_name(raw_match, it.source_domain)
            if not final_match:
                if raw_match and own_name_only is not None:
                    own_name_only.add(it.url)   # the body, too, only said its own name
                continue
            rescued += 1
            if rescued_urls is not None:
                rescued_urls.add(it.url)
            enriched.append((
                it, final_match, snippet,
                published or it.published_at,
                resolved_url, resolved_domain, ext_title,
            ))
        for fut in not_done:
            fut.cancel()
    finally:
        ex.shutdown(wait=False, cancel_futures=True)
    log.info("lede rescue: %d artigos resgatados", rescued)
    return rescued


def _round_robin(groups: list[list]) -> list:
    """First of every group, then the second of every group, and so on.

    Shares a budget fairly across domains: the snippet backfill order and the
    date checks' global cap both use it.
    """
    out: list = []
    for rank in range(max((len(g) for g in groups), default=0)):
        for g in groups:
            if rank < len(g):
                out.append(g[rank])
    return out


def _backfill_order(empty: list[Article], *, oldest_first: bool = False) -> list[Article]:
    """Ordena os candidatos a backfill: round-robin entre dominios, recencia dentro.

    Recencia global pura parece obvia e aloca o orcamento pessimamente: quem
    publica mais leva tudo. Medido 2026-08-20, com o backfill ja no ar,
    finance.sina.com.cn respondia por 367 das ~994 linhas sem corpo em 24h — mais
    de um terco — e junto com alarabiya/yicai/asharq enchia a janela dos mais
    novos, deixando as fontes brasileiras (Brasil 247 com TRES artigos no dia)
    esperando atras de uma mangueira de fogo estrangeira.

    Round-robin conserta a alocacao sem nenhuma lista de prioridade para manter:
    cada dominio manda seu artigo mais novo, depois o segundo, e assim por
    diante. A ordem entre dominios e pela materia mais nova de cada um, entao a
    fonte que acabou de publicar continua na frente.

    O efeito colateral que importa: um dominio que NUNCA vai responder (Reuters
    da 401 de DataDome no runner) gasta uma vaga por scan em vez de seis.
    """
    newest = not oldest_first
    by_domain: dict[str, list[Article]] = {}
    for a in empty:
        by_domain.setdefault(a.domain, []).append(a)
    for items in by_domain.values():
        items.sort(key=lambda a: a.published_at or _OLDEST_TS, reverse=newest)
    # Abre a rodada o dominio com a materia mais nova (ou mais velha, no passe
    # de drenagem).
    queues = sorted(
        by_domain.values(),
        key=lambda items: items[0].published_at or _OLDEST_TS,
        reverse=newest,
    )
    return _round_robin(queues)


def _backfill_candidates(empty: list[Article]) -> list[Article]:
    """Intercala o passe de RECENCIA com o passe de DRENAGEM.

    Recencia sozinha nunca alcanca o backlog, e o motivo e circular: os artigos
    cronicamente sem corpo sao, por definicao, os que ninguem preencheu — logo
    sao os mais VELHOS, e toda materia nova passa na frente deles para sempre.
    Medido 2026-08-20: os 10 artigos do Brasil 247 (o mais novo com 14h) ficavam
    fora da janela de 75 candidatos porque dezenas de dominios tinham materia
    mais fresca, e o dominio inteiro seguia em branco mesmo com o fetch
    funcionando de fato a partir do runner (diagnose_snippet: 357 chars).

    Metade do orcamento vai para o mais novo (uma materia recem-publicada tem que
    ganhar corpo no mesmo scan) e metade para o mais velho ainda vazio, que e o
    que faz o backlog realmente drenar. Ambos os passes sao round-robin por
    dominio, entao nenhum dos lados vira mangueira de fogo de um so dominio.
    """
    fresh = _backfill_order(empty)
    stale = _backfill_order(empty, oldest_first=True)
    out: list[Article] = []
    seen: set[str] = set()
    for a, b in zip(fresh, stale):
        for cand in (a, b):
            if cand.url not in seen:
                seen.add(cand.url)
                out.append(cand)
    return out


def _run_snippet_backfill(
    articles: list[Article],
    errors: list[str],
    redated: list[tuple[Article, ParsedDate]] | None = None,
    date_stats: _DateStats | None = None,
) -> int:
    """Busca o corpo dos artigos aprovados que ainda estao sem snippet.

    Roda sobre o conjunto FINAL (to_persist), depois do stage 4 e antes da
    traducao — assim um item estrangeiro backfillado ainda ganha snippet_en no
    mesmo scan.

    Reusa enrich_item(need_snippet=True), o mesmo caminho do lede rescue, em vez
    de repetir fetch+extractor aqui: quando um extractor de dominio melhora, as
    duas fases melhoram juntas.

    Date credibility (R2): the fetch also reads the page's own publication date.
    Articles whose page proves them older than their date are appended to
    `redated` as (article, page date); the caller decides (_apply_backfill_r2).
    The page <h1> also cleans the title.

    Retorna quantos snippets foram preenchidos. Fail-soft: qualquer erro deixa o
    artigo exatamente como estava (sem snippet), que e o comportamento de hoje.
    """
    # A page this scan already read (enrich, the date checks) is not fetched
    # again. A date check that finished after Stage 4b's deadline still left
    # its snippet on the page record: it is picked up here.
    for a in articles:
        if not (a.snippet or "").strip():
            ev = page_seen(a.url)
            if ev is not None and ev.snippet:
                a.snippet = ev.snippet
    empty = [a for a in articles if not (a.snippet or "").strip() and page_seen(a.url) is None]
    if not empty:
        return 0
    head = _backfill_candidates(empty)[:SNIPPET_BACKFILL_LOOKUP]

    known = urls_with_snippet([a.url for a in head])
    if known is None:
        # Banco mudo: nao da para saber o que ja foi feito. Em vez de gastar o
        # cap inteiro re-baixando artigos possivelmente ja enriquecidos, atende
        # so os poucos mais novos — quase certamente novos de verdade.
        todo_pool = head[:SNIPPET_BACKFILL_CAP_DOMAIN]
    else:
        todo_pool = [a for a in head if a.url not in known]

    todo: list[Article] = []
    per_domain: dict[str, int] = {}
    for a in todo_pool:
        if len(todo) >= SNIPPET_BACKFILL_CAP:
            break
        n = per_domain.get(a.domain, 0)
        if n >= SNIPPET_BACKFILL_CAP_DOMAIN:
            continue
        per_domain[a.domain] = n + 1
        todo.append(a)
    if not todo:
        return 0

    filled = 0
    ex = ThreadPoolExecutor(max_workers=SNIPPET_BACKFILL_WORKERS)
    try:
        pending = {
            ex.submit(
                enrich_item,
                RawItem(
                    url=a.url,
                    title=a.title,
                    summary="",
                    published_at=a.published_at,
                    source_domain=a.domain,
                    feed_domain=a.domain,
                ),
                resolve_google_news=False,
                need_snippet=True,
            ): a
            for a in todo
        }
        done, not_done = wait(pending.keys(), timeout=SNIPPET_BACKFILL_DEADLINE)
        for fut in done:
            a = pending[fut]
            try:
                snippet, _pub, _url, _dom, _title = fut.result()
            except Exception as e:  # noqa: BLE001
                errors.append(f"snippet backfill {a.url}: {e!s}")
                continue
            if snippet and snippet.strip():
                a.snippet = snippet
                filled += 1
            ev = page_seen(a.url)
            if ev is None or not ev.read:
                continue
            if redated is not None and is_older(ev.page_date, a.published_at):
                redated.append((a, ev.page_date))  # type: ignore[arg-type]
            if ev.headlines:
                try:
                    a.title = clean_display_title(a.title, a.source_name, ev.headlines, url=a.url)
                except Exception as e:  # noqa: BLE001
                    if date_stats is not None:
                        _item_failed(date_stats, "title cleaning", a.url, e)
        for fut in not_done:
            fut.cancel()
    finally:
        ex.shutdown(wait=False, cancel_futures=True)

    log.info(
        "snippet backfill: %d sem snippet, %d buscados (cap %d/%d-dom), %d preenchidos",
        len(empty), len(todo), SNIPPET_BACKFILL_CAP, SNIPPET_BACKFILL_CAP_DOMAIN, filled,
    )
    return filled


def _translate_article(a) -> bool:
    """Translate one foreign Article's title (+snippet) to English, in place.

    Fail-soft per field: a failed translation leaves that _en field None and the
    native title/snippet intact. Returns True if anything was translated.
    """
    from .translate import translate_to_en

    title_en = translate_to_en(a.title, a.source_lang)
    if title_en:
        a.title_en = title_en
    if a.snippet:
        snippet_en = translate_to_en(a.snippet, a.source_lang)
        if snippet_en:
            a.snippet_en = snippet_en
    return bool(a.title_en or a.snippet_en)


def _run_translation(articles: list, errors: list[str], attempted: set | None = None) -> int:
    """Stage 3c: translate the kept FOREIGN items' title/snippet to English.

    Operates on the FINAL kept set (to_persist), after enrich + lede rescue, so
    it never touches the discarded firehose. Only foreign items (source_lang not
    in en/pt/None) are considered; `title_original` is stamped for every foreign
    row (native string, decoupled from `title` per §4) even when a translation is
    deferred over the cap or fails. Bounded by TRANSLATE_CAP + TRANSLATE_DEADLINE
    + a small pool. NEVER drops a row: on any failure/timeout the native title
    survives with title_en NULL, and the next scan re-tries (idempotent upsert).
    """
    foreign = [
        a for a in articles
        if a.source_lang and a.source_lang.lower() not in ("en", "pt")
    ]
    if not foreign:
        return 0
    # Record the native original for EVERY foreign row (cheap; makes title_original
    # populated even for rows whose translation is deferred over the cap).
    for a in foreign:
        a.title_original = a.title

    # Spend the per-scan cap on genuinely-untranslated rows only. The scanner is
    # stateless (no local cache), so a re-seen foreign row arrives with title_en
    # None even when the DB already holds its English — one batched lookup tells
    # us which URLs are done, and we skip them. Without this the cap is re-spent
    # every scan on the same front rows (which may already be translated) and the
    # deferred tail NEVER drains (~155 foreign/scan vs cap 40 = permanent churn).
    # Fail-soft: None/empty => skip nothing (old behaviour); the write-once guard
    # in supabase_sync still prevents any NULL clobber.
    from . import supabase_sync
    already_done = supabase_sync.already_translated_urls([a.url for a in foreign])
    pending = (
        [a for a in foreign if a.url not in already_done]
        if already_done else foreign
    )
    skipped = len(foreign) - len(pending)

    selected = pending[:TRANSLATE_CAP]
    over_cap = len(pending) - len(selected)
    if attempted is not None:
        attempted.update(a.url for a in selected)
    translated = 0
    timed_out = 0
    ex = ThreadPoolExecutor(max_workers=TRANSLATE_WORKERS)
    try:
        futs = {ex.submit(_translate_article, a): a for a in selected}
        done, not_done = wait(futs.keys(), timeout=TRANSLATE_DEADLINE)
        timed_out = len(not_done)
        for fut in done:
            a = futs[fut]
            try:
                if fut.result():
                    translated += 1
            except Exception as e:  # noqa: BLE001
                # translate_to_en is already fail-soft; this only guards the
                # future machinery. Native title stays, title_en NULL.
                errors.append(f"translate {a.url}: {e!s}")
        for fut in not_done:
            fut.cancel()  # deadline: native title stays, title_en NULL (fail-soft)
    finally:
        ex.shutdown(wait=False, cancel_futures=True)
    log.info(
        "translate: %d/%d foreign items translated (cap %d, %d already done skipped, "
        "%d over cap deferred, %d timed out)",
        translated, len(selected), TRANSLATE_CAP, skipped, over_cap, timed_out,
    )
    return translated


def _run_translation_retry(attempted: set, errors: list[str]) -> int:
    """Stage 3e: translate untranslated foreign rows already in the database.

    Budget = what the live stage left of TRANSLATE_CAP, capped at
    TRANSLATE_RETRY_CAP. Rows the live stage attempted this scan are excluded
    (they just failed or were just written). Fail-soft end to end: a lookup
    failure, a translation failure or the deadline leave rows exactly as they
    were, NULL, for the next scan. Returns the number of rows filled.
    """
    from . import supabase_sync, translation_retry

    budget = min(TRANSLATE_RETRY_CAP, max(0, TRANSLATE_CAP - len(attempted)))
    if budget <= 0:
        return 0
    sink = supabase_sync.get_sink()
    rows = translation_retry.select_retry_rows(
        sink, budget=budget, days=TRANSLATE_RETRY_DAYS, exclude=attempted,
    )
    if not rows:
        return 0

    filled = 0
    timed_out = 0
    ex = ThreadPoolExecutor(max_workers=TRANSLATE_WORKERS)
    try:
        futs = {ex.submit(translation_retry.translate_missing, r): r for r in rows}
        done, not_done = wait(futs.keys(), timeout=TRANSLATE_RETRY_DEADLINE)
        timed_out = len(not_done)
        for fut in not_done:
            fut.cancel()
        for fut in done:
            row = futs[fut]
            try:
                payload = fut.result()
            except Exception as e:  # noqa: BLE001
                errors.append(f"translate retry {row.get('url')}: {e!s}")
                continue
            if payload and translation_retry.fill_missing(sink, row["url"], payload):
                if "title_en" in payload:
                    filled += 1
    finally:
        ex.shutdown(wait=False, cancel_futures=True)
    log.info(
        "translate retry: %d/%d stored untranslated rows filled (budget %d, last %dd, %d timed out)",
        filled, len(rows), budget, TRANSLATE_RETRY_DAYS, timed_out,
    )
    return filled


def _title_date_evidence(it: RawItem) -> bool:
    """R3 evidence: the feed's own title prints an older date than its <pubDate>.

    "<headline> | <Source> - Mon DD, YYYY" with the item's own source name
    (date_credibility.split_source_suffix). No fetch: a string test per item.
    Measured 2026-09-25 over every stored title: only kpler.com carries the
    shape (63 of its 100 feed items).
    """
    if it.published_at is None or not it.title or "|" not in it.title:
        return False
    _, tdate = split_source_suffix(it.title, source_name_for(it.source_domain))
    return is_older(tdate, it.published_at)


def _date_candidates(articles: list[Article], origins: dict[str, _Origin]) -> list[tuple[Article, _Origin]]:
    """The items Stage 4b judges: feed-dated items of a domain's own feed.

    Not candidates: a fabricated / approximate date, an item without a feed
    date (its date already came from its page), Google News (exempt).
    """
    out: list[tuple[Article, _Origin]] = []
    seen: set[str] = set()
    for a in articles:
        o = origins.get(a.url)
        if (
            o is None
            or a.url in seen
            or o.feed_date is None
            or a.published_is_approx
            or o.feed_domain in DATE_CHECK_EXEMPT_FEEDS
        ):
            continue
        seen.add(a.url)
        out.append((a, o))
    return out


@dataclass
class _FeedPlan:
    """One feed's never-seen items in Stage 4b."""

    fd: str
    items: list[tuple[Article, _Origin]]                                   # all of them
    reused: list[tuple[Article, _Origin]] = field(default_factory=list)    # page read earlier this scan
    chosen: list[tuple[Article, _Origin]] = field(default_factory=list)    # pages to fetch
    unchosen: list[tuple[Article, _Origin]] = field(default_factory=list)  # over the budget
    template: ParsedDate | None = None                                     # the template constant, if any

    def checked(self) -> set[str]:
        return {a.url for a, _o in self.reused} | {a.url for a, _o in self.chosen}


def _plan_feed(fd: str, items: list[tuple[Article, _Origin]], *, flagged: bool, bucket: int,
               outcome: dict[str, PageEvidence], stats: _DateStats) -> _FeedPlan:
    """Split a feed's never-seen items: pages already read (free), then the budget.

    A page enrich or the lede rescue read this scan costs nothing to judge, so
    it never takes a place in the fetch budget.
    """
    plan = _FeedPlan(fd=fd, items=items)
    rest: list[tuple[Article, _Origin]] = []
    for a, o in items:
        ev = page_seen(o.fetch_url) or page_seen(a.url)
        if ev is not None:
            outcome[a.url] = ev
            plan.reused.append((a, o))
        else:
            rest.append((a, o))
    stats.reused += len(plan.reused)
    rest.sort(key=lambda ao: ao[1].feed_date, reverse=True)  # type: ignore[arg-type, return-value]
    cap = DATE_VERIFY_CAP_DOMAIN if flagged else DATE_SPOT_CAP_DOMAIN
    plan.chosen, plan.unchosen = rotate_budget(rest, cap, bucket=bucket)
    return plan


def _cut(plan: _FeedPlan, cut: set[int]) -> None:
    """Move the chosen items whose article id is in `cut` back to the head of unchosen."""
    back = [ao for ao in plan.chosen if id(ao[0]) in cut]
    if back:
        plan.chosen = [ao for ao in plan.chosen if id(ao[0]) not in cut]
        plan.unchosen = back + plan.unchosen


def _fetch_order(plans: dict[str, _FeedPlan], flagged: set[str], *, bucket: int,
                 cap: int) -> list[tuple[Article, _Origin]]:
    """Round 1 of the page fetches: flagged feeds first, then the others.

    The others share what is left of `cap` round-robin, starting from a feed
    that rotates with the 5-minute bucket: when the cap bites, a different
    feed loses its last check each scan (no alphabetical starvation). Items
    beyond the cap go back to their feed's over-budget list.
    """
    first = [plans[fd].chosen for fd in sorted(plans) if fd in flagged]
    others = [fd for fd in sorted(plans) if fd not in flagged]
    if others:
        k = bucket % len(others)
        others = others[k:] + others[:k]
    ordered = _round_robin(first) + _round_robin([plans[fd].chosen for fd in others])
    cut = {id(a) for a, _o in ordered[cap:]}
    if cut:
        for plan in plans.values():
            _cut(plan, cut)
    return ordered[:cap]


def _second_round(plans: dict[str, _FeedPlan], newly_flagged: set[str], failed: dict,
                  *, room: int) -> list[tuple[Article, _Origin]]:
    """A feed flagged only after round 1 gets the rest of its verify budget.

    A feed flagged by evidence alone (stored re-dates beyond the enrich cap,
    title dates) may have no never-seen item at all: it has no plan, and
    nothing to check.
    """
    extras = []
    for fd in sorted(newly_flagged):
        plan = plans.get(fd)
        if plan is None or fd in failed:
            continue
        extras.append(plan.unchosen[: max(0, DATE_VERIFY_CAP_DOMAIN - len(plan.chosen))])
    picked = _round_robin(extras)[: max(0, room)]
    ids = {id(a) for a, _o in picked}
    for a, o in picked:
        plan = plans[o.feed_domain]
        plan.chosen.append((a, o))
    for plan in plans.values():
        plan.unchosen = [ao for ao in plan.unchosen if id(ao[0]) not in ids]
    return picked


def _submit_page_checks(ex, items, stats: _DateStats) -> dict:
    """Fetch the pages of `items`; returns {future: url}."""
    futs: dict = {}
    for a, o in items:
        futs[ex.submit(fetch_page_evidence, o.fetch_url, a.domain,
                       timeout=DATE_CHECK_TIMEOUT)] = a.url
        stats.fetched += 1
    return futs


def _collect_page_checks(futs: dict, outcome: dict[str, PageEvidence], deadline: float,
                         errors: list[str]) -> None:
    """Wait for the checks until `deadline`.

    A check that completed leaves its PageEvidence (read, or failed with its
    status). One that did not complete -- our deadline, cancelled, never
    started because the workers were busy -- leaves NOTHING: it is no answer,
    and Stage 4b treats it as not checked.
    """
    if not futs:
        return
    done, not_done = wait(futs.keys(), timeout=max(0.0, deadline - time.time()))
    for fut in done:
        url = futs[fut]
        try:
            outcome[url] = fut.result()
        except Exception as e:  # noqa: BLE001
            errors.append(f"date check {url}: {e!s}")
            outcome[url] = PageEvidence(error=f"{type(e).__name__}: {e!s}"[:200])
    for fut in not_done:
        fut.cancel()


def _assess_feed(plan: _FeedPlan, outcome: dict[str, PageEvidence], stats: _DateStats) -> None:
    """The template guard, then the feed's page evidence for R3.

    Idempotent (run after each round): the feed's page evidence is rebuilt
    from every page judged so far.
    """
    older = []
    for a, o in plan.reused + plan.chosen:
        ev = outcome.get(a.url)
        if ev is not None and ev.read and is_older(ev.page_date, o.feed_date):
            older.append((a, o, ev.page_date))
    stats.drop_page_evidence(plan.fd)
    shared = shared_page_date((a.url, d) for a, _o, d in older)  # type: ignore[misc]
    if shared is not None:
        plan.template = shared
        stats.template[plan.fd] = shared.raw or shared.value.isoformat()
        return
    for a, o, _d in older:
        stats.add_evidence(plan.fd, a.url, o.feed_date, "page")  # type: ignore[arg-type]


def _feed_verdicts(plan: _FeedPlan, *, flagged: bool, outcome: dict[str, PageEvidence],
                   cautious: bool = False) -> list[tuple[Article, _Origin, str, PageEvidence | None]]:
    """The verdict on every never-seen item of one feed. Pure: nothing changes yet.

      not checked (over the budget)      flagged: defer    else: spot unchecked
      check did not complete (deadline)  flagged: defer    else: spot incomplete
      page not read                      flagged: defer, unless the site answered
                                         with a 4xx / a challenge and no page of
                                         the site was read this scan (admitted,
                                         unverified)       else: spot unread
      page read, older by > 24 h         re-dated (the window drops it)
      page read, no date                 flagged: defer    else: spot dateless
      page read, dated                   flagged: verified else: spot ok

    A template feed's page dates are ignored: its pages count as dateless.
    Accepted residual: a single completed 403 on the only page tried, with no
    other page of the site read this scan, is admitted as site_blocked.

    `cautious` (the candidate lookup is down and the feed left SOME re-stamp
    evidence, below the batch): with no stored dates to rule a burst out, the
    items the spot check could not confirm -- dateless, unread, incomplete,
    unchecked -- are deferred instead of admitted. A feed with no evidence at
    all still admits them.
    """
    checked = plan.checked()
    hold = flagged or cautious
    out: list[tuple[Article, _Origin, str, PageEvidence | None]] = []
    for a, o in plan.items:
        ev = outcome.get(a.url)
        if a.url not in checked:
            verdict = "defer:over_budget" if hold else "spot:unchecked"
        elif ev is None:
            verdict = "defer:incomplete" if hold else "spot:incomplete"
        elif not ev.read:
            if flagged:
                blocked_site = ev.blocked and not site_was_read(o.fetch_url)
                verdict = "admit:site_blocked" if blocked_site else "defer:unread"
            else:
                verdict = "defer:unread" if cautious else "spot:unread"
        else:
            page_date = None if plan.template is not None else ev.page_date
            if is_older(page_date, o.feed_date):
                verdict = "older"
            elif page_date is None:
                verdict = "defer:no_page_date" if hold else "spot:dateless"
            else:
                verdict = "verified" if flagged else "spot:ok"
        out.append((a, o, verdict, ev))
    return out


def _apply_verdicts(verdicts, *, hours: int, stats: _DateStats, drop: set[str]) -> None:
    for a, o, verdict, ev in verdicts:
        kind, _, reason = verdict.partition(":")
        if kind == "defer":
            # Not persisted this scan, counted; the next scan judges it again.
            # No age-out on purpose: admitting a flagged feed's dateless page
            # after N hours would land a burst's undated posts together, later.
            stats.defer(o.feed_domain, reason, a.url)
            drop.add(a.url)
            continue
        if kind == "older":
            stats.older(a.domain, a.url)
            a.published_at = ev.page_date.value  # type: ignore[union-attr]
            if not within_window(a.published_at, hours):
                drop.add(a.url)
                continue
        elif kind == "admit":
            stats.admit(o.feed_domain, reason, a.url)
        elif kind == "spot":
            stats.spot_outcome(reason, a.url)
        else:
            stats.verify(a.url)
        if ev is not None and ev.read:
            if ev.headlines:
                try:
                    a.title = clean_display_title(a.title, a.source_name, ev.headlines, url=a.url)
                except Exception as e:  # noqa: BLE001
                    _item_failed(stats, "title cleaning", a.url, e)
            if ev.snippet and not (a.snippet or "").strip():
                a.snippet = ev.snippet


def _item_failed(stats: _DateStats, what: str, url: str, exc: BaseException) -> None:
    """One item's date-credibility step raised: logged at ERROR with the
    traceback, counted (`error=... [item]`), and the item goes on without that
    step -- a malformed item never aborts the scan."""
    log.error("date-credibility check skipped the %s of %s", what, url[:200], exc_info=exc)
    stats.fail("item", exc)


def _per_feed(fd: str, failed: dict[str, BaseException], fn, *args, **kwargs):
    """One feed's step. An exception fails THAT feed alone: logged at ERROR with
    the traceback, and its never-seen items wait for the next scan."""
    if fd in failed:
        return None
    try:
        return fn(*args, **kwargs)
    except Exception as e:  # noqa: BLE001
        failed[fd] = e
        log.error("date-credibility check failed for feed %s in %s; its never-seen items "
                  "are deferred to the next scan", fd, getattr(fn, "__name__", fn), exc_info=True)
        return None


def _run_date_credibility(
    articles: list[Article],
    origins: dict[str, _Origin],
    stats: _DateStats,
    *,
    hours: int,
    now: datetime,
    errors: list[str],
    evidence_pool: list[tuple[str, str, datetime]] | None = None,
) -> list[Article]:
    """Stage 4b: judge the pages of never-seen items; verify or defer on a batch.

    Candidates are the feed-dated items of a domain's own feed (Google News is
    exempt) about to be persisted. Their stored dates come first: a stored url
    the feed dates > 24 h after we first had it is re-stamp evidence; a url the
    lookup could not answer counts as never seen (it is checked, and the
    database trigger keeps a stored row's date from moving forward anyway).
    Then, per feed:

      free      pages this scan already read (enrich, lede rescue) are judged
                without a fetch;
      round 1   the rest get a page check -- the spot budget, or the verify
                budget for a feed already flagged -- flagged feeds first, the
                others sharing the global cap round-robin from a rotating
                start, while the evidence-only urls (`evidence_pool`: matched
                items the enrich cap kept out of stage 4) are looked up;
      evidence  the template guard (TEMPLATE_MIN never-seen items sharing one
                older page date: the feed's page dates are ignored this scan),
                then the pages that prove a never-seen item older join the
                stored re-dates and title contradictions; a batch
                (date_credibility.is_batch) flags the feed;
      round 2   a feed flagged only now gets the rest of its verify budget.

    Verdicts: _feed_verdicts. Each feed is judged apart (_per_feed): an
    exception in one feed defers only that feed's never-seen items. An
    exception anywhere else propagates; run_search then persists the scan
    without this stage (logged at ERROR, `error=` in the log line).

    Returns the articles to persist.
    """
    candidates = _date_candidates(articles, origins)
    if not candidates:
        return articles
    lk = existing_dates([a.url for a, _o in candidates])
    stats.looked_up += len(candidates)
    stats.note_lookup(lk, evidence=False)
    for a, o in candidates:
        if restamps(o.feed_date, lk.found.get(a.url)):
            stats.add_evidence(o.feed_domain, a.url, o.feed_date, "db")  # type: ignore[arg-type]
    by_feed: dict[str, list[tuple[Article, _Origin]]] = {}
    for a, o in candidates:
        if a.url not in lk.found:
            by_feed.setdefault(o.feed_domain, []).append((a, o))
    seen = {a.url for a, _o in candidates}
    pool: dict[str, tuple[str, datetime]] = {}
    for url, feed_domain, feed_date in evidence_pool or ():
        if url not in seen and feed_domain not in DATE_CHECK_EXEMPT_FEEDS:
            pool.setdefault(url, (feed_domain, feed_date))

    bucket = int(now.timestamp() // DATE_VERIFY_BUCKET_SECONDS)
    flagged_before = set(stats.flagged())
    failed: dict[str, BaseException] = {}
    outcome: dict[str, PageEvidence] = {}
    plans: dict[str, _FeedPlan] = {}
    for fd in sorted(by_feed):
        plan = _per_feed(fd, failed, _plan_feed, fd, by_feed[fd], flagged=fd in flagged_before,
                         bucket=bucket, outcome=outcome, stats=stats)
        if plan is not None:
            plans[fd] = plan
    round1 = _fetch_order(plans, flagged_before, bucket=bucket, cap=DATE_CHECK_CAP)

    ex = ThreadPoolExecutor(max_workers=DATE_CHECK_WORKERS)
    try:
        futs = _submit_page_checks(ex, round1, stats)
        deadline = time.time() + DATE_CHECK_DEADLINE
        # The evidence-only urls are looked up while the pages download.
        if pool:
            ev_lk = existing_dates(list(pool))
            stats.looked_up += len(pool)
            stats.note_lookup(ev_lk, evidence=True)
            for url, (feed_domain, feed_date) in pool.items():
                if restamps(feed_date, ev_lk.found.get(url)):
                    stats.add_evidence(feed_domain, url, feed_date, "db")
        _collect_page_checks(futs, outcome, deadline, errors)
        for fd in sorted(plans):
            _per_feed(fd, failed, _assess_feed, plans[fd], outcome, stats)
        round2 = _second_round(plans, set(stats.flagged()) - flagged_before, failed,
                               room=DATE_CHECK_CAP - len(round1))
        if round2:
            futs = _submit_page_checks(ex, round2, stats)
            _collect_page_checks(futs, outcome, time.time() + DATE_CHECK_DEADLINE, errors)
            for fd in sorted({o.feed_domain for _a, o in round2}):
                _per_feed(fd, failed, _assess_feed, plans[fd], outcome, stats)
    finally:
        ex.shutdown(wait=False, cancel_futures=True)

    flagged = set(stats.flagged())
    # The candidate lookup is down: no stored date can tell a burst of
    # re-stamped stored posts from new ones, so a feed with any evidence at all
    # holds back what its spot check could not confirm (_feed_verdicts).
    lookup_down = bool(lk.unavailable)
    drop: set[str] = set()
    for fd in sorted(plans):
        cautious = lookup_down and fd not in flagged and stats.has_evidence(fd)
        if cautious:
            stats.cautious.add(fd)
        verdicts = _per_feed(fd, failed, _feed_verdicts, plans[fd], flagged=fd in flagged,
                             outcome=outcome, cautious=cautious)
        if verdicts is not None:
            _per_feed(fd, failed, _apply_verdicts, verdicts, hours=hours, stats=stats, drop=drop)
    for fd, exc in sorted(failed.items()):
        stats.fail(fd, exc)
        for a, _o in by_feed.get(fd, []):
            stats.defer(fd, "error", a.url)
            drop.add(a.url)
    if not drop:
        return articles
    return [a for a in articles if a.url not in drop]


def _apply_backfill_r2(articles: list[Article], redated: list[tuple[Article, ParsedDate]],
                       origins: dict[str, _Origin], stats: _DateStats, hours: int) -> list[Article]:
    """R2 on the snippet backfill's own page fetches: an article whose page proves
    it older takes the page date, and the window decides. A feed Stage 4b found
    serving a template date -- or whose backfilled pages share one -- keeps its
    feed dates. Google News items are grouped by their outlet, not under one
    "feed": three unrelated sites sharing a date are no template."""
    by_feed: dict[str, list[tuple[Article, ParsedDate]]] = {}
    for a, d in redated:
        o = origins.get(a.url)
        own_feed = o is not None and o.feed_domain not in DATE_CHECK_EXEMPT_FEEDS
        by_feed.setdefault(o.feed_domain if own_feed else a.domain, []).append((a, d))  # type: ignore[union-attr]
    drop: set[str] = set()
    for fd, pairs in sorted(by_feed.items()):
        if fd in stats.template:
            continue
        shared = shared_page_date((a.url, d) for a, d in pairs)
        if shared is not None:
            stats.template[fd] = shared.raw or shared.value.isoformat()
            continue
        for a, d in pairs:
            stats.older(a.domain, a.url)
            a.published_at = d.value
            if not within_window(a.published_at, hours):
                drop.add(a.url)
    if not drop:
        return articles
    return [a for a in articles if a.url not in drop]


def run_search(
    *,
    include_google_news: bool = True,
    fast_mode: bool = False,
    hours_override: int | None = None,
) -> dict:
    """Executa uma busca completa. Retorna estatisticas.

    Pipeline em 3 fases paralelas:
    1. Collect streamed: feeds retornam assim que disponivel.
    2. Pre-resolucao GNews (paralela ao collect): URLs news.google.com sao
       decodificadas com resolve_ex (RESOLVE_WORKERS=6) para nao causar
       rate-limit no Google. Itens nao-GNews vao direto para o enrich.
    3. Enrich: fetch_html nas URLs reais (48 workers, 12s deadline).

    fast_mode=True (usado pela pagina /headlines): passa need_snippet=False
    ao enrich_item, que retorna sem fetch_html quando title+published ja
    vieram do RSS. Em itens "bem formados" do feed, isso elimina a fase 3
    inteira; o que sobra e o proprio collect + resolucao GNews. Os cards
    da pagina de headlines so mostram titulo, fonte e link — snippet vazio
    nao prejudica a UI daquela rota.

    hours_override: quando nao-None, ignora cfg["window_hours"]. Usado pelo
    auto-refresh (sempre 24h leve) — mantem a janela maior do dropdown
    apenas como filtro de exibicao, sem sobrecarregar scans periodicos.
    """
    cfg = get_config()
    keywords: list[str] = cfg["keywords"]
    # Whole-word match opt-in (added 2026-05-20). Keywords flagged 'exact' in
    # news_hunter_keywords.match_type are matched with \\b{kw}\\b; the rest are
    # substring (legacy behaviour). Empty set means "all substring" — same as
    # before the feature shipped.
    exact_keywords: set[str] = set(cfg.get("exact_keywords") or set())
    hours: int = (
        hours_override if hours_override is not None else int(cfg["window_hours"])
    )

    # --- Multilingual matching union (§2.3) ---------------------------------
    # RETRIEVAL stays per-language (iter_collect asks Google for the live PT set
    # per PT domain and each LangConfig's curated native vocab per foreign
    # domain). MATCHING, however, must see every foreign native term or a foreign
    # item can never pass the sieve — so _keep_candidate / Stage 4 / lede rescue
    # all run over this UNION. Foreign terms are non-Latin substrings, so testing
    # them against PT/EN text adds zero false positives; exact_keywords is
    # unchanged (all foreign terms are substring — \b-exact is broken for Arabic).
    native_terms = [
        nat
        for c in LANGUAGES.values() if c.translate
        for nat, _canon in c.keyword_priority
    ]
    match_keywords: list[str] = list(keywords) + native_terms
    # native term -> canonical English concept, written into matched_keywords so
    # the /news-hunter feed's keyword scope surfaces a foreign story (§2.4). en
    # maps to itself (identity), so including it is a harmless no-op.
    native_to_canon: dict[str, str] = {
        nat: canon
        for c in LANGUAGES.values()
        for nat, canon in c.keyword_priority
    }

    # SCAN_ONLY_SOURCES / SCAN_SKIP_SOURCES (source_filter.py). Parsed before
    # start_run so a typo fails the run before anything is fetched or written.
    _filter_desc = describe_source_filter()
    allowlist_run = is_allowlist_run()
    if _filter_desc:
        log.info("source filter active: %s", _filter_desc)

    run_id = start_run()
    errors: list[str] = []
    # Zero-yield guard counters (zero_yield.py), filled by iter_collect and the
    # GNews resolve phase; judged by the service after the scan persisted.
    stage_stats = new_stage_stats()
    n_new = 0
    n_upserted = 0
    n_lede_ok = 0
    n_translated = 0
    n_retried = 0
    n_backfilled = 0
    # Date credibility (Stage 4b): pages read by this scan, and the counters of
    # the one INFO line every scan logs (zero included).
    reset_page_evidence()
    date_stats = _DateStats()
    # (url key, feed domain, feed date) of every keyword-matched item of a
    # domain's own feed -- the R3 re-stamp evidence pool.
    evidence_pool: list[tuple[str, str, datetime]] = []
    # domain -> items whose only keyword hit was the source's own name
    # (keyword_senses.SOURCE_OWN_NAME_KEYWORDS). Logged every scan.
    own_name_drops: dict[str, int] = {}
    # urls whose only keyword hits were their source's own name, before the
    # lede rescue has had its say (it may still save some of them)
    own_name_only: set[str] = set()
    # Non-article urls dropped before persistence, per EXCLUDED_URL_PATTERNS key
    # (store.py). Counted at the three points an item's real url becomes known —
    # collect, GNews resolve, stage 4 — and each drop removes the item from the
    # flow, so the counts are drop EVENTS, never double counted.
    n_excluded: dict[str, int] = {}
    # Set when the Google News decoder is held or tripped this scan (gnews_guard.py);
    # the service turns it into GNEWS_BLOCKED_EXIT.
    gnews_blocked: dict | None = None
    gnews_counts: dict[str, int] = {}

    try:
        t0 = time.time()
        # (item, matched, snippet, published, resolved_url, resolved_domain, extracted_title)
        enriched: list[tuple[RawItem, list[str], str, datetime | None, str, str, str]] = []
        seen_urls: set[str] = set()
        pending: dict = {}          # future -> (item, matched)  — enrich_ex
        pending_resolve: dict = {}  # future -> (item, matched)  — resolve_ex
        # Itens near-miss (titulo+summary nao casaram) candidatos a lede rescue.
        lede_candidates: list[RawItem] = []

        enrich_ex = ThreadPoolExecutor(max_workers=ENRICH_WORKERS)
        resolve_ex = ThreadPoolExecutor(max_workers=RESOLVE_WORKERS)
        n_raw = 0
        n_cand = 0
        n_cache = 0
        n_resolved_ok = 0
        # Wrappers the decoder actually turned into a publisher url (before the
        # exclusion rule and the enrich cap, which n_resolved_ok also applies).
        # Feeds the zero-yield guard: n_resolved_ok can be low for good reasons,
        # n_decoded at ~0 cannot (2026-09-20 decoder break, zero_yield.py).
        n_decoded = 0
        # Limita enriquecimentos por dominio.
        # Homepage scrapers (published_at=None) usam cap maior: sao paginas ja
        # topicas, entao vale a pena aceitar muito de cada uma.
        _enrich_count: dict[str, int] = {}
        _ENRICH_CAP = 20           # RSS, GNews, sitemaps
        _ENRICH_CAP_HOMEPAGE = 40  # homepage scrapers (sites topicos, aceita muito)
        # Contador SEPARADO para a fase 2a (resolucao de wrappers do Google
        # News). Antes as duas fases dividiam `_enrich_count`, e isso gastava o
        # cap DUAS VEZES para o mesmo artigo: uma ao submeter a resolucao e
        # outra ao submeter o enrich da URL ja resolvida. Consequencia: um
        # dominio coberto SO por Google News que produzisse >= 20 candidatos
        # esgotava o cap so com resolucoes e nao sobrava nenhuma vaga de enrich
        # — ou seja, quanto MAIS o dominio rendia, MENOS artigos ele
        # persistia, ate zero. Medido em 2026-08-04: br.investing.com devolvia
        # 100 itens frescos por scan e persistia ZERO; www.reuters.com caiu de
        # 10 para 1 assim que a query passou a devolver 100 frescos em vez de
        # 20. As duas fases limitam recursos diferentes (chamadas ao
        # gnewsdecoder vs. fetch_html), entao tem contadores diferentes.
        _resolve_count: dict[str, int] = {}
        _RESOLVE_CAP = 20

        # --- Google News decoder guard (gnews_guard.py) ----------------------
        # Resolved-link cache (decode each wrapper once), carry-over of the
        # wrappers this scan cannot decode, and the hold after a block. An
        # allowlist run reads it (cache + hold) but never writes it: its state
        # is loaded read-only (no directory), so save() is a no-op there.
        _gnews_now = time.time()
        gstate = gnews_guard.load(readonly=allowlist_run)
        _held = gstate.held_reason(_gnews_now)
        _decode_budget = gstate.decode_budget()    # paced (gnews_guard.PACE_FLOOR)
        DECODER_BREAKER.reset(held_reason=_held)
        if _held:
            (log.warning if allowlist_run else log.error)(
                "GNEWS-BLOCKED: Google News decoder %s; wrappers are carried over", _held)
        n_gnews_cache = 0
        n_gnews_undecodable = 0   # Google said "cannot decode" earlier: not re-sent (UNDECODABLE_TTL_S)
        n_gnews_submitted = 0
        n_gnews_deferred = 0
        n_pending_in = 0
        n_pending_expired = 0     # carried over, dropped unresolved (zero_yield COUNT rule)

        def _item_fields(it: RawItem, matched: list[str]) -> dict:
            return {
                "url": it.url, "title": it.title, "summary": it.summary,
                "published_at": it.published_at.isoformat() if it.published_at else None,
                "source_domain": it.source_domain, "feed_domain": it.feed_domain,
                "source_lang": it.source_lang, "matched": list(matched),
            }

        def _defer(it: RawItem, matched: list[str]) -> None:
            nonlocal n_gnews_deferred
            n_gnews_deferred += 1
            gstate.defer(_item_fields(it, matched), time.time())

        def _to_enrich(it: RawItem, matched: list[str], resolved_url: str, resolved_domain: str) -> None:
            """A resolved wrapper (decoded now or from the cache) -> exclusion, cap, enrich."""
            nonlocal n_resolved_ok
            # The GNews route is where every non-article shape came from:
            # the wrapper hides the real url until here, so this is the
            # first point the rule can see it — and it is before the enrich.
            _ex = excluded_url_reason(resolved_url)
            if _ex:
                n_excluded[_ex] = n_excluded.get(_ex, 0) + 1
                return
            _cnt = _enrich_count.get(resolved_domain, 0)
            if _cnt >= _ENRICH_CAP:
                return
            _enrich_count[resolved_domain] = _cnt + 1
            n_resolved_ok += 1
            resolved_it = RawItem(
                url=resolved_url,
                title=it.title,
                summary=it.summary,
                published_at=it.published_at,
                source_domain=resolved_domain,
                feed_domain=it.feed_domain,
                # Carry the language tag across the GNews resolve step, or
                # every foreign item (which ALWAYS arrives via the GNews
                # `site:` route) would lose it here and never translate.
                source_lang=it.source_lang,
            )
            fut2 = enrich_ex.submit(
                enrich_item, resolved_it,
                resolve_google_news=False,
                need_snippet=not fast_mode,
            )
            pending[fut2] = (resolved_it, matched)

        def _route_gnews(it: RawItem, matched: list[str]) -> None:
            """Cache hit -> enrich now; held / tripped / budget spent -> carry over; else decode."""
            nonlocal n_gnews_cache, n_gnews_submitted, n_gnews_undecodable
            hit = gstate.lookup(it.url)
            if hit is not None:
                n_gnews_cache += 1
                gstate.drop_pending(wrapper_key(it.url))
                _to_enrich(it, matched, hit[0], hit[1])
                return
            if gstate.is_undecodable(it.url, _gnews_now):
                n_gnews_undecodable += 1
                gstate.drop_pending(wrapper_key(it.url))
                return
            # Fase 2a: resolucao separada (max 6 paralelas → sem rate-limit).
            # Cap PROPRIO — ver _resolve_count acima.
            _cnt = _resolve_count.get(it.source_domain, 0)
            if _cnt >= _RESOLVE_CAP:
                return
            _resolve_count[it.source_domain] = _cnt + 1
            if not DECODER_BREAKER.allow() or n_gnews_submitted >= _decode_budget:
                _defer(it, matched)
                return
            n_gnews_submitted += 1
            fut = resolve_ex.submit(_resolve_google_news_url, it.url)
            pending_resolve[fut] = (it, matched)

        # Carried-over wrappers go FIRST: they have already waited a scan.
        if include_google_news and not allowlist_run:
            for _pkey, _entry in gstate.pending_oldest_first():
                try:
                    _pub = _entry.get("published_at")
                    _pit = RawItem(
                        url=_entry["url"], title=_entry.get("title") or "",
                        summary=_entry.get("summary") or "",
                        published_at=datetime.fromisoformat(_pub) if _pub else None,
                        source_domain=_entry.get("source_domain") or "",
                        feed_domain=_entry.get("feed_domain") or "news.google.com",
                        source_lang=_entry.get("source_lang"),
                    )
                except (KeyError, TypeError, ValueError):
                    gstate.drop_pending(_pkey)
                    continue
                # Too old, or its story left the window: lost, and counted.
                if gstate.expired(_entry, _gnews_now) or (
                    _pit.published_at is not None and not within_window(_pit.published_at, hours)
                ):
                    gstate.drop_pending(_pkey)
                    n_pending_expired += 1
                    continue
                _pk = normalize_url(_pit.url)
                if _pk in seen_urls:
                    continue
                seen_urls.add(_pk)
                n_pending_in += 1
                _route_gnews(_pit, list(_entry.get("matched") or []))

        try:
            for dom, items, err in iter_collect(
                keywords, hours, include_google_news=include_google_news,
                stage_stats=stage_stats,
            ):
                if err:
                    errors.append(err)
                if not items:
                    continue
                # R3 from the feed alone (no page, no database): most of this
                # fetch dated "just now" while the feed spans weeks is a bulk
                # re-stamp (date_credibility.fresh_spike).
                if dom not in DATE_CHECK_EXEMPT_FEEDS:
                    try:
                        spike = fresh_spike((it.published_at for it in items), datetime.now(timezone.utc))
                        if spike.tripped:
                            date_stats.add_spike(dom, spike)
                    except Exception as e:  # noqa: BLE001
                        _item_failed(date_stats, "fresh spike", dom, e)
                # Filtra items novos e aplica keyword match
                batch_keys: list[str] = []
                batch: list[tuple[RawItem, list[str], str]] = []
                for it in items:
                    n_raw += 1
                    key = normalize_url(it.url)
                    if key in seen_urls:
                        continue
                    seen_urls.add(key)
                    # Non-article surface (job board, topic hub, video player,
                    # wire wrapper): drop BEFORE the keyword match so it never
                    # costs a resolve, a fetch or a row. See store.py.
                    _ex = excluded_url_reason(key)
                    if _ex:
                        n_excluded[_ex] = n_excluded.get(_ex, 0) + 1
                        continue
                    # R3 extra evidence, read off every item the feed presents
                    # as fresh, keyword match or not (no fetch): a title that
                    # prints an older date than the <pubDate> proves this
                    # feed's dates are modification times. Fresh items only, so
                    # the flag lasts while the feed is passing old posts off as
                    # new -- not for as long as a re-stamped post stays anywhere
                    # in a 100-item feed.
                    if it.feed_domain not in DATE_CHECK_EXEMPT_FEEDS and it.published_at is not None:
                        try:
                            if within_window(it.published_at, hours) and _title_date_evidence(it):
                                date_stats.add_evidence(it.feed_domain, key, it.published_at, "title")
                        except Exception as e:  # noqa: BLE001
                            _item_failed(date_stats, "title evidence", it.url, e)
                    matched = _keep_candidate(
                        it, match_keywords, hours, exact_keywords,
                        allow_lede_rescue=True,
                        own_name_only=own_name_only,
                    )
                    if matched is None:
                        if it.url in own_name_only:     # dropped for good: count it
                            own_name_drops[it.source_domain] = own_name_drops.get(it.source_domain, 0) + 1
                        continue
                    # Near-miss: nao casou titulo/summary mas e RSS bem-formado.
                    # Desviado para a fase de lede rescue (capada) mais abaixo.
                    if matched == [LEDE_RESCUE_MARKER]:
                        lede_candidates.append(it)
                        continue
                    n_cand += 1
                    batch_keys.append(key)
                    batch.append((it, matched, key))
                    # R3 evidence is looked up on EVERY matched item of a feed,
                    # not only on the <= _ENRICH_CAP that reach stage 4: in the
                    # Kpler burst the stored posts re-dated first sank below
                    # the first 20 as the burst went on.
                    if (
                        it.published_at is not None
                        and it.feed_domain not in DATE_CHECK_EXEMPT_FEEDS
                    ):
                        evidence_pool.append((key, it.feed_domain, it.published_at))

                if not batch_keys:
                    continue
                # Lookup cache para o batch
                cached = get_cached_snippets(batch_keys)
                for it, matched, key in batch:
                    hit = cached.get(key)
                    if hit is not None and hit[0]:
                        n_cache += 1
                        sn, pub, domres, cached_title = hit
                        enriched.append((it, matched, sn, pub or it.published_at, key, domres, cached_title))
                    elif it.url.startswith("https://news.google.com/"):
                        _route_gnews(it, matched)
                    else:
                        # Fase 2b: enrich direto (URL real, sem gnewsdecoder)
                        _cap = _ENRICH_CAP_HOMEPAGE if it.published_at is None else _ENRICH_CAP
                        _cnt = _enrich_count.get(it.source_domain, 0)
                        if _cnt >= _cap:
                            continue
                        _enrich_count[it.source_domain] = _cnt + 1
                        fut = enrich_ex.submit(
                            enrich_item, it,
                            resolve_google_news=False,
                            need_snippet=not fast_mode,
                        )
                        pending[fut] = (it, matched)

            # --- Fase 2a: aguarda resolucoes restantes ---
            done_resolve, nd_resolve = wait(
                pending_resolve.keys(), timeout=RESOLVE_EXTRA
            )
            n_completed = 0        # decode attempts that came back (answer, error or timeout)
            cannot_decode: list[tuple[RawItem, list[str]]] = []
            for fut in done_resolve:
                it, matched = pending_resolve[fut]
                try:
                    resolved_url, resolved_domain = fut.result()
                except GNewsDeferred:
                    _defer(it, matched)       # held / 429 / sorry: not an attempt
                    continue
                except GNewsTransient:
                    # Timeout / transport error: a FAILED attempt (counted), but
                    # Google never answered for this wrapper -- it stays queued.
                    n_completed += 1
                    _defer(it, matched)
                    continue
                except Exception as e:  # noqa: BLE001
                    errors.append(f"resolve {it.url}: {e!s}")
                    resolved_url, resolved_domain = it.url, it.source_domain
                n_completed += 1
                if resolved_url.startswith("https://news.google.com/"):
                    cannot_decode.append((it, matched))   # a failure; marked or kept below
                    continue
                n_decoded += 1
                gstate.remember(it.url, resolved_url, resolved_domain, time.time())
                _to_enrich(it, matched, resolved_url, resolved_domain)
            for fut in nd_resolve:
                fut.cancel()
                # The deadline is not the wrapper's fault: carried over, first next scan.
                it, matched = pending_resolve[fut]
                _defer(it, matched)
            # "Cannot decode" takes a link off the carry-over and out of the
            # next scans (UNDECODABLE_TTL_S) only while the decoder demonstrably
            # works: a decode in this scan or in the 30-min window. With none,
            # the answer may be the decoder's fault (a changed protocol, a 200
            # captcha page): the link stays queued and is sent again, its
            # failures add up to a red scan, and a fixed decoder gets it back
            # on the next scan instead of UNDECODABLE_TTL_S later.
            decoder_works = n_decoded > 0 or gstate.rolling(time.time())[0] > 0
            n_gnews_cannot_decode_kept = 0
            for it, matched in cannot_decode:
                if decoder_works:
                    gstate.drop_pending(wrapper_key(it.url))
                    gstate.mark_undecodable(it.url, time.time())
                else:
                    n_gnews_cannot_decode_kept += 1
                    _defer(it, matched)

            # decoded / COMPLETED attempts: carried-over wrappers (deadline,
            # budget, breaker) are not failures; a block is gnews_blocked (exit
            # 4); deferral that never drains is the expired COUNT below.
            stage_stats["gnews_resolve"] = {"ok": n_decoded, "total": n_completed}
            stage_stats["gnews_pending_expired"] = {"count": n_pending_expired}
            if not allowlist_run:
                # Rolling judgement (zero_yield.py): the last 30 min of full scans.
                gstate.record_scan(time.time(), n_decoded, n_completed, n_pending_expired)
                _r_ok, _r_total, _r_expired = gstate.rolling(time.time())
                stage_stats["gnews_resolve"].update(rolling_ok=_r_ok, rolling_total=_r_total)
                stage_stats["gnews_pending_expired"]["rolling_count"] = _r_expired
            if n_pending_expired:
                log.warning("gnews guard: %d carried-over wrappers expired unresolved", n_pending_expired)

            _gnews_end = time.time()
            # The block verdict is the FULL scan's to give: an allowlist run (the
            # Brasil Energia job) never writes the state and is judged on its own
            # source (zero_yield's selected_* rules); a hold it merely honours, or
            # a trip it cannot persist, must not turn it red and mask its exit 3.
            _trip_reason = DECODER_BREAKER.verdict()
            if allowlist_run:
                if _trip_reason or _held:
                    log.warning("gnews guard (allowlist run, not judged here): %s", _trip_reason or _held)
            elif _trip_reason and gstate.ephemeral:
                # Nothing is held: the next run is a fresh runner with a fresh IP.
                gnews_blocked = {"state": "tripped", "reason": _trip_reason, "until": None}
                log.error("GNEWS-BLOCKED: decoder breaker tripped (%s); this run's remaining wrappers were "
                          "skipped (ephemeral runner: no hold)", _trip_reason)
            elif _trip_reason:
                _blk = gstate.trip(_trip_reason, _gnews_end)
                gnews_blocked = {"state": "tripped", "reason": _blk["reason"], "until": _blk["until"],
                                 "strikes": _blk["strikes"], "minutes": _blk["minutes"]}
                log.error(
                    "GNEWS-BLOCKED: decoder breaker tripped (%s); decoder held %d min (strike %d)",
                    _blk["reason"], _blk["minutes"], _blk["strikes"],
                )
            elif _held:
                gnews_blocked = {"state": "held", "reason": _held, "until": gstate.blocked_until()}
            elif DECODER_BREAKER.ok > 0 and DECODER_BREAKER.throttled == 0:
                # Only a scan with decodes and not one throttled answer lifts a
                # lapsed hold and its strikes: 1-in-4 under throttling must not.
                gstate.clear_block()
            _next_budget = _decode_budget
            if not allowlist_run and not gstate.ephemeral:   # read-only / unpaced: nothing to re-pace
                _next_budget = gstate.update_pace(
                    budget=_decode_budget, tripped=bool(_trip_reason),
                    throttled=DECODER_BREAKER.throttled > 0, clean=DECODER_BREAKER.clean(),
                    spent=n_gnews_submitted >= _decode_budget,
                )
            _saved = gnews_guard.save(gstate, _gnews_end)
            gnews_counts = {
                "cache_hit": n_gnews_cache, "submitted": n_gnews_submitted,
                "completed": n_completed, "deferred": n_gnews_deferred,
                "pending_in": n_pending_in, "pending_expired": n_pending_expired,
                "throttled": DECODER_BREAKER.throttled, "transport": DECODER_BREAKER.transport,
                "undecodable": n_gnews_undecodable, "budget": _decode_budget, "next_budget": _next_budget,
                "cannot_decode": len(cannot_decode), "cannot_decode_kept": n_gnews_cannot_decode_kept,
            }
            log.info(
                "gnews guard: cache_hit=%d undecodable=%d budget=%s submitted=%d completed=%d decoded=%d "
                "cannot_decode=%d (kept=%d: no decode in 30 min) deferred=%d (throttled=%d transport=%d) "
                "pending_in=%d pending_expired=%d next_budget=%s | state %s",
                n_gnews_cache, n_gnews_undecodable, "unpaced" if gstate.ephemeral else _decode_budget,
                n_gnews_submitted, n_completed, n_decoded,
                len(cannot_decode), n_gnews_cannot_decode_kept,
                n_gnews_deferred, DECODER_BREAKER.throttled, DECODER_BREAKER.transport, n_pending_in,
                n_pending_expired, "unpaced" if gstate.ephemeral else _next_budget,
                ", ".join(f"{k}={v}" for k, v in _saved.items()),
            )
            log.info(
                "Candidatos: %d (brutos %d) | cache_hit=%d resolve=%d(ok=%d) decoded=%d "
                "resolve_cancelled=%d enrich=%d",
                n_cand, n_raw, n_cache, len(pending_resolve), n_resolved_ok,
                n_decoded, len(nd_resolve), len(pending),
            )

            # --- Fase 3: aguarda enrich ---
            done, not_done = wait(pending.keys(), timeout=ENRICH_DEADLINE)
            for fut in done:
                it, matched = pending[fut]
                try:
                    snippet, published, resolved_url, resolved_domain, ext_title = fut.result()
                except Exception as e:  # noqa: BLE001
                    errors.append(f"enrich {it.url}: {e!s}")
                    snippet = ""
                    published = it.published_at
                    resolved_url = it.url
                    resolved_domain = it.source_domain
                    ext_title = ""
                enriched.append((it, matched, snippet, published, resolved_url, resolved_domain, ext_title))
            # Items que nao terminaram a tempo sao descartados. Antes salvavamos
            # homepage scrapers com published=now, mas isso fazia artigos VELHOS
            # (fixados em secoes) aparecerem como "agora".
            for fut in not_done:
                fut.cancel()

            # --- Fase 3b: lede rescue (added 2026-06-09) -----------------
            # Near-miss de RSS (titulo + summary nao casaram). Busca o corpo
            # (lede) de um subconjunto CAPADO e re-valida keyword. Capta
            # artigos cuja keyword vive so no primeiro paragrafo — caso eixos
            # "Comece seu dia", titulo editorial + description < 150 chars.
            if lede_candidates:
                rescued_urls: set[str] = set()
                n_lede_ok = _run_lede_rescue(
                    lede_candidates,
                    match_keywords,
                    exact_keywords,
                    enriched,
                    errors,
                    rescued_urls=rescued_urls,
                    own_name_only=own_name_only,
                )
                # Own-name near-misses the lede did not save -- not selected
                # (cap) or a body that also only said the source's name -- are
                # dropped for good: count them now, and only them.
                for it in lede_candidates:
                    if it.url in own_name_only and it.url not in rescued_urls:
                        own_name_drops[it.source_domain] = own_name_drops.get(it.source_domain, 0) + 1
        finally:
            resolve_ex.shutdown(wait=False, cancel_futures=True)
            enrich_ex.shutdown(wait=False, cancel_futures=True)

        # Stage 4: janela final + validacao de titulo/snippet.
        # Homepage scrapers apontam para paginas topicas — nao exigem snippet
        # nem re-validacao de keyword (a pagina em si garante relevancia).
        now = datetime.now(timezone.utc)
        to_persist: list[Article] = []
        # url (normalised) -> where its date came from, for Stage 4b.
        origins: dict[str, _Origin] = {}
        n_dropped_blind = 0
        # selected_pages (zero_yield.py): allowlist runs only.
        sel_pages = {"ok": 0, "total": 0}
        for it, matched, snippet, published, resolved_url, resolved_domain, ext_title in enriched:
            # Last gate before persistence: enrich can hand back a url the
            # earlier gates never saw (cache hits, a redirect followed).
            _ex = excluded_url_reason(resolved_url)
            if _ex:
                n_excluded[_ex] = n_excluded.get(_ex, 0) + 1
                continue
            is_topic = it.feed_domain in HOMEPAGE_SCRAPERS
            # Titulo real, em ordem de confianca: feed > pagina > listagem.
            # (O fallback de slug NAO conta como titulo real — ver abaixo.)
            real_title = it.title or ext_title or it.title_hint

            # Itens de scraper de listagem chegam aqui sabendo APENAS que existe
            # um link numa pagina. Titulo da pagina ou corpo sao a prova de que
            # o artigo foi de fato alcancado. Sem nenhum dos dois o fetch falhou
            # (404 de slug-variante, timeout, sessao caida) e nao ha noticia —
            # so um slug. Descarta; o item segue na listagem e o proximo scan
            # (~5 min) tenta de novo.
            if allowlist_run and is_topic and is_selected(it.feed_domain):
                sel_pages["total"] += 1
                if snippet or ext_title:
                    sel_pages["ok"] += 1
            if is_topic and not (snippet or ext_title):
                n_dropped_blind += 1
                continue

            # Data, em ordem de confianca:
            #   1. a real (feed ou meta/JSON-LD da pagina)
            #   2. a que a LISTAGEM imprimiu (dia exato, verificavel, estavel)
            #   3. now(), so para paginas "ultimas noticias" e so como carimbo
            #      de PRIMEIRA DESCOBERTA (published_is_approx -> o sink nunca
            #      re-carimba uma linha que ja existe).
            published_is_approx = False
            if published is None:
                if it.published_hint is not None:
                    published = it.published_hint
                elif it.feed_domain in RECENT_ONLY_SCRAPERS and real_title:
                    # Caso legitimo: paywall/bot-detection impediu ler a data,
                    # mas sabemos o titulo e a pagina so lista material recente.
                    published = now
                    published_is_approx = True
                else:
                    # Sem titulo real e sem data nao ha noticia: o que sobraria
                    # e um slug carimbado com a hora de agora. Descarta.
                    continue
            # R2 from the title: the date a feed prints at the end of its own
            # title ("... | Kpler - Jun 30, 2026") costs no fetch and is read
            # here; the window below drops an old item -- counted, never
            # silent. The page's own date is judged in Stage 4b, for the whole
            # scan at once.
            source_name = source_name_for(resolved_domain)
            feed_date = it.published_at
            if feed_date is not None and not published_is_approx and real_title and "|" in real_title:
                try:
                    _, title_date = split_source_suffix(real_title, source_name)
                    if is_older(title_date, feed_date) and title_date.value < published:  # type: ignore[union-attr]
                        published = title_date.value  # type: ignore[union-attr]
                        date_stats.older(resolved_domain, normalize_url(resolved_url), by_title=True)
                except Exception as e:  # noqa: BLE001
                    _item_failed(date_stats, "title date", resolved_url, e)
            if not within_window(published, hours):
                continue
            # Wrapper Google News nao resolvido = link quebrado, descarta.
            if resolved_url.startswith("https://news.google.com/"):
                continue
            # Para fontes NAO topicas, snippet e obrigatorio (garante relevancia
            # via re-validacao de keyword). Para homepage scrapers, aceita sem.
            # Em fast_mode (headlines), aceita sem snippet: a relevancia ja foi
            # validada no _keep_candidate via titulo ou summary do RSS.
            if not snippet and not is_topic and not fast_mode:
                continue

            # Titulo real (feed > pagina > listagem) ou, em ultimo caso, o slug
            # da URL. O slug so e aceitavel porque, chegando aqui, a data e
            # REAL (nao fabricada): e o caso dos sitemaps WordPress, cujo
            # <lastmod> da a data mesmo quando o fetch da pagina falha.
            if real_title:
                # T: "<headline> | <own source>( - <date>)" loses the suffix,
                # and a title ending with the page's <h1> becomes the h1 (only
                # when enrich read the page this scan).
                page_ev = page_seen(resolved_url)
                try:
                    display_title = clean_display_title(
                        real_title, source_name, page_ev.headlines if page_ev else (),
                        url=resolved_url,
                    )
                except Exception as e:  # noqa: BLE001
                    _item_failed(date_stats, "title cleaning", resolved_url, e)
                    display_title = real_title
            else:
                # Fallback: slug da URL. urldecode percent-escapes (%C3%A1 -> á)
                # e capitaliza como sentence case — senao fica "projeto cine petrobras...".
                slug = resolved_url.rstrip("/").rsplit("/", 1)[-1]
                raw = unquote(slug).replace("-", " ").strip()
                display_title = raw[:1].upper() + raw[1:] if raw else resolved_url

            # Clampa published_at no futuro: alguns sites (ex.: agencia.petrobras)
            # publicam metadata com timestamp agendado. Evita "há -51 min".
            # Tambem e um valor fabricado — marca como aproximado para nao ser
            # re-carimbado a cada scan numa linha que ja existe.
            if published and published > now + timedelta(minutes=5):
                published = now
                published_is_approx = True

            final_hay = f"{display_title} \n {snippet}"
            sense_ctx = strip_related(it.summary)
            raw_final = matches_keywords(
                final_hay, match_keywords, exact_keywords, sense_context=sense_ctx
            )
            # The source's own name never counts on its own domain (`Kpler` on
            # kpler.com): its titles, bylines and bodies all say it.
            final_match = drop_own_name(raw_final, resolved_domain)
            if is_topic:
                # Site ja e topico — se nao casou keyword especifica, marca como #topic.
                if not final_match:
                    final_match = ["#topic"]
            elif not final_match:
                # Sem snippet (fast_mode) items so casam via titulo; se _keep_candidate
                # aprovou apenas pelo summary RSS, mantem os keywords originais.
                # ...minus any keyword the final text shows in an excluded sense:
                # without this filter the fallback would resurrect the very hit
                # the sense exclusion just dropped (keyword_senses.py).
                if fast_mode and matched:
                    # `matched` never holds the source's own name: stage 1 and
                    # the lede rescue both dropped it already.
                    final_match = drop_sense_excluded(
                        matched, f"{final_hay} \n {sense_ctx}", exact_keywords
                    )
                    if not final_match:
                        continue
                else:
                    # Re-validacao estrita para fontes genericas.
                    if raw_final:   # every hit was the source's own name
                        own_name_drops[resolved_domain] = own_name_drops.get(resolved_domain, 0) + 1
                    continue
            # Rewrite native foreign terms to their canonical English concept so
            # the /news-hunter feed's keyword scope surfaces the item (§2.4):
            # 'نفط' -> 'oil'. Sentinels (#topic/#pending) and Latin keywords map
            # to themselves. Dedupe preserving order (both غاز and حقل غاز -> gas).
            canon_match: list[str] = []
            for k in final_match:
                c = native_to_canon.get(k, k)
                if c not in canon_match:
                    canon_match.append(c)
            final_match = canon_match
            article_url = normalize_url(resolved_url)
            to_persist.append(Article(
                url=article_url,
                domain=resolved_domain,
                source_name=source_name,
                title=display_title,
                snippet=snippet,
                published_at=published,
                found_at=now,
                matched_keywords=final_match,
                published_is_approx=published_is_approx,
                source_lang=it.source_lang,
            ))
            origins.setdefault(article_url, _Origin(
                feed_domain=it.feed_domain,
                feed_date=None if published_is_approx else feed_date,
                fetch_url=resolved_url,
            ))

        # --- Stage 4b: date credibility (added 2026-09-25) --------------------
        # R3: never-seen items of a feed caught re-stamping are verified
        # against their page or deferred. See _run_date_credibility.
        t_dc = time.time()
        try:
            to_persist = _run_date_credibility(
                to_persist, origins, date_stats, hours=hours, now=now, errors=errors,
                evidence_pool=evidence_pool,
            )
        except Exception as e:  # noqa: BLE001
            # The guard must never stop the upsert: this scan persists as it
            # would have without Stage 4b, every source (Google News included).
            log.error("date-credibility check (Stage 4b) failed; this scan persists without it",
                      exc_info=True)
            date_stats.fail("stage", e)
            errors.append(f"date credibility: {e!s}")
        date_stats.seconds = time.time() - t_dc

        if allowlist_run:
            stage_stats["selected_pages"] = sel_pages

        # Always logged, zero included: a filter nobody can see the size of is
        # a filter nobody notices eating real articles.
        log.info(
            "excluded %d non-article urls%s",
            sum(n_excluded.values()),
            (" (" + ", ".join(f"{k}={v}" for k, v in sorted(n_excluded.items())) + ")")
            if n_excluded else "",
        )
        # Same rule for the own-name keyword: every item it took out is counted.
        log.info(
            "own-name keywords: %d items matched only their source's own name%s",
            sum(own_name_drops.values()),
            (" (" + ", ".join(f"{k}={v}" for k, v in sorted(own_name_drops.items())) + ")")
            if own_name_drops else "",
        )

        if n_dropped_blind:
            # Observabilidade: um scraper de listagem que passa a falhar por
            # completo (sessao expirada, WAF novo) agora some do feed em vez de
            # entupi-lo com slugs. Sem esta linha isso seria silencioso.
            log.info(
                "%d itens de listagem descartados sem titulo/corpo/data "
                "(enrich falhou; serao re-tentados no proximo scan)",
                n_dropped_blind,
            )

        # --- Stage 3d: snippet backfill (added 2026-08-20) -------------------
        # Espelho do lede rescue para quem casou no TITULO: busca o corpo dos
        # aprovados que continuam sem snippet. Antes da traducao de proposito,
        # para que um item estrangeiro backfillado ja saia com snippet_en.
        backfill_redated: list[tuple[Article, ParsedDate]] = []
        n_backfilled = _run_snippet_backfill(to_persist, errors, backfill_redated, date_stats)
        # R2 on the backfill's own page fetches (_apply_backfill_r2). Like Stage
        # 4b, it must never stop the upsert.
        if backfill_redated:
            try:
                to_persist = _apply_backfill_r2(to_persist, backfill_redated, origins,
                                                date_stats, hours)
            except Exception as e:  # noqa: BLE001
                log.error("date-credibility check of the snippet backfill failed; its dates stay "
                          "as they came", exc_info=True)
                date_stats.fail("backfill", e)

        # Always logged, zero included: a date rule nobody can see the size of
        # is a rule nobody notices eating real articles.
        log.info(date_stats.log_line())

        # --- Stage 3c: translate the kept FOREIGN items to English (§3) ------
        # Runs on the final kept set, after enrich + lede — never the firehose.
        # Fail-soft: leaves title_en NULL and keeps the native row on any error.
        attempted_tx: set[str] = set()
        n_translated = _run_translation(to_persist, errors, attempted_tx)

        n_new = upsert_articles(to_persist)
        n_upserted = len(to_persist)
        # upsert_articles / push_new swallow every exception and return 0, so a
        # dead Supabase reads as "nothing new". Rows to save and none saved is
        # a failed scan: tagged `fatal:` so the service exits non-zero.
        if to_persist and not n_new:
            msg = f"fatal: save wrote 0 of {len(to_persist)} rows"
            log.error(msg)
            errors.append(msg)

        # --- Stage 3e: retry stored rows still missing title_en --------------
        # AFTER the upsert, so the database reflects this scan's results and
        # the fill-only UPDATE cannot race this scan's own write.
        # Skipped on an allowlist run: it works on stored rows of EVERY source,
        # which is the full scan's job (two jobs would race the same rows).
        n_retried = 0 if allowlist_run else _run_translation_retry(attempted_tx, errors)

        from .translate import pop_backend_stats
        tx_stats = pop_backend_stats()
        if tx_stats:
            log.info(
                "translate backends: %s",
                ", ".join(f"{k}={v}" for k, v in sorted(tx_stats.items())),
            )

    except Exception as e:  # noqa: BLE001
        log.exception("Falha na busca")
        errors.append(f"fatal: {e!s}")
    finally:
        finish_run(run_id, n_upserted, errors[:200])  # cap de erros no historico
        # finish_run is a no-op in cloud mode (no runs table), so without this
        # the errors list dies here and the service only ever prints its LENGTH
        # ("errors=2"), which names nothing and is impossible to act on.
        if errors:
            head = "; ".join(errors[:10])
            log.info(
                "errors (%d): %s%s",
                len(errors), head, " ..." if len(errors) > 10 else "",
            )

    return {
        "run_id": run_id,
        "n_new": n_new,
        "n_total": n_upserted,
        "errors": errors,
        "window_hours": hours,
        "keywords_count": len(keywords),
        "exact_keywords_count": len(exact_keywords),
        "lede_rescued": n_lede_ok,
        "snippets_backfilled": n_backfilled,
        "translated": n_translated,
        "translation_retried": n_retried,
        "excluded": sum(n_excluded.values()),
        "excluded_by_rule": dict(sorted(n_excluded.items())),
        "date_page_older": date_stats.n_page_older,
        "date_deferred": date_stats.n_deferred,
        "date_unverified_admitted": date_stats.n_unverified,
        "date_restamp_domains": date_stats.flagged(),
        "own_name_dropped": sum(own_name_drops.values()),
        "stage_stats": stage_stats,
        "gnews_blocked": gnews_blocked,
        "gnews_guard": gnews_counts,
    }


# Janela fixa do auto-scan: scans sempre usam 24h. O frontend filtra por
# janela menor no cliente quando necessario.
AUTO_SCAN_HOURS = 24
