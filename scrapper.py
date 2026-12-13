"""
scrapper 2 - Google News RSS + concurrent/async version (fast & resilient)

CHANGES IN THIS VERSION:
- Added DECODER_LIMITER (12 req/min) to throttle gnewsdecoder and prevent batchexecute blocks.
- resolve_url() returns None on decode failure instead of falling back to raw news.google.com URLs.
- search_company() tracks decode failures, trips CIRCUIT_BREAKER, and marks failed companies as Blocked - Retry.
- scrape_url() rejects Google News JS shells (news.google.com / window.wiz_progress).
- Optimized httpx.Limits and expanded connection pooling to prevent socket starvation.
- Added robust timeout and AsyncHTTPTransport automatic retries to eliminate status = - timeouts.
- Preserved full concurrency and speed while solving socket drop issues under load.
- "Not Processed" status for companies never searched (checkpoint / interrupt safe).
- Pause & resume: RESUME_SKIP_ALL_PROCESSED skips companies that were actually searched.
   "Not Processed" and "Blocked - Retry" are run again.
- Companies run in master-file order, starting at the first data row.
- Google blocks / timeouts are NOT saved as "Not Found" (those rows are retried).
- Interrupt cancels in-flight tasks before the HTTP client is closed.
"""

import asyncio
import random
import re
import os
import time
from collections import Counter, deque
from functools import lru_cache
from urllib.parse import urlparse

import httpx
import pandas as pd
from selectolax.parser import HTMLParser
from tqdm.asyncio import tqdm_asyncio

try:
    import trafilatura
except ImportError:
    trafilatura = None

import xml.etree.ElementTree as ET

try:
    # pip install spacy && python -m spacy download en_core_web_sm
    import spacy
    try:
        _NLP = spacy.load("en_core_web_sm", disable=["lemmatizer", "tagger", "parser"])
        if "senter" not in _NLP.pipe_names and "parser" not in _NLP.pipe_names:
            try:
                _NLP.add_pipe("sentencizer")
            except Exception:
                pass
    except OSError:
        print("Note: spaCy model 'en_core_web_sm' not found. Run:\n"
              "  python -m spacy download en_core_web_sm\n"
              "Falling back to preposition-based location extraction for now.")
        _NLP = None
except ImportError:
    print("Note: spaCy not installed (pip install spacy) - falling back to "
          "preposition-based location extraction.")
    spacy = None
    _NLP = None

try:
    # pip install googlenewsdecoder
    from googlenewsdecoder import gnewsdecoder
except ImportError:
    gnewsdecoder = None

# ----------------------- CONFIG -----------------------
MASTER_FILE = r"C:\Users\CHANDRAKANTH\companies 10-20K.xlsx"
OUTPUT_FILE = "layoffs_result_10K-20Kcompanies.xlsx"
MAX_COMPANIES = 10000
ARTICLES_PER_COMPANY = 3
MIN_ARTICLES_PER_COMPANY = 1

COMPANY_CONCURRENCY = 3
URL_CONCURRENCY = 2

RSS_REQUESTS_PER_MINUTE = 24
DECODER_REQUESTS_PER_MINUTE = 24  # ~1 decode every 5s to keep Google batchexecute happy

RSS_MAX_RETRIES = 1        # one blocked/empty response  kills a company
RSS_BACKOFF_BASE = 4
RSS_BACKOFF_CAP = 90

BLOCK_STREAK_THRESHOLD = 20
CIRCUIT_BREAKER_COOLDOWN = 180

CHECKPOINT_EVERY = 10

# True  = skip every company that was actually searched.
#         "Not Processed" and "Blocked - Retry" always run again.
# False = retry 'Not Found' / 'No Number' companies; only 'Layoff Found' are skipped.
RESUME_SKIP_ALL_PROCESSED = True

# Older runs saved Google blocks as "Not Found", and those cannot be told apart from
# real misses. Set True for ONE run to re-queue every "Not Found" company, then set
# it back to False so genuine misses are not searched forever.
RETRY_EXISTING_NOT_FOUND = False

# If True, stop searching a company after two empty RSS stages (faster, but can miss coverage).
EARLY_EXIT_ON_EMPTY = False

# URLs from BAD_SITES are normally dropped. If a company ends up with fewer than
# MIN_ARTICLES_PER_COMPANY good URLs, try these as a last resort.
USE_BAD_SITES_AS_FALLBACK = False

PROXIES = []  # e.g. ["http://user:pass@proxy1:8080"]

# legacy window used by location extraction / company_owns_match
CONTEXT_WINDOW = 500

# ---- loosened number extraction settings ----
MIN_LAYOFF_NUMBER = 10        # smallest headcount accepted
MAX_LAYOFF_NUMBER = 30_000   # largest headcount accepted
NUMBER_MIN_SCORE = 2          # candidate must score at least this
PARAGRAPH_CHUNK_CHARS = 800   # chunk size when an article has no paragraph breaks

USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Safari/605.1.15",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:125.0) Gecko/20100101 Firefox/125.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36",
]

def random_headers(accept=None):
    return {
        "User-Agent": random.choice(USER_AGENTS),
        "Accept": accept or "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
    }

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
}

DISCARD_TITLE_WORDS = [
    "the list of", "tracker", "roundup", "across tech",
    "ceos are", "tech sector", "all the layoffs", "job losses tracker",
    "challenge", "code", "tutorial", "course", "javascript"
]

STATUS_LAYOFF_FOUND = "Layoff Found"
STATUS_ARTICLE_NO_NUMBER = "Article Found - No Number"
STATUS_NOT_FOUND = "Not Found"
STATUS_ROUNDUP_SKIPPED = "Skipped - Roundup Article"
STATUS_NOT_PROCESSED = "Not Processed"
# Search never finished (Google block, timeout, socket drop). Not a real miss —
# resume must search this company again.
STATUS_SEARCH_BLOCKED = "Blocked - Retry"

# Rows with these statuses do not count as "already processed".
RETRY_STATUSES = {STATUS_SEARCH_BLOCKED, STATUS_NOT_PROCESSED}

# fetch_rss outcomes. EMPTY is a real Google answer with zero items.
# BLOCKED / ERROR must never be treated as "no news".
RSS_OK = "ok"
RSS_EMPTY = "empty"
RSS_BLOCKED = "blocked"
RSS_ERROR = "error"

GNEWS_URL = "https://news.google.com/rss/search"
GNEWS_PARAMS = {"hl": "en-US", "gl": "US", "ceid": "US:en"}
SEARCH_AFTER = "2025-01-01"

def jitter(base, spread=0.5):
    """Small randomized delay so requests aren't perfectly uniform."""
    return base + random.uniform(0, spread)

# ----------------------- HELPERS -----------------------
_SHARE_CLASS_RE = re.compile(
    r"\b(?:class\s+[A-Z0-9]{1,2}|series\s+[A-Z0-9]{1,2}|ordinary\s+shares?|common\s+(?:stock|shares?)|"
    r"preferred\s+(?:stock|shares?)|depositary\s+(?:receipts?|shares?)|adr|ads|gdr|"
    r"[ah]\s+shares?|reg(?:istered)?\s+shares?|nvdr|dr|units?)\b",
    re.IGNORECASE,
)
_LEGAL_SUFFIX_RE = re.compile(
    r"\b(\.com| com|Incorporated|Inc|LLC|PLC|PJSC|Co|"
    r"S\.A\.?|N\.V\.?|AG|SA|SE|NV|ASA|KGaA|GmbH|Bhd|Sdn|Pty)\b",
    re.IGNORECASE,
)

def clean_name(name):
    original = name
    name = re.sub(r"^The\s+", "", name, flags=re.I)
    name = _SHARE_CLASS_RE.sub("", name)
    name = _LEGAL_SUFFIX_RE.sub("", name)
    name = re.sub(r"[,\.&()\-]+", " ", name)
    name = re.sub(r"\s+", " ", name).strip()
    if not name:
        name = re.sub(r"\s+", " ", _SHARE_CLASS_RE.sub("", original)).strip() or original.strip()
    return name

NAME_STOPWORDS = {
    "the", "and", "of", "for",
    "inc", "llc", "plc", "class",
}

def significant_words(company_clean):
    raw_words = re.split(r"[\s\-]+", company_clean.lower())
    return [w for w in raw_words if len(w) > 2 and w not in NAME_STOPWORDS]

def company_mentioned(context_lower, company_clean_lower, sig_words):
    if company_clean_lower and company_clean_lower in context_lower:
        return True
    if not sig_words:
        return False
    return any(w in context_lower for w in sig_words)

ALL_COMPANIES_REGISTRY = []  # list of (clean_lower_name, [sig_words])

def build_company_registry(companies):
    registry = []
    for c in companies:
        cl = clean_name(c).lower()
        registry.append((cl, significant_words(cl)))
    return registry

def _nearest_occurrence_distance(region, center, needles):
    best = None
    for nd in needles:
        if not nd:
            continue
        start = 0
        while True:
            idx = region.find(nd, start)
            if idx == -1:
                break
            d = min(abs(idx - center), abs(idx + len(nd) - center))
            if best is None or d < best:
                best = d
            start = idx + 1
    return best

def company_owns_match(text_l, match_start, match_end, self_clean, self_sig_words,
                        window=None, fwd=40, competitor_radius=100, margin=10):
    window = window if window is not None else CONTEXT_WINDOW
    lo = max(0, match_start - window)
    hi = min(len(text_l), match_end + fwd)
    region = text_l[lo:hi]
    center = (match_start + match_end) // 2 - lo

    self_needles = ([self_clean] if self_clean else []) + list(self_sig_words)
    self_dist = _nearest_occurrence_distance(region, center, self_needles)
    if self_dist is None:
        return False

    for cl, sw in ALL_COMPANIES_REGISTRY:
        if cl == self_clean:
            continue
        other_dist = _nearest_occurrence_distance(region, center, [cl] + sw)
        if other_dist is None:
            continue
        if other_dist > competitor_radius:
            continue
        if other_dist + margin < self_dist:
            return False

    return True

LAYOFF_TITLE_HINT = re.compile(
    r"lay[\s-]?offs?\b|laid[\s-]?off\b|lay(?:s|ing)?[\s-]?off\b|job\s?cuts?\b|"
    r"(?:cut(?:s|ting)?|eliminat\w*|downsiz\w*|slash\w*|trim\w*|axe[sd]?|reduc\w*)"
    r".{0,25}?(?:jobs?|staff|workforce|employees?|positions?|roles?|headcount)"
    r"|job\s+losses|jobs?\s+(?:to\s+go|at\s+risk|axed|slashed|lost|cut)"
    r"|redundanc\w+|retrench\w*"
    r"|shed(?:s|ding)?\s+(?:\d[\d,]*\s+)?(?:jobs?|staff|workers|roles|employees)"
    r"|scrap(?:s|ping)?\s+(?:\d[\d,]*\s+)?jobs?"
    r"|let(?:s|ting)?\s+go\b|stellenabbau"
    r"|(?:workforce|headcount)\s+(?:reductions?|cuts?)",
    re.IGNORECASE,
)

BAD_SITES = {
    "bloomberg.com", "bizjournals.com", "thestreet.com", "nytimes.com",
    "genengnews.com", "benzinga.com", "fox16.com", "al.com",
    "datacenterdynamics.com", "fiercepharma.com", "pharmaceutical-technology.com",
    "pharmalive.com", "privatebankerinternational.com", "apnews.com",
    "geekwire.com", "wraltechwire.com", "fastcompany.com", "nj.com",
    "aimagazine.com", "oregonlive.com", "stocktwits.com", "wsj.com",
    "seekingalpha.com", "reuters.com", "happi.com", "wnyt.com",
}

def is_good_url(url):
    bad_platforms = ["youtube.com", "facebook.com", "twitter.com", "x.com", "reddit.com",
                     "pinterest.", "quora.com", "medium.com", "github.com"]
    low = url.lower()
    if any(b in low for b in bad_platforms):
        return False
    if any(b in low for b in BAD_SITES):
        return False
    return True

def is_valid_title(title, company_clean):
    t_lower = title.lower()
    c_lower = company_clean.lower()

    if any(phrase in t_lower for phrase in DISCARD_TITLE_WORDS):
        return False

    if not LAYOFF_TITLE_HINT.search(title):
        return False

    sig_words = significant_words(company_clean)
    return company_mentioned(t_lower, c_lower, sig_words)

LAYOFF_VERB = (
    r"(?:lay(?:s|ing)?[\s-]?offs?|laid[\s-]?off|cut(?:cutting|s)?"
    r"|eliminat(?:e[ds]?|ing)|downsiz(?:ed|ing)|slash(?:ed|ing)?"
    r"|reduc(?:e[ds]?|ing|tion))"
)

COMPETITOR_NAMES = ["amazon", "google", "meta", "microsoft", "intel", "tesla",
                    "apple", "salesforce", "alphabet", "walmart"]

MAX_COMPETITORS_PER_ARTICLE = 2

SAME_COMPANY_GROUPS = [{"google", "alphabet"}]

_COMPETITOR_RE = re.compile(r"\b(" + "|".join(map(re.escape, COMPETITOR_NAMES)) + r")\b", re.IGNORECASE)

def competitor_names_in_article(text, company_name):
    self_words = set(re.findall(r"[a-z0-9]+", clean_name(company_name).lower()))
    for group in SAME_COMPANY_GROUPS:
        if self_words & group:
            self_words |= group
    found = {m.group(1).lower() for m in _COMPETITOR_RE.finditer(text)}
    return sorted(found - self_words)

# ----------------------- NUMBER / PERCENTAGE EXTRACTION -----------------------
LAYOFF_ANY = re.compile(
    LAYOFF_VERB
    + r"|job\s?cuts?|workforce\s+reductions?|headcount\s+(?:reductions?|cuts?)"
    r"|let\s+go\b|let\s+\w+\s+go\b|retrench\w*|redundanc\w+|terminat\w+|sack\w*|axe[sd]?"
    r"|downsiz\w+|rightsiz\w+|right-siz\w+",
    re.IGNORECASE,
)

_NUM_BAD_AFTER = re.compile(
    r"^\s*(?:%|percent|per\s?cent|million|billion|trillion|crore|lakh|mn\b|bn\b|m\b|b\b|k\s?(?:usd|dollars)"
    r"|years?|yrs?|y/o|days?|weeks?|months?|hours?|hrs?|minutes?|mins?|quarters?|points?|pts?"
    r"|shares?|dollars?|usd|inr|rs\b|euros?|eur\b|gbp|pounds?|acres?|sq\b|square|miles?|km\b"
    r"|tons?|tonnes?|units?|stores?|plants?|factories|offices?|locations?|branches|sites?|facilities"
    r"|customers?|users?|subscribers?|barrels?|vehicles?|cars?|trucks?|megawatts?|mw\b|gw\b"
    r"|st\b|nd\b|rd\b|th\b|am\b|pm\b)",
    re.IGNORECASE,
)

_MONTHS = ("january|february|march|april|may|june|july|august|september|october|november|december|"
           "jan|feb|mar|apr|jun|jul|aug|sep|sept|oct|nov|dec")
_NUM_MONTH_AFTER = re.compile(r"^\s*(?:" + _MONTHS + r")\b", re.IGNORECASE)
_NUM_BAD_BEFORE = re.compile(
    r"(?:[$\u20b9\u20ac\u00a3\u00a5#]|\b(?:us|rs|inr|usd|eur|gbp|fy|fy\s?'|q|no|no\.|top|page|pg|version|v|ver|"
    + _MONTHS + r")\.?)\s*$",
    re.IGNORECASE,
)
_EMP_AFTER = re.compile(
    r"^\s*(?:more\s+|additional\s+|full[\s-]?time\s+|corporate\s+|global\s+|white[\s-]?collar\s+|"
    r"salaried\s+|permanent\s+|contract\s+|its\s+|of\s+its\s+|current\s+)*"
    r"(?:employees?|workers?|jobs?|staff(?:ers)?|people|roles?|positions?|team\s+members|associates|"
    r"engineers|professionals|personnel|employees'|headcount|members\s+of\s+(?:staff|its))",
    re.IGNORECASE,
)

_NUM_RE = re.compile(
    r"(?<![\w$\u20b9\u20ac\u00a3.,])"
    r"(\d{1,3}(?:,\d{3})+|\d+(?:\.\d+)?)"
    r"(?:\s?(k|thousand)\b)?"
    r"(?![\w])",
    re.IGNORECASE,
)

_WORKFORCE_WORDS = re.compile(
    r"workforce|work\s+force|employees?|staff|headcount|jobs?|workers?|positions?|roles?|"
    r"personnel|manpower|team\b|people\b",
    re.IGNORECASE,
)
_PCT_RE = re.compile(r"(?<![\w.])(\d{1,2}(?:\.\d+)?)\s?(?:%|percent\b|per\s?cent\b)", re.IGNORECASE)

def split_paragraphs(text):
    raw = [p.strip() for p in re.split(r"\n+", text or "") if p.strip()]
    out = []
    for p in raw:
        if len(p) <= PARAGRAPH_CHUNK_CHARS * 1.5:
            out.append(p)
            continue
        sentences = re.split(r"(?<=[.!?])\s+", p)
        cur = ""
        for s in sentences:
            if cur and len(cur) + len(s) > PARAGRAPH_CHUNK_CHARS:
                out.append(cur.strip())
                cur = s
            else:
                cur = f"{cur} {s}" if cur else s
        if cur.strip():
            out.append(cur.strip())
    return out

def _other_company_named(para_l, self_clean):
    norm_p = _norm_name(para_l)
    for cl, _sw in ALL_COMPANIES_REGISTRY:
        if cl == self_clean or len(cl) < 4:
            continue
        if _norm_name(cl) in norm_p:
            return True
    return False

def _paragraph_belongs(para_l, head_l, comp_clean, sig_words):
    if company_mentioned(para_l, comp_clean, sig_words):
        return True
    if company_mentioned(head_l, comp_clean, sig_words) and not _other_company_named(para_l, comp_clean):
        return True
    return False

def _layoff_paragraphs(text, company_name):
    comp_clean = clean_name(company_name).lower()
    sig_words = significant_words(comp_clean)
    head_l = text[:400].lower()
    for para in split_paragraphs(text):
        if not LAYOFF_ANY.search(para):
            continue
        if _paragraph_belongs(para.lower(), head_l, comp_clean, sig_words):
            yield para

def extract_grounded_counts(text, company_name):
    text_l = text.lower()
    if "javascript" in text_l or "function(" in text_l or " var " in text_l or " def " in text_l:
        return []

    totals = Counter()
    first_seen = {}
    order = 0

    for para in _layoff_paragraphs(text, company_name):
        for m in _NUM_RE.finditer(para):
            raw, suffix = m.group(1), m.group(2)
            had_comma = "," in raw
            has_decimal = "." in raw

            try:
                val = float(raw.replace(",", ""))
            except ValueError:
                continue
            if suffix:
                val *= 1000
            elif has_decimal:
                continue
            val = int(round(val))
            if not (MIN_LAYOFF_NUMBER <= val <= MAX_LAYOFF_NUMBER):
                continue

            after = para[m.end(): m.end() + 40]
            before = para[max(0, m.start() - 15): m.start()]
            emp_after = bool(_EMP_AFTER.match(after))

            if _NUM_BAD_AFTER.match(after) and not emp_after:
                continue
            if _NUM_MONTH_AFTER.match(after):
                continue
            if _NUM_BAD_BEFORE.search(before):
                continue
            if not had_comma and not suffix and 1990 <= val <= 2035 and not emp_after:
                continue

            score = 1
            if emp_after:
                score += 3
            near_before = para[max(0, m.start() - 80): m.start()]
            near_after = para[m.end(): m.end() + 80]
            if LAYOFF_ANY.search(near_before):
                score += 2
            if LAYOFF_ANY.search(near_after):
                score += 1

            totals[val] += score
            if val not in first_seen:
                first_seen[val] = order
            order += 1

    candidates = {v: s for v, s in totals.items() if s >= NUMBER_MIN_SCORE}
    if not candidates:
        return []

    best = max(candidates, key=lambda v: (candidates[v], -first_seen[v]))
    return [best]

def extract_grounded_percentage(text, company_name):
    valid = []
    for para in _layoff_paragraphs(text, company_name):
        for m in _PCT_RE.finditer(para):
            try:
                pct = float(m.group(1))
            except ValueError:
                continue
            if not (0 < pct <= 100):
                continue
            near_before = para[max(0, m.start() - 60): m.start()]
            near_after = para[m.end(): m.end() + 60]
            verb_before = bool(LAYOFF_ANY.search(para[max(0, m.start() - 40): m.start()]))
            workforce_near = bool(_WORKFORCE_WORDS.search(near_before) or _WORKFORCE_WORDS.search(near_after))
            if verb_before or workforce_near:
                valid.append(pct)

    if not valid:
        return None
    return Counter(valid).most_common(1)[0][0]

# ----------------------- LOCATION EXTRACTION -----------------------
_LAYOFF_VERB_SEARCH = re.compile(LAYOFF_VERB, re.IGNORECASE)

LOCATION_PATTERN = re.compile(
    r"\b(?:in|at|across|within|near)\s+"
    r"((?:the\s+)?[A-Z][A-Za-z.\-]+(?:\s+(?:of|and)\s+[A-Z][A-Za-z.\-]+|\s+[A-Z][A-Za-z.\-]+){0,3})"
)

MONTH_NAMES = {
    "january", "february", "march", "april", "may", "june", "july",
    "august", "september", "october", "november", "december",
}
LOCATION_STOPWORDS = {
    "the", "this", "that", "order", "response", "addition", "favor", "light",
    "terms", "its", "a", "an", "some", "many", "recent", "new", "first",
    "second", "third", "upcoming", "coming", "his", "her",
    "their", "our", "your", "which", "these", "those", "wake",
}

def _extract_location_fallback(text, company_name):
    comp_clean = clean_name(company_name).lower()
    sig_words = significant_words(comp_clean)
    text_l = text.lower()

    candidates = []
    for m in LOCATION_PATTERN.finditer(text):
        loc_text = m.group(1).strip().rstrip(",.")
        if not loc_text:
            continue
        first_word = loc_text.split()[0].lower().lstrip("the ").strip()
        if not first_word:
            continue
        if first_word in MONTH_NAMES or first_word in LOCATION_STOPWORDS:
            continue

        kw_lo = max(0, m.start() - 150)
        kw_hi = min(len(text), m.end() + 150)
        kw_ctx = text_l[kw_lo:kw_hi]
        if not _LAYOFF_VERB_SEARCH.search(kw_ctx):
            continue

        if not company_owns_match(text_l, m.start(), m.end(), comp_clean, sig_words,
                                  window=200, fwd=60):
            continue

        candidates.append(loc_text)

    if not candidates:
        return None

    return Counter(candidates).most_common(1)[0][0]

SPACY_TEXT_LIMIT = 3000

def extract_grounded_location(text, company_name):
    if _NLP is None:
        return _extract_location_fallback(text, company_name)

    comp_clean = clean_name(company_name).lower()
    sig_words = significant_words(comp_clean)

    clipped = text[:SPACY_TEXT_LIMIT]
    text_l = clipped.lower()

    doc = _NLP(clipped)
    candidates = []

    for ent in doc.ents:
        if ent.label_ not in ("GPE", "LOC"):
            continue

        loc_text = ent.text.strip()
        first_word = loc_text.split()[0].lower() if loc_text else ""
        if not first_word or first_word in MONTH_NAMES:
            continue

        kw_lo = max(0, ent.start_char - 150)
        kw_hi = min(len(clipped), ent.end_char + 150)
        kw_ctx = text_l[kw_lo:kw_hi]
        if not _LAYOFF_VERB_SEARCH.search(kw_ctx):
            continue

        if not company_owns_match(text_l, ent.start_char, ent.end_char, comp_clean, sig_words,
                                  window=200, fwd=60):
            continue

        candidates.append(loc_text)

    if not candidates:
        return None

    return Counter(candidates).most_common(1)[0][0]

EXPLICIT_REASON_PATTERN = re.compile(
    r"\b(?:due to|because of|citing|blamed|blames|attribut\w*\s+(?:this|it|the\s+\w+)?\s*to|"
    r"driven by|as a result of|in response to|amid)\b",
    re.IGNORECASE,
)
EXPLICIT_STRATEGY_PATTERN = re.compile(
    r"\b(?:plans?\s+to|planning\s+to|will\s+focus\s+on|going\s+forward|moving\s+forward|"
    r"aims?\s+to|aiming\s+to|intends?\s+to|strategy\s+is\s+to|will\s+prioriti[sz]e|"
    r"shifting\s+(?:its\s+)?focus\s+to|looking\s+ahead|expects?\s+to|"
    r"the\s+company\s+(?:said|says)\s+it\s+will|seeks?\s+to|looks?\s+to|looking\s+to|"
    r"committed\s+to|pledged?\s+to|reinvest\w*|redeploy\w*|"
    r"as\s+part\s+of\s+(?:a|its|the|our)\s+(?:strategy|plan|transformation|turnaround|restructuring)|"
    r"turnaround|roadmap)\b",
    re.IGNORECASE,
)

def extract_explicit_statement(text, pattern):
    sentences = re.split(r'(?<=[.!?])\s+', text)
    for s in sentences:
        if pattern.search(s):
            return s.strip()
    return None

# ----------------------- REASON CLASSIFICATION -----------------------
_REASON_RULE_SOURCES = [
    ("Shutdown / bankruptcy", r"""
        bankrupt\w* | chapter\s+1[15]\b | insolven\w+ | liquidat\w+ | receivership
      | shut(?:s|ting)?\s+down | shutter\w* | ceas\w*\s+(?:operations|trading|production)
      | wind(?:s|ing)?[\s-]+down | go(?:ing)?\s+out\s+of\s+business
      | (?:plant|factory|store|office|site|facility|branch|unit|division)\s+clos(?:ure|ing|ed|es)
      | clos(?:e|es|ed|ing|ure\s+of)\s+(?:down\s+)?(?:its\s+|the\s+|all\s+)?(?:\w+\s+)?
        (?:plants?|factor(?:y|ies)|stores?|offices?|sites?|facilit(?:y|ies)|branches|operations?)
    """),
    ("Merger / acquisition", r"""
        merger | \bmerg(?:e|ed|es|ing)\b | acqui(?:re|red|res|ring|sition|sitions)\b
      | takeovers? | take-overs? | buy[\s-]?out | post[\s-](?:merger|acquisition)
      | (?:following|after)\s+(?:the|its|a)\s+(?:merger|acquisition|takeover)
      | integrat(?:e|ed|ing|ion)\s+(?:of\s+)?(?:the\s+)?(?:two|acquired|merged|combined|business|operations|teams|companies)
      | duplicate\s+(?:roles|functions|positions) | overlapping\s+(?:roles|functions|operations|positions)
      | synerg\w+ | combined\s+(?:company|entity|business) | spin[\s-]?off | spun\s+off | carve[\s-]?out
    """),
    ("AI / automation", r"""
        \bai\b | \ba\.i\. | artificial\s+intelligence | generative\s+ai | \bgen\s?ai\b | \bllms?\b
      | machine\s+learning | automat\w+ | \brobot(?:ic)?s?\b | \bagentic\b | chatbots?
      | technological\s+shift | tech\s+shift
    """),
    ("Over-hiring correction", r"""
        over[\s-]?hir\w* | over[\s-]?staff\w* | over[\s-]?expan\w* | over[\s-]?capacity
      | excess\s+(?:capacity|staff|headcount|hiring|employees) | bloated
      | pandemic[\s-](?:era|boom|time|driven|fuelled|fueled) | post[\s-]pandemic
      | hiring\s+(?:spree|frenzy|binge|boom|surge|splurge)
      | hired\s+too\s+(?:many|aggressively|quickly|fast) | grew\s+too\s+(?:fast|quickly|large)
      | headcount\s+(?:bloat|growth|ballooned) | (?:hiring|workforce|headcount)\s+correction
      | course[\s-]correct\w*
    """),
    ("Funding issues", r"""
        funding\s+(?:crunch|cuts?|shortfall|gap|dried|drought|winter|issues|woes|constraints|pullback)
      | lack\s+of\s+funding | (?:ran|running|run)\s+out\s+of\s+(?:cash|money|funding)
      | runway | burn(?:ing)?\s+(?:rate|cash) | cash\s+burn | fundrais\w+
      | (?:failed|unable)\s+to\s+(?:raise|secure) | (?:down|bridge)\s+round
      | capital\s+(?:crunch|constraints) | investor\s+(?:pressure|activism|demands)
      | activist\s+investor | pressure\s+from\s+investors | (?:loss\s+of|lost|withdrawn)\s+(?:federal\s+)?funding
      | budget\s+(?:cuts?|shortfall|constraints) | grant\s+(?:cuts?|terminations?)
    """),
    ("Financial difficulty", r"""
        (?:net|operating|quarterly|annual|widening|mounting|heavy|big|significant|steep)\s+loss(?:es)?
      | losses\s+(?:widen\w*|mount\w*) | loss[\s-]making | unprofitable | in\s+the\s+red
      | (?:reported|posted|booked|recorded)\s+(?:a\s+)?loss(?:es)?
      | revenue\s+(?:drop|decline|fall|shortfall|miss|slump)\w*
      | (?:declining|falling|lower|weak(?:er)?|slumping|sluggish|disappointing)\s+(?:revenue|sales|demand|earnings|results|profits?)
      | (?:sales|revenue|profits?|earnings|demand)\s+(?:declin\w+|dropp\w+|fell|fall(?:s|ing)?|slump\w*|slid\w*|plung\w+)
      | slowdown | slowing\s+(?:growth|demand|sales) | growth\s+(?:slowed|slowing|stall\w*)
      | profit\s+(?:warning|decline|drop|fall|pressure) | earnings\s+(?:miss|decline|drop|pressure)
      | missed\s+(?:earnings|targets|estimates|expectations)
      | cash[\s-]?flow | cash\s+crunch | liquidity
      | financial\s+(?:difficult\w+|pressure|strain|trouble\w*|challenges?|woes|distress|performance)
      | debt\s+(?:burden|load|pile|pressure) | heavy\s+debt | going\s+concern | downgrad\w+
    """),
    ("Economic conditions", r"""
        macro[\s-]?econom\w* | econom(?:y|ies|ic|ics)\b | recession\w* | inflation\w* | tariffs?
      | trade\s+(?:war|tensions?|barriers?|polic(?:y|ies))
      | uncertain\w* | headwinds? | downturn
      | market\s+(?:conditions|volatility|slump|weakness|uncertainty)
      | interest\s+rates? | rate\s+hikes? | higher\s+rates | volatil\w+ | geopolitic\w+
      | supply[\s-]chain | consumer\s+(?:spending|demand|confidence|sentiment) | cost\s+of\s+living
    """),
    ("Cost cutting", r"""
        cost[\s-]?(?:cutting|saving\w*|reduction|control|containment|optimi[sz]ation|rationali[sz]ation)
      | (?:reduce|cut|lower|trim|rein\s+in|curb|control|slash)\w*\s+
        (?:its\s+|our\s+|operating\s+|overhead\s+|labou?r\s+|staff\s+|personnel\s+)*
        (?:costs?|expenses|spending|overheads?)
      | \bopex\b | operating\s+expenses | overheads? | efficien\w+ | \bmargins?\b | profitabilit\w+
      | \bleaner\b | lean\s+(?:structure|organi[sz]ation|operations?|team)
      | belt[\s-]?tighten\w* | austerity | fiscal\s+discipline | cost\s+base
      | (?:annual|expected|projected|targeted)\s+savings
      | save\s+(?:about\s+|around\s+|up\s+to\s+)?(?:us)?[$₹€£]?\s*[\d.,]+\s*(?:million|billion|crore|lakh|m|bn)\b
    """),
    ("Restructuring", r"""
        restructur\w* | reorgani[sz]\w* | \bre-?org\b | realign\w* | streamlin\w* | flatten\w*
      | delayer\w* | (?:management|organi[sz]ational)\s+layers | simplif\w+ | reshap\w+
      | overhaul\w* | operating\s+model | right[\s-]?siz\w+
    """),
    ("Strategic shift", r"""
        pivot\w* | re-?focus\w*
      | strategic\s+(?:shift|priorit\w+|review|realignment|direction|reset|repositioning|initiatives?|decision)
      | new\s+direction | priorit(?:y|ies|i[sz]\w*) | core\s+(?:business|operations?|strategy|markets?|areas?)
      | non-?core | divest\w*
      | exit(?:ing|s)?\s+(?:the\s+)?(?:\w+\s+){0,2}(?:business|market|segment|sector)
      | portfolio\s+(?:review|optimi[sz]ation|rationali[sz]ation|pruning) | reallocat\w+
      | shift(?:ing)?\s+(?:its\s+|our\s+)?(?:focus|strategy|resources|investments?|priorities)
      | double\s+down | digital\s+transformation
    """),
]
REASON_RULES = [(label, re.compile(src, re.I | re.X)) for label, src in _REASON_RULE_SOURCES]
_REASON_PRIORITY = {label: i for i, (label, _) in enumerate(REASON_RULES)}

def classify_reason_text(text, explicit_weight=3):
    scores, best = Counter(), {}
    for s in re.split(r'(?<=[.!?])\s+', text or ""):
        hits = {}
        for label, pat in REASON_RULES:
            n = len(pat.findall(s))
            if n:
                hits[label] = min(n, 2)
        if not hits:
            continue
        w = explicit_weight if EXPLICIT_REASON_PATTERN.search(s) else 1
        for label, n in hits.items():
            scores[label] += n * w
            if n * w > best.get(label, (0, ""))[0]:
                best[label] = (n * w, s.strip())
    if not scores:
        return "Not Specified", None
    label = max(scores, key=lambda l: (scores[l], -_REASON_PRIORITY[l]))
    return label, best[label][1][:300]

REASON_CONTEXT_RADIUS = 400
LAYOFF_ANCHOR = re.compile(LAYOFF_TITLE_HINT.pattern + r"|retrench\w*|redundanc\w+", re.IGNORECASE)

def _reason_scope(text, company_name):
    comp_clean = clean_name(company_name).lower()
    sig = significant_words(comp_clean)
    spans = []
    for m in LAYOFF_ANCHOR.finditer(text):
        lo = max(0, m.start() - REASON_CONTEXT_RADIUS)
        hi = min(len(text), m.end() + REASON_CONTEXT_RADIUS)
        if not company_mentioned(text[lo:hi].lower(), comp_clean, sig):
            continue
        if spans and lo <= spans[-1][1]:
            spans[-1][1] = max(spans[-1][1], hi)
        else:
            spans.append([lo, hi])
    return ". ".join(text[lo:hi] for lo, hi in spans)

def extract_reason(text, company_name=None):
    scope = _reason_scope(text, company_name) if company_name else text[:6000]
    label, snippet = classify_reason_text(scope)
    if label == "Not Specified":
        explicit = extract_explicit_statement(scope, EXPLICIT_REASON_PATTERN)
        if explicit:
            return "Other", explicit[:300]
    return label, snippet

# ----------------------- FUTURE STRATEGY CLASSIFICATION -----------------------
_STRATEGY_RULE_SOURCES = [
    ("Wind-down / exit", r"""
        wind(?:s|ing)?[\s-]+down | shut(?:s|ting)?\s+down | cease\w*\s+(?:operations|trading|production)
      | exit(?:s|ing)?\s+(?:the\s+)?(?:\w+\s+){0,2}(?:market|business|segment|sector|country|region)
      | pull(?:s|ing)?\s+out\s+of | withdraw\w*\s+from | seek\w*\s+(?:a\s+)?buyers?
      | sell(?:s|ing)?\s+(?:off\s+)?(?:the\s+|its\s+)?(?:company|business|assets|operations)
      | bankrupt\w* | liquidat\w+
      | clos(?:e|es|ing)\s+(?:down\s+)?(?:its\s+|the\s+|all\s+)?(?:\w+\s+)?
        (?:plants?|factor(?:y|ies)|stores?|offices?|sites?|facilit(?:y|ies)|branches)
    """),
    ("Pivot to AI / automation", r"""
        \bai\b | \ba\.i\. | artificial\s+intelligence | generative\s+ai | \bgen\s?ai\b | \bllms?\b
      | machine\s+learning | automat\w+ | \bagentic\b | \brobot(?:ic)?s?\b | chatbots?
    """),
    ("Growth investment", r"""
        invest\w*\s+(?:more\s+|heavily\s+|further\s+|aggressively\s+)?(?:in|into) | reinvest\w* | redeploy\w*
      | redirect\w* | reallocat\w+ | (?:continue|resume|plans?\s+to|will|to)\s+hir\w+
      | hir(?:e|ing)\s+(?:in|for)\s+(?:key|priority|growth|strategic)
      | expan(?:d|ds|ding|sion)\w* | accelerat\w+ | scal(?:e|ing)\s+up
      | \br&d\b | research\s+and\s+development
      | new\s+(?:markets?|products?|offerings?|business\s+lines?) | launch\w*
      | (?:drive|fuel|support|sustain\w*|return\s+to|renew\w*)\s+growth
      | growth\s+(?:areas?|initiatives?|opportunit\w+|strategy|engines?|markets?|priorit\w+)
    """),
    ("Core business focus", r"""
        core\s+(?:business\w*|operations?|products?|strengths?|markets?|areas?|competenc\w+|offerings?|segments?)
      | non-?core | divest\w* | refocus\w* | re-focus\w* | sharpen\w*\s+(?:its\s+|our\s+)?focus
      | focus\w*\s+on\s+(?:its\s+|our\s+|the\s+)?(?:most\s+|key\s+|primary\s+|profitable\s+|priority\s+|strategic\s+)
        (?:\w+\s+)?(?:business\w*|products?|segments?|markets?|areas?|customers?|priorit\w+)
      | portfolio\s+(?:review|simplif\w+|optimi[sz]ation|rationali[sz]ation|pruning)
      | prun\w+\s+(?:its\s+)?portfolio | spin[\s-]?off | carve[\s-]?out
    """),
    ("Operational Reorganization", r"""
        restructur\w* | reorgani[sz]\w* | \bre-?org\b | realign\w* | flatten\w* | delayer\w*
      | simplif\w+ | streamlin\w* | centrali[sz]\w* | decentrali[sz]\w* | \bagile\b
      | operating\s+model | (?:management|organi[sz]ational)\s+layers
      | consolidat\w+\s+(?:its\s+|our\s+|the\s+)?(?:operations|teams|offices|functions|sites|facilities)
      | shared\s+services | (?:near|off)shor\w+ | outsourc\w+ | cross-?functional | reshap\w+ | overhaul\w*
    """),
    ("Cost Reduction / Margin Focus", r"""
        cost[\s-]?(?:cutting|saving\w*|reduction|control|containment|optimi[sz]ation|discipline|efficien\w+)
      | (?:reduce|cut|lower|trim|rein\s+in|curb|control|slash)\w*\s+
        (?:its\s+|our\s+|operating\s+|overhead\s+)*(?:costs?|expenses|spending|overheads?)
      | \bmargins?\b | profitabilit\w+ | \bprofitable\b | break[\s-]?even
      | path\s+to\s+profit\w* | return\s+to\s+profit\w* | \bleaner\b
      | lean\s+(?:structure|organi[sz]ation|operations?|team) | fiscal\s+discipline
      | financial\s+(?:discipline|health|stability) | (?:annual|expected|projected|targeted)\s+savings
      | \bsavings\b | free\s+cash\s+flow | efficien\w+ | belt[\s-]?tighten\w*
    """),
]
STRATEGY_RULES = [(label, re.compile(src, re.I | re.X)) for label, src in _STRATEGY_RULE_SOURCES]
_STRATEGY_PRIORITY = {label: i for i, (label, _) in enumerate(STRATEGY_RULES)}

_STRATEGY_ELIGIBLE = re.compile(r"""
    \b(?:
        will | would
      | to\s+(?:focus|invest|reinvest|redirect|redeploy|shift|pivot|double|prioriti[sz]e|accelerate|expand|
                build|become|achieve|return|restore|streamline|simplif|concentrate|channel|direct)\w*
      | (?:focus(?:ing|es|ed)?|concentrat\w+)\s+on
      | in\s+order\s+to | aimed\s+at | designed\s+to
      | part\s+of\s+(?:a|its|the|our)\s+(?:plan|strategy|effort|push|drive|shift|transformation|turnaround)
    )\b""", re.I | re.X)

STRATEGY_BACK = 300
STRATEGY_FWD = 900

@lru_cache(maxsize=None)
def _norm_name(name):
    return " " + re.sub(r"[^a-z0-9]+", " ", name.lower()).strip() + " "

def _about_other_company(sentence, self_clean, self_sig):
    if company_mentioned(sentence.lower(), self_clean, self_sig):
        return False
    norm_s = _norm_name(sentence)
    for cl, _sw in ALL_COMPANIES_REGISTRY:
        if cl == self_clean or len(cl) < 4:
            continue
        if _norm_name(cl) in norm_s:
            return True
    return False

def _strategy_sentences(text, company_name):
    comp_clean = clean_name(company_name).lower()
    sig = significant_words(comp_clean)
    spans = []
    for m in LAYOFF_ANCHOR.finditer(text):
        lo = max(0, m.start() - STRATEGY_BACK)
        hi = min(len(text), m.end() + STRATEGY_FWD)
        if not company_mentioned(text[lo:hi].lower(), comp_clean, sig):
            continue
        if spans and lo <= spans[-1][1]:
            spans[-1][1] = max(spans[-1][1], hi)
        else:
            spans.append([lo, hi])
    scope = ". ".join(text[lo:hi] for lo, hi in spans)
    sentences = re.split(r'(?<=[.!?])\s+', scope)
    return [s for s in sentences if s.strip() and not _about_other_company(s, comp_clean, sig)]

def _score_strategy(sentences, require_future=True):
    scores, best, strong_seen = Counter(), {}, None
    for s in sentences:
        strong = bool(EXPLICIT_STRATEGY_PATTERN.search(s))
        if require_future and not (strong or _STRATEGY_ELIGIBLE.search(s)):
            continue
        if strong and strong_seen is None:
            strong_seen = s.strip()
        w = 3 if strong else 1
        for label, pat in STRATEGY_RULES:
            if pat.search(s):
                scores[label] += w
                if w > best.get(label, (0, ""))[0]:
                    best[label] = (w, s.strip())
    if not scores:
        return "Not Specified", None, strong_seen
    label = max(scores, key=lambda l: (scores[l], -_STRATEGY_PRIORITY[l]))
    return label, best[label][1][:300], strong_seen

def classify_strategy_text(text, require_future=True):
    label, snippet, _ = _score_strategy(re.split(r'(?<=[.!?])\s+', text or ""), require_future)
    return label, snippet

def extract_future_strategy(text, company_name=None):
    if company_name:
        sentences = _strategy_sentences(text, company_name)
    else:
        sentences = re.split(r'(?<=[.!?])\s+', text[:6000])
    label, snippet, strong = _score_strategy(sentences)
    if label == "Not Specified" and strong:
        return "Other", strong[:300]
    return label, snippet

# ----------------------- ANTI-BLOCKING INFRASTRUCTURE -----------------------
class RateLimiter:
    def __init__(self, rate_per_minute):
        self.interval = 60.0 / rate_per_minute
        self._lock = asyncio.Lock()
        self._next_time = 0.0

    async def acquire(self):
        async with self._lock:
            loop = asyncio.get_event_loop()
            now = loop.time()
            wait = self._next_time - now
            if wait > 0:
                await asyncio.sleep(wait)
                now = loop.time()
            self._next_time = max(now, self._next_time) + self.interval

class CircuitBreaker:
    def __init__(self, threshold, cooldown_seconds):
        self.threshold = threshold
        self.cooldown = cooldown_seconds
        self._lock = asyncio.Lock()
        self._consecutive = 0

    async def record_result(self, blocked):
        trip = False
        async with self._lock:
            if blocked:
                self._consecutive += 1
                trip = self._consecutive >= self.threshold
            else:
                self._consecutive = 0
        if trip:
            print(f"\n[circuit breaker] {self.threshold} consecutive blocks detected - "
                  f"pausing the whole run for {self.cooldown}s to cool down...\n")
            await asyncio.sleep(self.cooldown)
            async with self._lock:
                self._consecutive = 0

RSS_LIMITER = RateLimiter(RSS_REQUESTS_PER_MINUTE)
DECODER_LIMITER = RateLimiter(DECODER_REQUESTS_PER_MINUTE)
CIRCUIT_BREAKER = CircuitBreaker(BLOCK_STREAK_THRESHOLD, CIRCUIT_BREAKER_COOLDOWN)

BLOCK_SIGNATURES = [
    "unusual traffic", "automated queries", "captcha", "/sorry/",
    "consent.google.com", "detected unusual", "verify you are a human",
    "our systems have detected", "unusual traffic from your computer",
    "automated requests", "recaptcha", "are you a robot", "blocked",
    "rate limit", "too many requests",
]

def looks_blocked(status_code, text_sample):
    if status_code in (403, 429, 503):
        return True
    low = (text_sample or "")[:600].lower()
    return any(sig in low for sig in BLOCK_SIGNATURES)

RSS_EMPTY_STREAK_WINDOW = deque(maxlen=300)

def record_rss_outcome(had_items):
    RSS_EMPTY_STREAK_WINDOW.append(not had_items)

def rss_empty_rate():
    if not RSS_EMPTY_STREAK_WINDOW:
        return 0.0
    return sum(RSS_EMPTY_STREAK_WINDOW) / len(RSS_EMPTY_STREAK_WINDOW)

RSS_EMPTY_RATE_ALERT_THRESHOLD = 1.01

RSS_DEBUG_SAMPLES = deque(maxlen=15)

def _save_rss_debug_sample(query, status_code, text, reason):
    RSS_DEBUG_SAMPLES.append({
        "time": time.strftime("%H:%M:%S"),
        "query": query,
        "status": status_code,
        "reason": reason,
        "snippet": (text or "")[:400].replace("\n", " "),
    })

# --- RESILIENT HTTP CLIENT SETUP (FIXES TIMEOUTS & SOCKET PRESSURE) ---
limits = httpx.Limits(
    max_keepalive_connections=20,
    max_connections=50,           # Expanded connection pool for async threads
    keepalive_expiry=10.0
)
timeout_config = httpx.Timeout(15.0, connect=10.0, read=15.0, write=10.0)
transport = httpx.AsyncHTTPTransport(retries=2)  # Automatically retries dropped TCP connections instantly

async def get_proxied_clients(limits):
    if not PROXIES:
        return [httpx.AsyncClient(transport=transport, limits=limits, timeout=timeout_config)]
    return [httpx.AsyncClient(proxy=p, transport=transport, limits=limits, timeout=timeout_config) for p in PROXIES]

class ClientPool:
    def __init__(self, clients):
        self.clients = clients
        self._i = 0
        self._lock = asyncio.Lock()

    async def next(self):
        async with self._lock:
            c = self.clients[self._i % len(self.clients)]
            self._i += 1
            return c

    async def aclose(self):
        for c in self.clients:
            await c.aclose()

# ----------------------- LIVE STATUS DASHBOARD -----------------------
try:
    from IPython.display import display, HTML
    def _in_notebook():
        try:
            from IPython import get_ipython
            shell = get_ipython()
            return shell is not None and shell.__class__.__name__ == "ZMQInteractiveShell"
        except Exception:
            return False
except ImportError:
    display = HTML = None
    def _in_notebook():
        return False

STATUS_STATE = {
    "active": {},
    "recent": deque(maxlen=14),
    "counts": {"requests": 0, "ok": 0, "blocked": 0, "errors": 0},
}
STATUS_LOCK = asyncio.Lock()

RUN_INFO = {
    "total_companies": 0,
    "to_process": 0,
    "skipped_resumed": 0,
    "resume_note": None,
    "settings_line": "",
    "checkpoint_every": None,
    "companies_done": 0,
}

async def status_mark_active(company, stage):
    async with STATUS_LOCK:
        STATUS_STATE["active"][company] = stage

async def status_clear_active(company):
    async with STATUS_LOCK:
        STATUS_STATE["active"].pop(company, None)

async def status_log(company, host, status_code, tag):
    async with STATUS_LOCK:
        STATUS_STATE["recent"].appendleft({
            "time": time.strftime("%H:%M:%S"),
            "company": company or "-",
            "host": host or "-",
            "code": status_code if status_code is not None else "-",
            "tag": tag,
        })
        c = STATUS_STATE["counts"]
        c["requests"] += 1
        if tag.startswith("BLOCKED"):
            c["blocked"] += 1
        elif tag.startswith("ERROR"):
            c["errors"] += 1
        else:
            c["ok"] += 1

def _status_tag_for(status_code, text_sample=None):
    if status_code is None:
        return "ERROR"
    if looks_blocked(status_code, text_sample or ""):
        return "BLOCKED"
    if 200 <= status_code < 400:
        return "OK"
    return "ERROR"

_TAG_COLOR = {"OK": "seagreen", "BLOCKED": "crimson", "ERROR": "darkorange"}

def _tag_color(tag):
    for prefix, color in _TAG_COLOR.items():
        if tag.startswith(prefix):
            return color
    return "gray"

def _render_status_html():
    active = dict(STATUS_STATE["active"])
    recent = list(STATUS_STATE["recent"])
    counts = STATUS_STATE["counts"]

    active_rows = "".join(
        f"<tr><td>{c}</td><td>{s}</td></tr>" for c, s in active.items()
    ) or "<tr><td colspan='2'><i>idle</i></td></tr>"

    recent_rows = "".join(
        f"<tr><td>{e['time']}</td><td>{e['company']}</td><td>{e['host']}</td>"
        f"<td>{e['code']}</td>"
        f"<td style='color:{_tag_color(e['tag'])};font-weight:bold'>{e['tag']}</td></tr>"
        for e in recent
    ) or "<tr><td colspan='5'><i>no requests yet</i></td></tr>"

    ri = RUN_INFO
    resume_line = f"<div style='color:#a66'>{ri['resume_note']}</div>" if ri["resume_note"] else ""
    skip_line = (f" &nbsp;|&nbsp; skipped (already processed): {ri['skipped_resumed']}"
                 if ri["skipped_resumed"] else "")

    return f"""
    <div style="font-family:monospace;border:1px solid #888;border-radius:6px;
                padding:10px;max-width:780px;font-size:13px">
      <b>Scraper status</b> &nbsp; — &nbsp;
      {ri['companies_done']}/{ri['to_process']} companies this run
      (of {ri['total_companies']} total){skip_line}
      {resume_line}
      <div style="color:#555;font-size:12px">{ri['settings_line']}</div>
      <hr style="margin:6px 0">
      requests: {counts['requests']} &nbsp;
      <span style="color:seagreen">ok: {counts['ok']}</span> &nbsp;
      <span style="color:crimson">blocked: {counts['blocked']}</span> &nbsp;
      <span style="color:darkorange">errors: {counts['errors']}</span> &nbsp;
      circuit-breaker streak: {CIRCUIT_BREAKER._consecutive}/{CIRCUIT_BREAKER.threshold} &nbsp;
      <span style="color:{'crimson' if rss_empty_rate() >= RSS_EMPTY_RATE_ALERT_THRESHOLD else 'gray'}">
        RSS empty-rate (last {len(RSS_EMPTY_STREAK_WINDOW)}): {rss_empty_rate():.0%}
      </span>
      <hr style="margin:6px 0">
      <b>Currently active ({len(active)})</b>
      <table style="width:100%">{active_rows}</table>
      <b>Recent requests</b>
      <table style="width:100%">
        <tr><th align="left">time</th><th align="left">company</th><th align="left">host</th>
            <th align="left">code</th><th align="left">status</th></tr>
        {recent_rows}
      </table>
    </div>
    """

def _render_status_text():
    active = dict(STATUS_STATE["active"])
    counts = STATUS_STATE["counts"]
    active_str = ", ".join(f"{c} ({s})" for c, s in active.items()) or "idle"
    ri = RUN_INFO
    header = (f"[status] {ri['companies_done']}/{ri['to_process']} companies "
              f"(of {ri['total_companies']} total)"
              + (f", skipped {ri['skipped_resumed']}" if ri["skipped_resumed"] else ""))
    if ri["resume_note"]:
        header += f" | {ri['resume_note']}"
    return (f"{header}\n"
            f"  {ri['settings_line']}\n"
            f"  active: {active_str} | requests={counts['requests']} "
            f"ok={counts['ok']} blocked={counts['blocked']} errors={counts['errors']} "
            f"| circuit={CIRCUIT_BREAKER._consecutive}/{CIRCUIT_BREAKER.threshold} "
            f"| RSS empty-rate={rss_empty_rate():.0%} (last {len(RSS_EMPTY_STREAK_WINDOW)})")

async def status_dashboard_loop(interval=1.5):
    use_html = _in_notebook() and display is not None and HTML is not None
    handle = None
    if use_html:
        try:
            handle = display(HTML(_render_status_html()), display_id=True)
        except Exception:
            use_html = False

    while True:
        await asyncio.sleep(interval)
        try:
            if use_html and handle is not None:
                handle.update(HTML(_render_status_html()))
            elif not use_html:
                tqdm_asyncio.write(_render_status_text())
        except Exception:
            pass

# ----------------------- SEARCH (Google News RSS, async) -----------------------
async def fetch_rss(client_pool, query, company=None):
    """Return (items, outcome).

    outcome is RSS_OK, RSS_EMPTY, RSS_BLOCKED, or RSS_ERROR.
    A clean response with zero <item> entries is RSS_EMPTY.
    Blocks, timeouts, and transport failures return no items AND a non-empty
    outcome so callers can retry instead of saving "Not Found".
    """
    params = {"q": query, **GNEWS_PARAMS}
    outcome = RSS_ERROR

    for attempt in range(RSS_MAX_RETRIES):
        await RSS_LIMITER.acquire()
        client = await client_pool.next()
        status_code = None
        try:
            r = await client.get(
                GNEWS_URL, params=params,
                headers=random_headers(accept="application/rss+xml, application/xml;q=0.9, */*;q=0.8"),
                follow_redirects=True,
            )
            status_code = r.status_code
            if looks_blocked(r.status_code, r.text):
                outcome = RSS_BLOCKED
                await CIRCUIT_BREAKER.record_result(blocked=True)
                await status_log(company, "news.google.com", status_code, "BLOCKED")
                _save_rss_debug_sample(query, status_code, r.text, "block signature or HTTP status")
                if attempt < RSS_MAX_RETRIES - 1:
                    backoff = min(RSS_BACKOFF_CAP, RSS_BACKOFF_BASE * (2 ** attempt)) + random.uniform(0, 2)
                    await asyncio.sleep(backoff)
                    continue
                return [], RSS_BLOCKED

            r.raise_for_status()
            root = ET.fromstring(r.content)
            items = [
                {"title": it.findtext("title") or "", "link": it.findtext("link") or ""}
                for it in root.iter("item")
            ]
            record_rss_outcome(had_items=bool(items))

            if not items:
                _save_rss_debug_sample(query, status_code, r.text, "zero <item> entries")
                if attempt < RSS_MAX_RETRIES - 1:
                    await status_log(company, "news.google.com", status_code, "OK (empty, retrying)")
                    await asyncio.sleep(min(RSS_BACKOFF_CAP, RSS_BACKOFF_BASE * (attempt + 1)) + random.uniform(0, 2))
                    continue

                # A long streak of empty RSS bodies is how Google soft-blocks.
                # Do not freeze those companies as "Not Found".
                empty_rate = rss_empty_rate()
                soft_blocked = (
                    empty_rate >= RSS_EMPTY_RATE_ALERT_THRESHOLD
                    and len(RSS_EMPTY_STREAK_WINDOW) >= 10
                )
                if soft_blocked:
                    outcome = RSS_BLOCKED
                    await CIRCUIT_BREAKER.record_result(blocked=True)
                    await status_log(company, "news.google.com", status_code,
                                     f"BLOCKED (empty-rate {empty_rate:.0%})")
                    return [], RSS_BLOCKED

                await CIRCUIT_BREAKER.record_result(blocked=False)
                await status_log(company, "news.google.com", status_code, "OK (empty)")
                return [], RSS_EMPTY

            empty_rate = rss_empty_rate()
            if empty_rate >= RSS_EMPTY_RATE_ALERT_THRESHOLD and len(RSS_EMPTY_STREAK_WINDOW) >= 10:
                await CIRCUIT_BREAKER.record_result(blocked=True)
                await status_log(company, "news.google.com", status_code,
                                 f"BLOCKED (empty-rate {empty_rate:.0%})")
            else:
                await CIRCUIT_BREAKER.record_result(blocked=False)
                await status_log(company, "news.google.com", status_code, "OK")

            return items, RSS_OK
        except (httpx.TransportError, httpx.TimeoutException, httpx.NetworkError):
            outcome = RSS_ERROR
            await status_log(company, "news.google.com", None, "ERROR (Socket/Timeout)")
            backoff = min(RSS_BACKOFF_CAP, RSS_BACKOFF_BASE * (2 ** attempt)) + random.uniform(0, 1)
            await asyncio.sleep(backoff)
        except Exception:
            outcome = RSS_BLOCKED if status_code in (403, 429, 503) else RSS_ERROR
            await status_log(
                company, "news.google.com", status_code,
                "BLOCKED" if outcome == RSS_BLOCKED else "ERROR",
            )
            backoff = min(RSS_BACKOFF_CAP, RSS_BACKOFF_BASE * (2 ** attempt)) + random.uniform(0, 2)
            await asyncio.sleep(backoff)

    return [], outcome

def resolve_url(link, proxy=None):
    if "news.google.com" not in link:
        return link
    if gnewsdecoder:
        try:
            # gnewsdecoder supports proxy= if you add PROXIES later
            kwargs = {"interval": 0.5}
            if proxy:
                kwargs["proxy"] = proxy
            d = gnewsdecoder(link, **kwargs)
            if d.get("status") and d.get("decoded_url") and "news.google.com" not in d["decoded_url"]:
                return d["decoded_url"]
        except Exception:
            pass
    # NEVER return the raw news.google.com URL — return None so caller knows decode failed
    return None

async def search_company(client_pool, company):
    search_name = clean_name(company)

    query_stages = [
        f'"{search_name}" layoffs after:{SEARCH_AFTER}',
        f'"{search_name}" job cuts OR workforce reduction after:{SEARCH_AFTER}',
        f'{search_name} layoffs after:{SEARCH_AFTER}',
        f'{search_name} job cuts redundancies after:{SEARCH_AFTER}',
    ]   

    diag = Counter()
    seen_titles = set()
    urls, seen = [], set()
    fallback_urls = []
    stages_failed = 0

    for stage_idx, query in enumerate(query_stages):
        if len(urls) >= MIN_ARTICLES_PER_COMPANY:
            break

        try:
            res, outcome = await fetch_rss(client_pool, query, company=company)
        except Exception:
            res, outcome = [], RSS_ERROR

        if outcome in (RSS_BLOCKED, RSS_ERROR):
            stages_failed += 1
            diag["rss_blocked" if outcome == RSS_BLOCKED else "rss_errors"] += 1
            diag["failed_stages"] += 1
        else:
            diag["rss_ok_stages"] += 1

        diag["rss_items"] += len(res)
        if outcome == RSS_EMPTY:
            diag["empty_stages"] += 1

        # A block/timeout is not "no coverage" — don't stop the company early.
        if EARLY_EXIT_ON_EMPTY and stage_idx == 1 and diag["rss_items"] == 0 and stages_failed == 0:
            break

        new_candidates = []
        for r in res[:10]:
            t, u = r["title"], r["link"]
            if not u:
                continue
            if not is_valid_title(t, search_name):
                diag["title_rejected"] += 1
                continue
            key = t.lower()
            if key in seen_titles:
                continue
            seen_titles.add(key)
            new_candidates.append(u)
        diag["titles_ok"] += len(new_candidates)

        for u in new_candidates:
            await DECODER_LIMITER.acquire()
            proxy = random.choice(PROXIES) if PROXIES else None
            real = await asyncio.to_thread(resolve_url, u, proxy)
            if not real:
                diag["decode_failed"] += 1
                await CIRCUIT_BREAKER.record_result(blocked=True)
                await status_log(company, "gnewsdecoder", None, "BLOCKED (decode failed)")
                continue
            await CIRCUIT_BREAKER.record_result(blocked=False)
            if real in seen or real in fallback_urls:
                continue
            if is_good_url(real):
                seen.add(real)
                urls.append(real)
            else:
                diag["blocked_site"] += 1
                fallback_urls.append(real)
            if len(urls) >= ARTICLES_PER_COMPANY:
                break

        if stage_idx < len(query_stages) - 1:
            await asyncio.sleep(jitter(0.2, 0.3))

    if USE_BAD_SITES_AS_FALLBACK and len(urls) < MIN_ARTICLES_PER_COMPANY and fallback_urls:
        for u in fallback_urls:
            if len(urls) >= ARTICLES_PER_COMPANY:
                break
            urls.append(u)
            diag["fallback_used"] += 1

    await asyncio.sleep(jitter(0.3, 0.5))
    diag_str = ", ".join(f"{k}={v}" for k, v in diag.items()) or "no RSS activity"
    # Zero URLs plus any failed stage or decode failure means Google never gave a clean answer.
    # Caller must persist that as retryable, not as "Not Found".
    retry_later = len(urls) == 0 and (stages_failed > 0 or diag["decode_failed"] > 0)
    return urls, diag_str, retry_later

# ----------------------- SCRAPER -----------------------
ARTICLE_MAX_RETRIES = 2

async def scrape_url(client_pool, url, company_name, url_sem):
    host = urlparse(url).netloc or url[:40]
    async with url_sem:
        resp = None
        for attempt in range(ARTICLE_MAX_RETRIES):
            client = await client_pool.next()
            try:
                resp = await client.get(url, headers=random_headers(), follow_redirects=True)
                tag = _status_tag_for(resp.status_code)
                await status_log(company_name, host, resp.status_code, tag)
                if resp.status_code in (403, 429, 503):
                    await asyncio.sleep(min(30, 3 * (2 ** attempt)) + random.uniform(0, 2))
                    continue
                break
            except (httpx.TransportError, httpx.TimeoutException, httpx.NetworkError):
                resp = None
                await status_log(company_name, host, None, "ERROR (Socket/Timeout)")
                await asyncio.sleep(1 + random.uniform(0, 1))
            except Exception:
                resp = None
                await status_log(company_name, host, None, "ERROR")
                await asyncio.sleep(1 + random.uniform(0, 1))

        if resp is None or resp.status_code != 200:
            return None

        try:
            html = resp.text
            if "news.google.com" in str(resp.url) or "window.wiz_progress" in html[:4000]:
                await status_log(company_name, host, resp.status_code, "BLOCKED (Google shell)")
                return None

            text, title, date = "", "", ""

            if trafilatura:
                try:
                    text = trafilatura.extract(html) or ""
                    meta = trafilatura.extract_metadata(html)
                    if meta:
                        title = meta.title or ""
                        date = meta.date or ""
                except Exception:
                    pass

            if not text:
                tree = HTMLParser(html)
                body = tree.css_first("article") or tree.css_first("body")
                text = body.text(separator="\n", strip=True) if body else ""
                t = tree.css_first("title")
                title = title or (t.text() if t else "")

            full_text = f"{title}.\n{text}"

            if MAX_COMPETITORS_PER_ARTICLE is not None:
                rivals = competitor_names_in_article(full_text, company_name)
                if len(rivals) > MAX_COMPETITORS_PER_ARTICLE:
                    await asyncio.sleep(jitter(0.1, 0.2))
                    return {
                        "url": url, "title": title.strip()[:100], "date": str(date)[:10],
                        "numbers_found": [], "percentage": None, "location": None,
                        "reason": None, "reason_context": None,
                        "future_strategy": None, "strategy_context": None,
                        "preview": f"SKIPPED roundup - names {len(rivals)} competitors: " + ", ".join(rivals),
                        "skipped_roundup": True,
                    }

            numbers = extract_grounded_counts(full_text, company_name)
            percentage = extract_grounded_percentage(full_text, company_name)
            location = extract_grounded_location(full_text, company_name)
            reason, reason_snippet = extract_reason(full_text, company_name)
            future_strategy, strategy_snippet = extract_future_strategy(full_text, company_name)

            await asyncio.sleep(jitter(0.1, 0.2))

            return {
                "url": url,
                "title": title.strip()[:100],
                "date": str(date)[:10],
                "numbers_found": numbers,
                "percentage": percentage,
                "location": location,
                "reason": reason,
                "reason_context": reason_snippet,
                "future_strategy": future_strategy,
                "strategy_context": strategy_snippet,
                "preview": text[:200].replace("\n", " ").strip()
            }
        except Exception:
            return None

# ----------------------- PER-COMPANY PIPELINE -----------------------
def _placeholder_row(comp, preview, status):
    return {
        "company": comp,
        "search_name": clean_name(comp),
        "url": None,
        "title": None,
        "date": None,
        "numbers": "",
        "primary_candidate": None,
        "percentage": None,
        "location": None,
        "reason": None,
        "reason_context": None,
        "future_strategy": None,
        "strategy_context": None,
        "preview": preview,
        "status": status,
    }


async def process_company(client_pool, comp, url_sem, company_sem):
    async with company_sem:
        await status_mark_active(comp, "searching")
        try:
            urls, diag_str, retry_later = await search_company(client_pool, comp)

            if retry_later:
                return comp, [_placeholder_row(
                    comp,
                    f"BLOCKED/INCOMPLETE - will retry next run. diagnostics: {diag_str}",
                    STATUS_SEARCH_BLOCKED,
                )]

            if not urls:
                return comp, [_placeholder_row(
                    comp,
                    f"NOT FOUND - search diagnostics: {diag_str}",
                    STATUS_NOT_FOUND,
                )]

            await status_mark_active(comp, f"scraping ({len(urls)} articles)")
            results = await asyncio.gather(*(scrape_url(client_pool, u, comp, url_sem) for u in urls))

            rows = []
            for res in results:
                if not res:
                    continue
                has_number = bool(res["numbers_found"])
                has_pct = res.get("percentage") is not None
                if res.get("skipped_roundup"):
                    row_status = STATUS_ROUNDUP_SKIPPED
                else:
                    row_status = STATUS_LAYOFF_FOUND if (has_number or has_pct) else STATUS_ARTICLE_NO_NUMBER
                rows.append({
                    "company": comp,
                    "search_name": clean_name(comp),
                    "url": res["url"],
                    "title": res["title"],
                    "date": res["date"],
                    "numbers": ", ".join(map(str, res["numbers_found"])),
                    "primary_candidate": res["numbers_found"][0] if res["numbers_found"] else None,
                    "percentage": res.get("percentage"),
                    "location": res.get("location"),
                    "reason": res.get("reason"),
                    "reason_context": res.get("reason_context"),
                    "future_strategy": res.get("future_strategy"),
                    "strategy_context": res.get("strategy_context"),
                    "preview": res["preview"],
                    "status": row_status
                })

            if not rows:
                # URLs were found, so the search itself succeeded. Download failures
                # (paywalls, 403s) are a real miss for this run, not a Google block.
                rows = [_placeholder_row(
                    comp,
                    f"NOT FOUND - {len(urls)} URL(s) found but every article download failed "
                    f"(403/timeout/blocked site). Search: {diag_str}",
                    STATUS_NOT_FOUND,
                )]

            return comp, rows
        finally:
            await status_clear_active(comp)

# ----------------------- RESUME / SKIP LOGIC -----------------------
def load_previous_results():
    if not os.path.exists(OUTPUT_FILE):
        return [], set(), None

    try:
        prev_summary = pd.read_excel(OUTPUT_FILE, sheet_name="Company_Summary")
        prev_articles = pd.read_excel(OUTPUT_FILE, sheet_name="All_Articles")
    except Exception as e:
        return [], set(), f"Could not read previous '{OUTPUT_FILE}' for resume ({e}) - starting fresh."

    required_summary_cols = {"company", "status"}
    required_article_cols = {"company"}
    if not required_summary_cols.issubset(prev_summary.columns) or not required_article_cols.issubset(prev_articles.columns):
        return [], set(), (f"'{OUTPUT_FILE}' has an old/incompatible format - "
                           f"starting fresh instead of resuming.")

    try:
        if RESUME_SKIP_ALL_PROCESSED:
            # A company counts as searched only when it has a real result row.
            # "Blocked - Retry" / "Not Processed" rows are dropped so the next
            # run searches those companies again.
            if "status" in prev_articles.columns:
                terminal = prev_articles[~prev_articles["status"].isin(RETRY_STATUSES)]
            else:
                terminal = prev_articles
            already_processed = set(terminal["company"].dropna())
            if RETRY_EXISTING_NOT_FOUND and "status" in prev_summary.columns:
                redo = set(
                    prev_summary.loc[prev_summary["status"] == STATUS_NOT_FOUND, "company"].dropna()
                )
                already_processed -= redo
        else:
            already_processed = set(
                prev_summary.loc[prev_summary["status"] == STATUS_LAYOFF_FOUND, "company"]
            )
        keep_records = prev_articles[prev_articles["company"].isin(already_processed)].to_dict("records")
        note = None
        if (
            RESUME_SKIP_ALL_PROCESSED
            and not RETRY_EXISTING_NOT_FOUND
            and "status" in prev_summary.columns
        ):
            n_not_found = int((prev_summary["status"] == STATUS_NOT_FOUND).sum())
            if n_not_found:
                note = (
                    f"{n_not_found} 'Not Found' companies will be skipped. "
                    "If an older run saved Google blocks as Not Found, set "
                    "RETRY_EXISTING_NOT_FOUND = True for one run, then turn it off."
                )
        return keep_records, already_processed, note
    except Exception as e:
        return [], set(), f"Problem parsing previous results ({e}) - starting fresh."


async def run_companies_in_order(companies, worker, concurrency, on_result):
    """Run companies from the front of the list, in that order.

    At most `concurrency` workers are in flight, and the next company started
    is always the next list entry — never a later row jumped ahead of the queue.
    Results are handed to `on_result(company, rows)` in list order.

    On interrupt, every in-flight worker is cancelled and awaited (so it stops
    hitting Google) before this function returns. Finished results are still
    delivered. Unfinished companies are not given a fake "Not Found" row.

    Returns True if the run was interrupted.
    """
    concurrency = max(1, int(concurrency))
    in_flight = {}
    buffered = {}
    next_to_start = 0
    next_to_commit = 0
    interrupted = False

    def start_next():
        nonlocal next_to_start
        if next_to_start >= len(companies):
            return
        idx = next_to_start
        next_to_start += 1
        in_flight[idx] = asyncio.create_task(worker(companies[idx]))

    def commit_prefix():
        nonlocal next_to_commit
        while next_to_commit in buffered:
            on_result(*buffered.pop(next_to_commit))
            next_to_commit += 1

    def flush_finished():
        # Save companies that already finished even if an earlier one was cancelled.
        for idx in sorted(list(buffered)):
            on_result(*buffered.pop(idx))

    async def cancel_in_flight():
        tasks = list(in_flight.items())
        for _idx, task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*(task for _idx, task in tasks), return_exceptions=True)
        for idx, task in tasks:
            if task.cancelled() or not task.done() or task.exception() is not None:
                continue
            buffered.setdefault(idx, task.result())
        in_flight.clear()

    try:
        for _ in range(min(concurrency, len(companies))):
            start_next()
        while in_flight:
            done, _pending = await asyncio.wait(
                set(in_flight.values()), return_when=asyncio.FIRST_COMPLETED
            )
            for task in done:
                idx = next(i for i, t in in_flight.items() if t is task)
                del in_flight[idx]
                if task.cancelled():
                    continue
                exc = task.exception()
                if exc is not None:
                    comp = companies[idx]
                    buffered[idx] = (comp, [_placeholder_row(
                        comp,
                        f"BLOCKED/INCOMPLETE - task error ({type(exc).__name__}: {exc}). Will retry.",
                        STATUS_SEARCH_BLOCKED,
                    )])
                else:
                    buffered[idx] = task.result()
            commit_prefix()
            while len(in_flight) < concurrency and next_to_start < len(companies):
                start_next()
    except (KeyboardInterrupt, asyncio.CancelledError):
        interrupted = True
        print("\nInterrupted - cancelling in-flight company tasks so they stop calling Google...")
    finally:
        await cancel_in_flight()
        commit_prefix()
        flush_finished()

    return interrupted


# ----------------------- MAIN -----------------------
def build_summary_and_write(records, all_companies, quiet=False):
    by_company = {}
    for r in records:
        by_company.setdefault(r["company"], []).append(r)

    summary_rows = []
    for comp in all_companies:
        rows = by_company.get(comp, [])
        if any(r["status"] == STATUS_LAYOFF_FOUND for r in rows):
            status = STATUS_LAYOFF_FOUND
            nums = [r["primary_candidate"] for r in rows if r.get("primary_candidate") is not None and not pd.isna(r.get("primary_candidate"))]
            best_number = Counter(nums).most_common(1)[0][0] if nums else None
            pcts = [r["percentage"] for r in rows if r.get("percentage") is not None and not pd.isna(r.get("percentage"))]
            best_pct = Counter(pcts).most_common(1)[0][0] if pcts else None
            locs = [r["location"] for r in rows if r.get("location") and not (isinstance(r.get("location"), float) and pd.isna(r.get("location")))]
            best_loc = Counter(locs).most_common(1)[0][0] if locs else None
        elif any(r["status"] == STATUS_ARTICLE_NO_NUMBER for r in rows):
            status = STATUS_ARTICLE_NO_NUMBER
            best_number = None
            best_pct = None
            best_loc = None
        elif any(r["status"] == STATUS_ROUNDUP_SKIPPED for r in rows):
            status = STATUS_ROUNDUP_SKIPPED
            best_number = None
            best_pct = None
            best_loc = None
        elif rows and all(r.get("status") == STATUS_SEARCH_BLOCKED for r in rows):
            # Searched, but Google blocked or the request timed out. Do not
            # collapse this into "Not Found" or resume will skip it forever.
            status = STATUS_SEARCH_BLOCKED
            best_number = None
            best_pct = None
            best_loc = None
        else:
            # A company with rows was really searched (even a placeholder "NOT FOUND" row);
            # a company with no rows has never been processed.
            status = STATUS_NOT_FOUND if rows else STATUS_NOT_PROCESSED
            best_number = None
            best_pct = None
            best_loc = None

        reasons = [r["reason"] for r in rows if isinstance(r.get("reason"), str) and r["reason"] != "Not Specified"]
        best_reason = Counter(reasons).most_common(1)[0][0] if reasons else "Not Specified"
        strategies = [r["future_strategy"] for r in rows if isinstance(r.get("future_strategy"), str) and r["future_strategy"] != "Not Specified"]
        best_strategy = Counter(strategies).most_common(1)[0][0] if strategies else "Not Specified"

        summary_rows.append({
            "company": comp,
            "search_name": clean_name(comp),
            "status": status,
            "layoff_number": best_number,
            "layoff_percentage": best_pct,
            "layoff_location": best_loc,
            "reason": best_reason,
            "future_strategy": best_strategy
        })

    summary_df = pd.DataFrame(summary_rows)
    no_layoff_df = summary_df[summary_df["status"] != STATUS_LAYOFF_FOUND].reset_index(drop=True)

    if records:
        out_df = pd.DataFrame(records)
        with pd.ExcelWriter(OUTPUT_FILE, engine="openpyxl") as writer:
            out_df.to_excel(writer, sheet_name="All_Articles", index=False)
            summary_df.to_excel(writer, sheet_name="Company_Summary", index=False)
            no_layoff_df.to_excel(writer, sheet_name="No_Layoff_Or_Not_Found", index=False)

    if not quiet:
        total = len(summary_df)
        n_found = (summary_df["status"] == STATUS_LAYOFF_FOUND).sum()
        n_article_no_number = (summary_df["status"] == STATUS_ARTICLE_NO_NUMBER).sum()
        n_not_found = (summary_df["status"] == STATUS_NOT_FOUND).sum()
        n_not_processed = (summary_df["status"] == STATUS_NOT_PROCESSED).sum()
        n_blocked = (summary_df["status"] == STATUS_SEARCH_BLOCKED).sum()
        article_counts = pd.DataFrame(records).groupby("company")["url"].apply(lambda s: s.notna().sum()) if records else pd.Series(dtype=int)
        n_hit_min = (article_counts >= MIN_ARTICLES_PER_COMPANY).sum()

        print(f"\nTotal companies: {total}")
        print(f"  Layoff number found:         {n_found}")
        print(f"  Article found, no number:   {n_article_no_number}")
        n_skipped = (summary_df["status"] == STATUS_ROUNDUP_SKIPPED).sum()
        print(f"  Only roundup articles (skipped): {n_skipped}")
        print(f"  Not found (no article):     {n_not_found}")
        print(f"  Blocked / incomplete (will retry): {n_blocked}")
        print(f"  Not processed yet:          {n_not_processed}")
        print(f"  Companies with >= {MIN_ARTICLES_PER_COMPANY} articles: {n_hit_min} / {total}")

    return summary_df, no_layoff_df

async def main():
    try:
        df = pd.read_excel(MASTER_FILE)
    except Exception as e:
        print(f"Error reading MASTER_FILE: {e}")
        return

    col = next((c for c in df.columns if "company" in str(c).lower() and "name" in str(c).lower()), None)
    if not col:
        print("Could not locate a company name column in the Excel file.")
        return

    names = df[col].dropna().astype(str).str.strip()
    # Master-file order, first data row first. Duplicates keep their first row.
    all_companies = list(dict.fromkeys(names[~names.str.lower().isin(["nan", "none", "n/a", ""])]))[:MAX_COMPANIES]

    global ALL_COMPANIES_REGISTRY
    ALL_COMPANIES_REGISTRY = build_company_registry(all_companies)

    kept_records, already_processed, resume_note = load_previous_results()
    # Preserve master-file order. Resume only drops companies already searched;
    # the first remaining company is the next row, not a random one.
    to_process = [c for c in all_companies if c not in already_processed]
    skipped = len(all_companies) - len(to_process)

    if to_process:
        start_at = all_companies.index(to_process[0]) + 1
        print(
            f"Master-file order: {len(all_companies)} companies. "
            f"Starting at #{start_at} ({to_process[0]}). "
            f"Skipping {skipped} already searched, running {len(to_process)}."
        )
    else:
        print(f"Nothing new to run — all {len(all_companies)} companies are already searched.")

    RUN_INFO.update({
        "total_companies": len(all_companies),
        "to_process": len(to_process),
        "skipped_resumed": skipped,
        "resume_note": resume_note,
        "settings_line": (
            f"order: master file from row 1 | "
            f"concurrency: {COMPANY_CONCURRENCY} companies / {URL_CONCURRENCY} article fetches "
            f"| RSS paced to {RSS_REQUESTS_PER_MINUTE}/min | decoder {DECODER_REQUESTS_PER_MINUTE}/min "
            f"| {f'{len(PROXIES)} proxies' if PROXIES else 'no proxies'} "
            f"| checkpoint every {CHECKPOINT_EVERY} companies"
        ),
        "checkpoint_every": CHECKPOINT_EVERY,
        "companies_done": 0,
    })

    records = list(kept_records)

    company_sem = asyncio.Semaphore(COMPANY_CONCURRENCY)
    url_sem = asyncio.Semaphore(URL_CONCURRENCY)

    raw_clients = await get_proxied_clients(limits)
    client_pool = ClientPool(raw_clients)

    dashboard_task = asyncio.create_task(status_dashboard_loop())

    completed_since_checkpoint = 0
    interrupted = False
    pbar = tqdm_asyncio(total=len(to_process), desc="Extracting Layoffs")

    def on_result(_comp, rows):
        nonlocal completed_since_checkpoint
        records.extend(rows)
        completed_since_checkpoint += 1
        RUN_INFO["companies_done"] += 1
        pbar.update(1)
        if CHECKPOINT_EVERY and completed_since_checkpoint >= CHECKPOINT_EVERY:
            build_summary_and_write(records, all_companies, quiet=True)
            completed_since_checkpoint = 0

    async def worker(comp):
        return await process_company(client_pool, comp, url_sem, company_sem)

    try:
        interrupted = await run_companies_in_order(
            to_process, worker, COMPANY_CONCURRENCY, on_result,
        )
    except (KeyboardInterrupt, asyncio.CancelledError):
        interrupted = True
        print("\nInterrupted - saving progress collected so far before exiting...")
    finally:
        pbar.close()
        dashboard_task.cancel()
        try:
            await dashboard_task
        except asyncio.CancelledError:
            pass
        try:
            if _in_notebook() and display is not None and HTML is not None:
                display(HTML(_render_status_html()))
            else:
                print(_render_status_text())
        except Exception:
            pass
        await client_pool.aclose()

    build_summary_and_write(records, all_companies, quiet=False)

    if interrupted:
        print(f"\nStopped early. Saved progress to {OUTPUT_FILE}.")
        print("In-flight tasks were cancelled.")
        if RESUME_SKIP_ALL_PROCESSED:
            print("Re-run this cell to continue in master-file order. "
                  "Companies already searched are skipped. "
                  "Blocked or incomplete searches run again.")
        else:
            print("Re-run this cell to continue in master-file order. "
                  "Only confirmed layoffs are skipped; failed ones will retry.")
    else:
        print(f"\nSaved to {OUTPUT_FILE}")
        print("  - Sheet 'All_Articles': every scraped article/row")
        print("  - Sheet 'Company_Summary': one row per company with overall status")
        print("  - Sheet 'No_Layoff_Or_Not_Found': companies with no confirmed layoff number")

# Execute directly in Jupyter Notebook
await main()
