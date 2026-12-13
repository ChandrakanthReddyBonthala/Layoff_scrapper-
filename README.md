# Layoffs Data Pipeline

An async Python pipeline that takes a list of publicly listed companies and automatically finds, reads and structures **layoff news** about each one. For every company it searches Google News, downloads the top articles and extracts the **headcount cut, percentage of workforce, location, stated reason and future strategy**, then writes the results to Excel.

Built as an end-to-end data collection and enrichment project: web scraping, text mining, rule-based NLP and resilient engineering for large batch runs (5,000+ companies).

---

## Features

- **Google News RSS search** with four progressively broader query stages per company, filtered to articles after a configurable date (`SEARCH_AFTER`).
- **Title validation** that keeps only articles that mention the company and contain a layoff signal, and discards roundups, trackers and tutorials.
- **Google News URL decoding** (`googlenewsdecoder`) to reach the real publisher article.
- **Article extraction** with `trafilatura`, falling back to `selectolax`.
- **Grounded field extraction** (only from paragraphs about the target company):
  - Layoff headcount, scored by context (employee words, layoff verbs, noise filters for years, dates, currency, etc.)
  - Percentage of workforce affected
  - Location (spaCy NER, with a regex fallback)
  - **Reason** classification (Cost cutting, AI / automation, Restructuring, Financial difficulty, Shutdown / bankruptcy, Merger / acquisition and more)
  - **Future strategy** classification (Growth investment, Core business focus, Pivot to AI, Wind-down and more)
- **Roundup and competitor filter** skips articles that name too many other big companies, to avoid attributing numbers to the wrong firm.
- **Anti-blocking infrastructure**: per-minute rate limiters for RSS and decoder calls, a circuit breaker with cooldown, block-signature detection, retries with backoff and optional proxy rotation.
- **Pause and resume**: checkpoints every N companies. Re-running skips companies already searched, and blocked or incomplete ones are retried instead of being wrongly saved as "Not Found".
- **Live status dashboard** in Jupyter (or text output in a terminal) showing active companies, request outcomes and block rate.

---

## How it works

```
Company list (Excel)
        │
        ▼
 Clean company name ──► Google News RSS (4 query stages, rate limited)
        │
        ▼
 Title filter ──► Decode Google News links ──► Drop low-quality sites
        │
        ▼
 Download articles (async, concurrent)
        │
        ▼
 Extract: number · % · location · reason · future strategy
        │
        ▼
 Excel output (articles, company summary, no-layoff list)
```

---

## Project structure

```
layoffs-scraper/
├── scraper.py                 # main pipeline (async)
├── 5Kcompanies.xlsx           # input: list of companies (5,000 rows)
├── layoffs_result_5K.xlsx     # sample output from a partial run
├── requirements.txt
└── README.md
```

---

## Installation

```bash
git clone https://github.com/ChandrakanthReddyBonthala/layoffs-scraper.git
cd layoffs-scraper
python -m venv .venv
.venv\Scripts\activate          # Windows
# source .venv/bin/activate     # macOS / Linux
pip install -r requirements.txt
python -m spacy download en_core_web_sm
```

Python 3.9+ is recommended. The spaCy model is optional, and without it location extraction falls back to a regex method.

---

## Usage

1. Open `scraper.py` and set the config block at the top:

```python
MASTER_FILE = "5Kcompanies.xlsx"        # needs a column containing "company" and "name"
OUTPUT_FILE = "layoffs_result_5K.xlsx"
MAX_COMPANIES = 5000
ARTICLES_PER_COMPANY = 3
```

2. Run it.

   - **Jupyter Notebook:** paste the script into a cell (it ends with `await main()`) and run.
   - **Terminal:** replace the last line with:
     ```python
     if __name__ == "__main__":
         asyncio.run(main())
     ```
     then run `python scraper.py`.

3. To pause, interrupt the run. Progress is saved, and re-running resumes from the next unprocessed company.

### Key settings

| Setting | Purpose | Default |
|---|---|---|
| `COMPANY_CONCURRENCY` | Companies processed in parallel | `3` |
| `URL_CONCURRENCY` | Simultaneous article downloads | `2` |
| `RSS_REQUESTS_PER_MINUTE` | Google News RSS rate limit | `24` |
| `DECODER_REQUESTS_PER_MINUTE` | Link-decoder rate limit | `24` |
| `BLOCK_STREAK_THRESHOLD` | Consecutive blocks before the circuit breaker trips | `20` |
| `CHECKPOINT_EVERY` | Save to Excel every N companies | `10` |
| `RESUME_SKIP_ALL_PROCESSED` | Skip every searched company on resume | `True` |
| `RETRY_EXISTING_NOT_FOUND` | Re-queue old "Not Found" rows for one run | `False` |
| `MIN_LAYOFF_NUMBER` / `MAX_LAYOFF_NUMBER` | Accepted headcount range | `10` / `30,000` |
| `PROXIES` | Optional proxy list for rotation | `[]` |

---

## Output

The Excel workbook has three sheets:

| Sheet | Contents |
|---|---|
| `All_Articles` | One row per scraped article: URL, title, date, extracted number, percentage, location, reason, future strategy, supporting context snippets, status |
| `Company_Summary` | One row per company with its overall status and best-guess layoff number, percentage, location, reason and strategy |
| `No_Layoff_Or_Not_Found` | Companies with no confirmed layoff number |

**Company statuses:** `Layoff Found`, `Article Found - No Number`, `Skipped - Roundup Article`, `Not Found`, `Blocked - Retry`, `Not Processed`

### Sample output

| Company | Layoff number | % of workforce | Location | Reason | Future strategy |
|---|---|---|---|---|---|
| ATI Inc. | 250 | 30 | Green River | AI / automation | Cost Reduction / Margin Focus |
| Heineken Holding N.V. | 6,000 | 7 | Malaysia | Financial difficulty | Growth investment |
| Universal Health Services, Inc. | 242 | 8 | Minnesota | Financial difficulty | Other |

> `layoffs_result_5K.xlsx` is a **partial run** included as a sample. The pipeline is rate limited by design to avoid Google blocks, so a full 5,000-company run takes many hours and is meant to be run in resumable sessions.

---

## Tech stack

`Python` · `asyncio` · `httpx` · `pandas` · `openpyxl` · `trafilatura` · `selectolax` · `spaCy` · `regex` · `tqdm`

---

## Limitations

- Extraction is **rule-based**, not ML-based, so numbers and reasons should be spot-checked before use in analysis.
- Google News can rate-limit or block heavy usage. The pipeline paces itself and retries, but results depend on Google's availability.
- Paywalled or bot-protected publishers cannot be scraped and are skipped.
- Only English-language coverage is searched.

## Possible improvements

- Replace rule-based classification with an LLM or a fine-tuned classifier.
- Store results in a database (SQLite or PostgreSQL) instead of Excel.
- Add a Power BI or Streamlit dashboard on top of the output.
- Add unit tests for the extraction functions.

---

## Disclaimer

This project is for educational and research purposes. Respect the terms of service and `robots.txt` of the websites you access, and keep request rates low.

## Author

**Chandrakanth Reddy Bonthala**, data analyst based in Hyderabad, India.
[GitHub](https://github.com/ChandrakanthReddyBonthala)
