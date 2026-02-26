# 🔍 JobLens

**An AI-powered job intelligence pipeline that scrapes, scores, and surfaces only the listings worth your attention.**

---

## 📖 Description

JobLens is a self-hosted, automated job curation system. It runs a daily Apache Airflow pipeline that pulls fresh job listings from Google Jobs, filters out irrelevant roles, scores each listing against your résumé using OpenAI's GPT, and presents only the top matches in a clean Streamlit dashboard — so you spend time applying, not hunting.

---

## 💡 Motivation

Job searching is noisy. Scrolling through dozens of listings that are either too senior, off-target, or already stale is exhausting and demoralising.

I wanted something that would do the boring part for me: pull the listings, discard the junk, and show up each morning with a ranked shortlist tailored to *my* résumé — not a generic one.

Every tool I found either required a paid subscription or returned results so broad they were useless. So I built JobLens: a pipeline that runs on my machine overnight, applies an ATS-grade AI evaluation against my actual CV, and presents the results filtered to a minimum match score I control. Now my morning job-search session is 15 minutes of focused action instead of an hour of aimless browsing.

---

## 🚀 Quick Start

### Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) installed and running
- A [SerpApi](https://serpapi.com/) account (free tier available)
- An [OpenAI](https://platform.openai.com/) API key

### 1. Clone the repository

```bash
git clone https://github.com/faiajsahib02/joblens.git
cd joblens
```

### 2. Configure your environment

```bash
# Linux/Mac
echo "AIRFLOW_UID=$(id -u)" > .env

# Windows — the default UID=50000 is fine, no .env needed
```

### 3. Start the stack

```bash
docker-compose up airflow-init   # first-time initialisation only
docker-compose up -d             # start all services in the background
```

Airflow UI will be available at **http://localhost:8080** (user: `airflow`, password: `airflow`).

### 4. Set your secrets in Airflow

Navigate to **Admin → Variables** and add:

| Key | Value |
|-----|-------|
| `SERPAPI_KEY` | Your SerpApi key |
| `OPENAI_API_KEY` | Your OpenAI API key |
| `MY_RESUME_TEXT` | The full plain-text content of your résumé |

### 5. Create the database table

```bash
# Run once to create the jobs table inside the Airflow Postgres container
python setup_db.py
```

### 6. Trigger the pipeline

In the Airflow UI, enable and trigger the `daily_job_extractor` DAG. It will scrape, filter, and score listings automatically.

### 7. Launch the dashboard

```bash
pip install streamlit psycopg2-binary pandas
streamlit run app.py
```

Open **http://localhost:8501** to browse your AI-matched jobs.

---

## 📖 Usage

### Pipeline Overview

The `daily_job_extractor` DAG runs three sequential tasks:

```
extract_jobs_from_serpapi → load_raw_jobs_to_postgres → score_jobs_with_ai
```

| Task | What it does |
|------|-------------|
| `extract_jobs_from_serpapi` | Queries Google Jobs via SerpApi for each keyword in `SEARCH_KEYWORDS` |
| `load_raw_jobs_to_postgres` | Deduplicates listings and filters out senior/lead/manager roles |
| `score_jobs_with_ai` | Sends each unscored job + your résumé to GPT-4o-mini, stores an ATS match score (0–100) |

### Customising Your Search

Edit the top of [dags/job_scraper_dag.py](dags/job_scraper_dag.py):

```python
SEARCH_KEYWORDS = [
    "Software Engineer",
    "Backend Developer",
    "AI Engineer",
]
SEARCH_LOCATION = "Dhaka, Bangladesh"
DATE_FILTER = "date_posted:week"   # or "date_posted:month", or "" for all-time
```

### Dashboard Controls

- **Minimum AI Match Score** slider — only shows jobs at or above your threshold (default 80%)
- **✅ Applied** button — marks a job as Applied in the database
- **❌ Ignore** button — marks a job as Ignored so it won't appear again
- **🤖 AI ATS Report** expander — shows the full GPT evaluation breakdown per listing

### Resetting the Database

To wipe all stored jobs and start fresh:

```bash
python clear_db.py
```

---

## 🤝 Contributing

### Clone the repo

```bash
git clone https://github.com/faiajsahib02/joblens.git
cd joblens
```

### Start the development stack

```bash
docker-compose up airflow-init
docker-compose up -d
```

### Make your changes

- DAG logic lives in [dags/job_scraper_dag.py](dags/job_scraper_dag.py)
- Streamlit dashboard lives in [app.py](app.py)
- Database schema is managed in [setup_db.py](setup_db.py)

> Airflow hot-reloads DAG files — changes to `dags/` are picked up within 30 seconds without a restart.

### Submit a pull request

Fork the repository, create a feature branch, and open a Pull Request against `main`. Please include a brief description of what you changed and why.

---

## 🛠️ Tech Stack

| Layer | Technology |
|-------|-----------|
| Orchestration | Apache Airflow 2.10 (CeleryExecutor) |
| Job Data | SerpApi — Google Jobs engine |
| AI Scoring | OpenAI GPT-4o-mini |
| Database | PostgreSQL 13 |
| Dashboard | Streamlit |
| Infrastructure | Docker Compose |

---

## ⚠️ Disclaimer

This project uses the Airflow default credentials (`airflow`/`airflow`) which are intentional for **local development only**. Do not expose this stack to the public internet without changing all passwords and secrets.
