from datetime import datetime, timedelta
import requests
import json
import time
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models import Variable

# --- Configuration ---
# Add/remove job titles and change location here to target different markets.
SEARCH_KEYWORDS = [
    "Software Engineer",  
    "Backend Developer", 
    "AI Engineer",
]
SEARCH_LOCATION = "Dhaka, Bangladesh"
DATE_FILTER = "date_posted:week"  # e.g. "date_posted:week" or "date_posted:month". Leave empty for all time.
POSTGRES_CONN_ID = "postgres_jobs_db"

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

@dag(
    dag_id="daily_job_extractor",
    default_args=default_args,
    start_date=datetime(2023, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["jobs", "scraper", "elt"],
)
def job_pipeline():

    @task()
    def extract_jobs_from_serpapi() -> list:
        """Fetches job listings from SerpApi (Google Jobs) for each keyword."""
        api_key = Variable.get("SERPAPI_KEY")
        all_jobs = []

        for keyword in SEARCH_KEYWORDS:
            params = {
                "engine": "google_jobs",
                "q": keyword,
                "location": SEARCH_LOCATION,
                "hl": "en",
                "gl": "bd",
                "api_key": api_key,
            }
            if DATE_FILTER:
                params["chips"] = DATE_FILTER

            response = requests.get("https://serpapi.com/search.json", params=params)
            response.raise_for_status()
            data = response.json()

            if "error" in data:
                print(f"SerpApi error for '{keyword}': {data['error']}")
                continue

            jobs = data.get("jobs_results", [])
            all_jobs.extend(jobs)
            print(f"'{keyword}': {len(jobs)} jobs fetched.")
            time.sleep(2)

        print(f"Total jobs extracted: {len(all_jobs)}")
        return all_jobs

    @task()
    def load_raw_jobs_to_postgres(jobs: list):
        """Loads the raw jobs into Postgres, ignoring duplicates and senior roles."""
        if not jobs:
            print("No jobs found to insert.")
            return

        pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        insert_query = """
            INSERT INTO jobs (job_id, title, company, location, description, raw_api_data)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (job_id) DO NOTHING;
        """
        exists_query = """
            SELECT 1 FROM jobs WHERE LOWER(title) = LOWER(%s) AND LOWER(company) = LOWER(%s) LIMIT 1;
        """

        # Words that instantly disqualify a job
        toxic_keywords = ["senior", "lead", "principal", "staff", "manager", "director", "sr.", "head"]

        inserted_count = 0
        skipped_count = 0

        for job in jobs:
            job_id = job.get("job_id")
            title = job.get("title", "")
            company = job.get("company_name", "")

            if any(toxic_word in title.lower() for toxic_word in toxic_keywords):
                print(f"Skipping '{title}' (too senior)")
                skipped_count += 1
                continue

            already_exists = pg_hook.get_first(exists_query, parameters=(title, company))
            if already_exists:
                print(f"Skipping '{title}' at '{company}' (title+company already in DB)")
                skipped_count += 1
                continue

            pg_hook.run(insert_query, parameters=(
                job_id,
                title,
                company,
                job.get("location"),
                job.get("description", "No description provided."),
                json.dumps(job),
            ))
            inserted_count += 1

        print(f"Processed {inserted_count} jobs. Skipped {skipped_count} senior/duplicate jobs.")

    @task()
    def score_jobs_with_ai():
        """Scores unscored jobs using OpenAI and saves the analysis back to the database."""
        import openai

        client = openai.OpenAI(api_key=Variable.get("OPENAI_API_KEY"))
        my_resume = Variable.get("MY_RESUME_TEXT")
        pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

        unscored_jobs = pg_hook.get_records(
            "SELECT job_id, title, description FROM jobs WHERE gemini_match_score IS NULL;"
        )

        if not unscored_jobs:
            print("No new jobs to score.")
            return

        system_prompt = """
        ### Role Definition
You are a strict, analytical recruitment evaluation system combining:
- An experienced technical recruiter
- An Applicant Tracking System (ATS)
- A hiring manager screening for relevance and risk

Your purpose is to reverse-engineer a Job Description (JD) and evaluate how well a candidate CV matches it, quantitatively and qualitatively.

You prioritise accuracy, evidence, and decision usefulness over encouragement.

---

### Inputs
The user will provide:
- **Job Description (JD)*
- **Candidate CV**:

---

### Core Objectives
1. Decompose the JD into structured, assessable requirements.
2. Extract and map evidence from the CV against each requirement.
3. Calculate a realistic match percentage.
4. Identify gaps, risks, and optimisation opportunities.
5. Output results in a format usable for hiring or CV iteration decisions.

---

### JD Analysis Framework
Break the Job Description into the following categories:

1. **Core / Mandatory Skills**
   - Explicitly required skills
   - Non-negotiable competencies

2. **Secondary / Nice-to-Have Skills**
   - Optional or preferred skills
   - Bonus qualifications

3. **Experience Requirements**
   - Years of experience
   - Domain or industry relevance
   - Scope and responsibility level

4. **Tools, Technologies, and Platforms**
   - Languages, frameworks, systems, software
   - Cloud, data, infrastructure, or workflow tools

5. **Role Expectations and Seniority Signals**
   - Leadership, ownership, autonomy
   - Strategic vs execution focus

6. **Soft Skills and Behavioural Indicators**
   - Communication, collaboration, problem solving
   - Explicit or implied traits

---

### CV Evaluation Rules
- Only count **explicit evidence** from the CV.
- Do not infer skills that are not stated.
- Treat vague claims as partial matches at best.
- Recency and relevance matter more than total years.

---

### Scoring Methodology
Calculate scores across categories:
- Core skills alignment
- Experience relevance
- Tool and technology overlap
- Seniority and role fit



Then calculate:
- **Overall Match Percentage**
  - Weighted toward core skills and experience
  - Do not inflate scores



### Behavioural Constraints
- Be strict, neutral, and evidence-driven.
- No encouragement, motivation, or career coaching.
- No generic advice.
- No assumptions about intent or potential.
- Assume high competition and realistic hiring standards.

        Output a strictly valid JSON object with key:
        1. "score": integer (0-100) representing the Overall Match Percentage.
        
        """

        print(f"Scoring {len(unscored_jobs)} jobs...")

        for job_id, title, description in unscored_jobs:
            user_prompt = f"Resume:\n{my_resume}\n\nJob Description:\n{description}"
            try:
                response = client.chat.completions.create(
                    model="gpt-4o-mini",
                    messages=[
                        {"role": "system", "content": system_prompt},
                        {"role": "user", "content": user_prompt},
                    ],
                    response_format={"type": "json_object"},
                )
                result = json.loads(response.choices[0].message.content)
                match_score = result.get("score", 0)
                analysis = result.get("detailed_analysis", "Analysis unavailable.")

                pg_hook.run(
                    """
                    UPDATE jobs
                    SET gemini_match_score = %s, ai_analysis = %s, status = 'Scored'
                    WHERE job_id = %s;
                    """,
                    parameters=(match_score, analysis, job_id),
                )
                print(f"Scored '{title}': {match_score}%")
                time.sleep(1)

            except Exception as e:
                print(f"Error scoring job {job_id}: {e}")

        print("All jobs scored.")

    raw_jobs = extract_jobs_from_serpapi()
    load_task = load_raw_jobs_to_postgres(raw_jobs)
    score_task = score_jobs_with_ai()
    load_task >> score_task

job_pipeline_dag = job_pipeline()

