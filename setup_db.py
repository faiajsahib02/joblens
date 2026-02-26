import psycopg2


def setup_database():
    """Creates the jobs table if it doesn't already exist."""
    conn = psycopg2.connect(
        host="localhost",
        port="5432",
        database="airflow",
        user="airflow",
        password="airflow",
    )
    cur = conn.cursor()
    try:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS jobs (
                id                 SERIAL PRIMARY KEY,
                job_id             TEXT UNIQUE NOT NULL,
                title              TEXT NOT NULL,
                company            TEXT NOT NULL,
                location           TEXT,
                description        TEXT,
                gemini_match_score INTEGER,
                ai_analysis        TEXT,
                status             TEXT DEFAULT 'Pending',
                raw_api_data       JSONB,
                created_at         TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
            );
        """)
        conn.commit()
        print("✅ Database ready.")
    except Exception as e:
        print(f"❌ Error: {e}")
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    setup_database()