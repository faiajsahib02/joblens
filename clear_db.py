import psycopg2

conn = psycopg2.connect(host="localhost", port="5432", database="airflow", user="airflow", password="airflow")
cur = conn.cursor()
cur.execute("TRUNCATE TABLE jobs RESTART IDENTITY")
conn.commit()
cur.execute("SELECT COUNT(*) FROM jobs")
print(f"Done. Rows remaining: {cur.fetchone()[0]}")
cur.close()
conn.close()
