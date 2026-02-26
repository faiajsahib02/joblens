import streamlit as st
import psycopg2
import pandas as pd


@st.cache_resource
def get_connection():
    return psycopg2.connect(
        host="localhost",
        port="5432",
        database="airflow",
        user="airflow",
        password="airflow",
    )

conn = get_connection()


def get_top_jobs(min_score: int) -> pd.DataFrame:
    """Returns scored jobs at or above the minimum match score."""
    query = """
        SELECT job_id, title, company, location, description,
               gemini_match_score, status, raw_api_data, ai_analysis
        FROM jobs
        WHERE gemini_match_score >= %s AND status = 'Scored'
        ORDER BY gemini_match_score DESC;
    """
    return pd.read_sql(query, conn, params=(min_score,))


def update_job_status(job_id: str, new_status: str):
    """Updates a job's status and refreshes the UI."""
    cur = conn.cursor()
    cur.execute("UPDATE jobs SET status = %s WHERE job_id = %s", (new_status, job_id))
    conn.commit()
    cur.close()
    st.rerun()


st.set_page_config(page_title="Daily Job Curator", page_icon="💼", layout="wide")
st.title("💼 Daily Job Curator")
st.markdown("Review your top AI-matched jobs for the day.")

st.sidebar.header("Filters")
min_match_score = st.sidebar.slider("Minimum AI Match Score", min_value=0, max_value=100, value=80)

jobs_df = get_top_jobs(min_match_score)

if jobs_df.empty:
    st.success(f"No new jobs with a score of {min_match_score}% or higher.")
else:
    st.subheader(f"🔥 {len(jobs_df)} jobs found")

    for _, row in jobs_df.iterrows():
        with st.container():
            col1, col2 = st.columns([3, 1])

            with col1:
                st.markdown(f"### {row['title']} at **{row['company']}**")
                st.write(f"📍 {row['location']}")

                with st.expander("Job Description"):
                    st.write(row["description"])

                with st.expander("🤖 AI ATS Report", expanded=True):
                    if row["ai_analysis"]:
                        st.markdown(row["ai_analysis"])
                    else:
                        st.info("AI analysis not yet available.")

            with col2:
                st.metric(label="AI Match Score", value=f"{row['gemini_match_score']}%")

                raw_data = row["raw_api_data"] or {}
                related_links = raw_data.get("related_links", [])
                apply_link = related_links[0].get("link", "#") if related_links else "#"
                st.markdown(f"[🔗 Apply]({apply_link})")

                btn_col1, btn_col2 = st.columns(2)
                with btn_col1:
                    if st.button("✅ Applied", key=f"apply_{row['job_id']}"):
                        update_job_status(row["job_id"], "Applied")
                with btn_col2:
                    if st.button("❌ Ignore", key=f"ignore_{row['job_id']}"):
                        update_job_status(row["job_id"], "Ignored")

            st.divider()