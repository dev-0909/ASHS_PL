from datetime import datetime, timedelta
import os, json, requests

from airflow import DAG
from airflow.operators.python import PythonOperator

DEFAULT_ARGS = {
    "owner": "data-eng",
    "depends_on_past": False,
    "email": [os.getenv("EMAIL_TO","ops@local")],
    "email_on_failure": True,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

KAFKA_TOPIC = os.getenv("KAFKA_TOPIC","binance.agg_trades")
OPENHANDS_ENABLED = os.getenv("OPENHANDS_ENABLED","true").lower() == "true"

def ensure_topic():
    return "ok"

def refresh_superset():
    os.system("python /opt/airflow/ops/refresh_superset.py")
    return "refreshed"

def run_root_cause_and_record():
    os.system("python /opt/airflow/ops/root_cause_agent.py")
    return "root_cause_done"

def on_failure_callback(context):
    try:
        from monkdb import client
        DB_HOST = os.getenv("MONK_HOST", "monkdb")
        DB_PORT = os.getenv("MONK_PORT", "4200")
        DB_USER = os.getenv("MONK_USER", "admin")
        DB_PASSWORD = os.getenv("MONK_PASS", "admin")
        DB_SCHEMA = os.getenv("MONK_SCHEMA", "etl")
        def conn_cursor():
            conn = client.connect(f"http://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}", username=DB_USER)
            return conn, conn.cursor()

        ts = datetime.utcnow().isoformat()
        fc_path = "/opt/airflow/ops/failure_context.json"
        summary = {}
        if os.path.exists(fc_path):
            with open(fc_path, "r", encoding="utf-8") as f:
                summary = json.load(f)
        logs_excerpt = str(context.get('exception', ''))[:5000]

        # Compose learned prompt material from last 10 fixes
        learned_text = ""
        try:
            conn, cur = conn_cursor()
            cur.execute(f"""
                SELECT ts, message, meta
                FROM {DB_SCHEMA}.AGENT_MEMORY
                WHERE kind='fix_applied'
                ORDER BY ts DESC
                LIMIT 10
            """)
            rows = cur.fetchall()
            if rows:
                learned_lines = []
                for r in rows:
                    ts_s = str(r[0])
                    msg = str(r[1]) if r[1] is not None else ""
                    meta = str(r[2]) if r[2] is not None else "{}"
                    learned_lines.append(f"- [{ts_s}] {msg} | meta={meta}")
                learned_text = "
".join(learned_lines)
        except Exception as e:
            learned_text = ""

        gh_repo = os.getenv("GITHUB_REPO")
        gh_token = os.getenv("GITHUB_TOKEN")
        if gh_repo and gh_token:
            issue_title = f"[Auto] Pipeline failure {ts}"
            body = f"### Logs excerpt
````
{logs_excerpt}
````

### Failure summary
```json
{json.dumps(summary, indent=2)}
```

### Learned Fix Patterns
{learned_text}"
            r = requests.post(f"https://api.github.com/repos/{gh_repo}/issues",
                headers={"Authorization": f"token {gh_token}"}, json={"title": issue_title, "body": body})
            r.raise_for_status()
            issue_number = r.json()["number"]
            if OPENHANDS_ENABLED:
                payload = {
                    "failure_summary": summary,
                    "learned": learned_text,
                    "issue": issue_number
                }
                requests.post(f"https://api.github.com/repos/{gh_repo}/dispatches",
                    headers={"Authorization": f"token {gh_token}", "Accept": "application/vnd.github+json"},
                    json={"event_type": "openhands_dispatch", "client_payload": payload})
    except Exception as e:
        print("Failure callback error:", e)


with DAG(
    dag_id="agentic_realtime_pipeline",
    default_args=DEFAULT_ARGS,
    description="Agentic self-healing Binance -> Kafka -> Spark -> MonkDB -> Superset",
    schedule_interval="@once",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    on_failure_callback=on_failure_callback
) as dag:

    t_topic = PythonOperator(task_id="ensure_topic", python_callable=ensure_topic)
    t_root_cause = PythonOperator(task_id="root_cause_agent", python_callable=run_root_cause_and_record)
    t_refresh = PythonOperator(task_id="refresh_superset", python_callable=refresh_superset)

    t_topic >> t_root_cause >> t_refresh
