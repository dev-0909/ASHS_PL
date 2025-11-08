
import os, json, glob, datetime
from monkdb import client

FAILURE_JSON = "/opt/airflow/ops/failure_context.json"

DB_HOST = os.getenv("MONK_HOST", "monkdb")
DB_PORT = os.getenv("MONK_PORT", "4200")
DB_USER = os.getenv("MONK_USER", "admin")
DB_PASSWORD = os.getenv("MONK_PASS", "admin")
DB_SCHEMA = os.getenv("MONK_SCHEMA", "etl")

def conn_cursor():
    conn = client.connect(f"http://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}", username=DB_USER)
    return conn, conn.cursor()

def tail_logs():
    logs = []
    spark_log_dir = "/opt/bitnami/spark/logs"
    for p in glob.glob(spark_log_dir + "/*"):
        try:
            with open(p, "r", errors="ignore") as f:
                logs.append(f.read()[-10000:])
        except Exception:
            pass
    return "\n---\n".join(logs)[-20000:]

def summarize_anomalies():
    try:
        conn, cur = conn_cursor()
        cur.execute(f"SELECT COUNT(*) FROM {DB_SCHEMA}.FACT_ANOMALY WHERE ts > now() - INTERVAL '1 hour'")
        n = cur.fetchone()[0]
        return {"recent_anomaly_count": int(n)}
    except Exception:
        return {"recent_anomaly_count": 0}

def main():
    summary = {
        "ts": datetime.datetime.utcnow().isoformat(),
        "logs_tail": tail_logs(),
        "anomaly_summary": summarize_anomalies(),
        "hypothesis": "If Spark stopped unexpectedly, check Kafka connectivity, schema drift, or checkpoint integrity."
    }
    with open(FAILURE_JSON, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)
    print("Wrote", FAILURE_JSON)

if __name__ == "__main__":
    main()
