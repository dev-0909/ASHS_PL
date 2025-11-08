
import os, json, sys
from monkdb import client
from datetime import datetime

DB_HOST = os.getenv("MONK_HOST", "localhost")
DB_PORT = os.getenv("MONK_PORT", "4200")
DB_USER = os.getenv("MONK_USER", "admin")
DB_PASSWORD = os.getenv("MONK_PASS", "admin")
DB_SCHEMA = os.getenv("MONK_SCHEMA", "etl")

def main():
    message = os.getenv("FIX_MESSAGE", sys.argv[1] if len(sys.argv) > 1 else "fix applied")
    meta_json = os.getenv("FIX_META", "{}")
    try:
        meta = json.loads(meta_json)
    except Exception:
        meta = {"raw": meta_json}
    conn = client.connect(f"http://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}", username=DB_USER)
    cur = conn.cursor()
    cur.execute(f"INSERT INTO {DB_SCHEMA}.AGENT_MEMORY (ts, kind, message, meta) VALUES (now(), 'fix_applied', ?, ?)", (message, json.dumps(meta)))
    conn.commit()
    print("Recorded fix_applied into AGENT_MEMORY.")

if __name__ == "__main__":
    main()
