import time, requests

def main():
    base = "http://superset:8088/health"
    for _ in range(30):
        try:
            r = requests.get(base, timeout=2)
            if r.status_code == 200:
                print("Superset healthy")
                return
        except Exception:
            time.sleep(2)
    print("Superset not yet healthy, continuing anyway.")

if __name__ == "__main__":
    main()
