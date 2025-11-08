SHELL := /bin/bash

export $(shell sed -n 's/^[^#].*=.*$/&/p' .env 2>/dev/null)

.PHONY: up down logs init inject-failure refresh superset-url airflow-url

init:
	cp -n .env.example .env || true
	@echo "Initialized .env (if not present)."

up: init
	docker compose up -d --build
	@echo "Stack starting..."
	@echo "Airflow: http://localhost:8080"
	@echo "Superset: http://localhost:8088"
	@echo "MailHog: http://localhost:8025"

down:
	docker compose down -v

logs:
	docker compose logs -f --tail=200

superset-url:
	@echo "http://localhost:8088"

airflow-url:
	@echo "http://localhost:8080"

inject-failure:
	docker compose stop spark || true
	sleep 10
	docker compose start spark || true
	@echo "Injected failure by restarting spark."

refresh:
	docker compose exec -T airflow bash -lc 'python /opt/airflow/ops/refresh_superset.py'
