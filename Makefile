.PHONY: up down logs test test-frontend integration reset
up:            ## build and start the full stack
	docker compose up -d --build
down:
	docker compose down
logs:
	docker compose logs -f api spark-streaming airflow-scheduler
test:          ## backend unit/API tests (no services needed)
	cd backend && pytest
test-frontend:
	cd frontend && npm test
reset:         ## delete all data volumes
	docker compose down -v
spark-test:     ## Spark aggregation tests in the spark container
	docker compose exec spark-streaming python -m pytest -q /opt/datapulse/tests
