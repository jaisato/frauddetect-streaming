.PHONY: install lint test train run up down logs alerts demo

install:
	pip install -r requirements-dev.txt

lint:
	ruff check .

test:
	pytest -v

train:              ## Entrena el modelo en local
	PYTHONPATH=src python -m fraud.model

run: train          ## API local sin Docker (SQLite + backends en memoria)
	FRAUD_BUS_BACKEND=memory FRAUD_FEATURE_STORE_BACKEND=memory \
	PYTHONPATH=src uvicorn fraud.api.main:app --reload --port 8040

up:                 ## Stack streaming completo (Kafka + simulador + detector + API)
	docker compose up --build -d

down:
	docker compose down

logs:
	docker compose logs -f --tail 100 detector

alerts:             ## Ultimas alertas detectadas
	curl -s -H "X-API-Key: $$FRAUD_API_KEY" "http://localhost:8040/alerts?limit=10" | python -m json.tool

demo:               ## Puntua una transaccion sospechosa contra la API
	curl -s -X POST http://localhost:8040/score -H "X-API-Key: $$FRAUD_API_KEY" -H 'Content-Type: application/json' -d '{ \
	  "tx_id": "99999999-9999-9999-9999-999999999999", "card_id": "card-demo", \
	  "amount": 1800, "country": "NG", "merchant_category": "cripto", \
	  "timestamp": 1760010800 }' | python -m json.tool
