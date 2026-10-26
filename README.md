# 🚨 FraudDetect Streaming

Sistema de **detección de fraude con tarjeta en tiempo real**: las transacciones fluyen por **Kafka**, un servicio detector calcula **features online por tarjeta** (velocidad de gasto, desviación sobre el comportamiento histórico, país habitual…) usando un **feature store en Redis**, las puntúa con un modelo de ML y genera **alertas explicadas** que se persisten en PostgreSQL y se publican en un topic de salida — todo en milisegundos por evento.

> **Por qué este proyecto**: fintech y banca son los mayores contratadores de IA en España, y este proyecto combina los dos perfiles que mejor pagan: *ML Engineer* + *Data Engineer* de streaming (Kafka aparece en ~18 % de las ofertas MLOps). Demuestra dominio de arquitecturas event-driven, features online sin *training/serving skew* y ML aplicado a un caso de negocio crítico.

---

## ✨ Qué hace

- **Simulador realista** (`fraud.simulator`): clientes con perfiles de gasto propios y dos patrones de fraude inyectados — ráfagas de *card testing* (6-10 compras en segundos) y compras nocturnas de importe anómalo desde el extranjero en comercios de alto riesgo.
- **Feature store online** (`fraud.features`): por cada transacción calcula nº de transacciones y suma en la última hora, segundos desde la anterior, ratio sobre el importe medio histórico y si el país es inusual. Backends: memoria (tests) o **Redis** (estado compartido entre réplicas).
- **Modelo ML sin *training/serving skew***: el dataset de entrenamiento se construye pasando el flujo simulado **por el mismo feature store** que usa producción → las features de entrenamiento e inferencia son idénticas por construcción.
- **Detector** (`fraud.detector`): consume del topic `transactions`, puntúa y, sobre el umbral configurable, **persiste la alerta con explicación** (`importe_anomalo(x12 sobre su media)`, `rafaga_transacciones(7 en 1h)`, `pais_inusual(NG)`, `horario_nocturno`…) y la publica en `fraud-alerts` (idempotente por `tx_id`).
- **API de operación** (`fraud.api`): `GET /alerts` (filtros por tarjeta y score), `GET /alerts/{id}`, `GET /stats` (top tarjetas), `POST /score` (scoring bajo demanda) y `GET /model/info`.

## 🏗️ Arquitectura

```
 simulador ──▶ Kafka [transactions] ──▶ detector ──┬─▶ PostgreSQL (alertas + razones)
 (perfiles                                │        ├─▶ Kafka [fraud-alerts] ─▶ (SIEM/notificador)
  + fraude                                ▼        │
  inyectado)                     Redis feature store│  (estado online por tarjeta)
                                                    │
   analista ──▶ API FastAPI ── /alerts /stats /score┘
```

Todos los componentes de infraestructura están **desacoplados por interfaces** (`MessageBus`, `FeatureStore`) con implementación en memoria → el detector completo se testea de extremo a extremo sin levantar Kafka ni Redis, y en producción se conmutan por variables de entorno.

## 🚀 Arranque local con Docker

```bash
docker compose up --build -d
```

Arranca: Kafka (KRaft, sin Zookeeper), `trainer` (entrena el modelo y termina), `simulator` (~5 tx/s), `detector`, `api` (http://localhost:8040, docs en `/docs`), Redis y PostgreSQL.

En ~30 segundos ya hay alertas:

```bash
make alerts     # últimas alertas con score y razones
make demo       # puntúa una transacción sospechosa ad hoc
docker compose logs -f detector   # alertas en vivo
```

Ejemplo de alerta:

```json
{
  "card_id": "card-00042", "amount": 512.4, "country": "RO",
  "merchant_category": "cripto", "score": 0.97,
  "reasons": ["importe_anomalo(x11.3 sobre su media)", "pais_inusual(RO)",
              "comercio_alto_riesgo(cripto)", "horario_nocturno"]
}
```

Sin Docker (backends en memoria): `make install && make run`.

## ⚙️ Configuración

| Variable | Por defecto | Descripción |
|---|---|---|
| `FRAUD_BUS_BACKEND` | `memory` | `memory` \| `kafka` |
| `FRAUD_KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Brokers |
| `FRAUD_FEATURE_STORE_BACKEND` | `memory` | `memory` \| `redis` |
| `FRAUD_DATABASE_URL` | `sqlite:///./data/fraud.db` | PostgreSQL en Docker |
| `FRAUD_ALERT_THRESHOLD` | `0.80` | Umbral de alerta (trade-off precisión/recall) |
| `FRAUD_SIMULATOR_RATE_TPS` | `5.0` | Ritmo del simulador |

## ✅ Tests automatizados

```bash
make install && make test
```

Cobertura: simulador (reproducibilidad, proporción de fraude, orden temporal), feature store (ventana de 1 h, primera transacción, país inusual, vector canónico, razones), modelo (**gate de calidad: AUC > 0.90 y AP > 0.5**, `ensure_model` idempotente) y **detector end-to-end con bus en memoria**: el tráfico normal produce < 10 % de alertas, un episodio de fraude inyectado dispara alerta con persistencia y razones, idempotencia por `tx_id`, tolerancia a campos extra. API completa incluida. Sin Kafka/Redis/Postgres en tests: suite en ~1 s.

## 🔁 CI/CD (GitHub Actions)

- **`ci.yml`**: en cada push/PR invoca el workflow reutilizable [`python-ci`](https://github.com/jaisato/.github/blob/main/.github/workflows/python-ci.yml) de `jaisato/.github`: `ruff` + `pytest` + build Docker de validación. El fichero solo contiene las entradas propias del repo (versión de Python, comando de instalación, flags).
- **`deploy.yml`** (tag `vX.Y.Z`): build+push a **GHCR** → túnel **WireGuard** → SSH al VPS netcup → `deploy.sh` (pull, up, smoke test `/health`, rollback automático). **Una sola imagen** para `api`, `detector`, `trainer` y `simulator` (distinto comando).

## 🏭 Despliegue a producción (VPS netcup + VPN)

Guía completa: [`deploy/DESPLIEGUE_NETCUP.md`](deploy/DESPLIEGUE_NETCUP.md). Resumen: `setup-vps.sh` → peers WireGuard → login GHCR → `/opt/frauddetect-streaming` + `.env` (password Postgres, umbral) → `git tag v1.0.0 && git push --tags`. La API solo es accesible por la VPN (Caddy TLS) y exige la cabecera `X-API-Key` (`FRAUD_API_KEY`, obligatoria en producción) en todo salvo `/health`; Kafka/Redis/Postgres jamás se exponen. El simulador en producción se activa solo para demos: `docker compose -f docker-compose.prod.yml --profile demo up -d simulator`. Escalar el detector: `--scale detector=3` (mismo `group.id` de Kafka → reparto de particiones; estado compartido en Redis).

## 🧠 Decisiones de diseño

- ***Ports & adapters* en serio**: `MessageBus` y `FeatureStore` son protocolos; los tests ejercitan el detector real de punta a punta en memoria. Cambiar Kafka por RabbitMQ o Redis Streams es un adaptador nuevo, no un rediseño.
- **Mismas features en train y serve**: la matriz de entrenamiento se genera atravesando el feature store online → elimina la principal causa de degradación de modelos de fraude en producción.
- **Alertas explicadas**: el analista recibe *por qué* (reglas legibles) además del score — requisito habitual de cumplimiento en banca.
- **Idempotencia por `tx_id`** y consumidor que nunca muere por un mensaje corrupto (log + descarte).

## 🗺️ Posibles extensiones

Dashboard Grafana sobre Postgres, reglas duras pre-modelo (listas negras), reentrenamiento programado con datos etiquetados por analistas, detección de drift del score, y despliegue del detector como consumer group multi-réplica con particionado por `card_id`.

---
*Proyecto de portfolio orientado a **ML Engineer / Data Engineer (streaming)** en fintech y banca. Licencia MIT.*


### Actualizaciones concurrentes

El backend en memoria sincroniza sus actualizaciones. Redis usa WATCH/MULTI y reintenta los conflictos para no perder transacciones de una tarjeta. Las pruebas de features y simulador pueden ejecutarse sin entrenar con: PYTHONPATH=src python -m pytest --noconftest tests/test_features.py tests/test_feature_regressions.py tests/test_simulator.py -q.
