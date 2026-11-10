# 🚨 FraudDetect Streaming

Sistema de **detección de fraude con tarjeta en tiempo real**: las transacciones fluyen por **Kafka**, un servicio detector calcula **features online por tarjeta** (velocidad de gasto, desviación sobre el comportamiento histórico, país habitual…) usando un **feature store en Redis**, las puntúa con un modelo de ML y genera **alertas explicadas** que se persisten en PostgreSQL y se publican en un topic de salida — todo en milisegundos por evento.

> **Por qué este proyecto**: fintech y banca son los mayores contratadores de IA en España, y este proyecto combina los dos perfiles que mejor pagan: *ML Engineer* + *Data Engineer* de streaming (Kafka aparece en ~18 % de las ofertas MLOps). Demuestra dominio de arquitecturas event-driven, features online sin *training/serving skew* y ML aplicado a un caso de negocio crítico.

---

## ✨ Qué hace

- **Simulador realista** (`fraud.simulator`): clientes con perfiles de gasto propios y dos patrones de fraude inyectados — ráfagas de *card testing* (6-10 compras en segundos) y compras nocturnas de importe anómalo desde el extranjero en comercios de alto riesgo.
- **Feature store online** (`fraud.features`): por cada transacción calcula nº de transacciones y suma en la última hora, segundos desde la anterior, ratio sobre el importe medio histórico y si el país es inusual. Backends: memoria (tests) o **Redis** (estado compartido entre réplicas).
- **Modelo ML sin *training/serving skew***: el dataset de entrenamiento se construye pasando el flujo simulado **por el mismo feature store** que usa producción → las features de entrenamiento e inferencia son idénticas por construcción.
- **Detector** (`fraud.detector`): consume del topic `transactions`, puntúa y, sobre el umbral configurable, **persiste la alerta con explicación** (`importe_anomalo(x12 sobre su media)`, `rafaga_transacciones(7 en 1h)`, `pais_inusual(NG)`, `horario_nocturno`…) y la publica en `fraud-alerts` con un **outbox transaccional** (`fraud.outbox`): la alerta y su mensaje se guardan en la misma transacción y el mensaje solo se da por publicado cuando Kafka confirma la entrega (idempotente por `tx_id`; al menos una vez en el tópico).
- **API de operación** (`fraud.api`): `GET /alerts` (filtros por tarjeta y score), `GET /alerts/{id}`, `GET /stats` (top tarjetas), `POST /score` (scoring bajo demanda; sus alertas también salen a `fraud-alerts`, por el outbox) y `GET /model/info`.

## 🏗️ Arquitectura

```
 simulador ──▶ Kafka [transactions] ──▶ detector ──┬─▶ PostgreSQL (alertas + razones + outbox)
 (perfiles                                │        ├─▶ Kafka [fraud-alerts] (desde el outbox) ─▶ (SIEM/notificador)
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

Arranca: Kafka (imagen oficial `apache/kafka`, KRaft, sin Zookeeper; los tópicos se crean al vuelo con 3 particiones), `trainer` (entrena el modelo y termina), `simulator` (~5 tx/s), `detector`, `api` (http://localhost:8040, docs en `/docs`), Redis y PostgreSQL.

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
| `FRAUD_SCHEMA_TURN_TIMEOUT_SECONDS` | `120` | En PostgreSQL, segundos que un arranque espera como mucho a que otro proceso termine de crear o ajustar el esquema (la API y el detector arrancan a la vez; ver «Publicación de alertas»); pasado ese tiempo el arranque falla y Compose lo reintenta. `0` = esperar sin límite |
| `FRAUD_ALERT_THRESHOLD` | `0.80` | Umbral de alerta (trade-off precisión/recall) |
| `FRAUD_DLQ_TOPIC` | *(vacía)* | Tópico dead-letter para los mensajes que el detector descarta (inválidos o con un fallo permanente). Vacía = solo se descartan |
| `FRAUD_OUTBOX_SWEEP_INTERVAL_SECONDS` | `5` | Intervalo entre barridos de las alertas pendientes del outbox; tras un fallo de Kafka se dobla con cada fallo seguido, hasta 60 s (o el propio intervalo, si es mayor) |
| `FRAUD_OUTBOX_BATCH_SIZE` | `100` | Alertas pendientes que publica como mucho cada barrido (si llena el lote, el siguiente no espera) |
| `FRAUD_OUTBOX_PUBLISH_TIMEOUT_SECONDS` | `10` | Espera máxima a que Kafka confirme la entrega de cada alerta (60 como mucho). Es también el plazo de cada barrido, que pasado ese tiempo no empieza otra fila: un barrido no bloquea el consumo más de unas dos veces este valor, lejos de `max.poll.interval.ms` (300 s). Y es el `message.timeout.ms` del productor del detector: lo que Kafka no confirma en ese tiempo se descarta y ya no se entrega después (se espera ese veredicto de librdkafka, como mucho 1,5 s más) |
| `FRAUD_SCORE_API_PUBLICA_ALERTAS` | `true` | `POST /score` guarda con cada alerta su mensaje para `fraud-alerts` en el outbox, en la misma transacción, y lo publica el relay del detector (la API no conecta con Kafka). `false`: sus alertas solo se guardan, salvo que su transacción llegue después por Kafka |
| `FRAUD_OUTBOX_RETENTION_HOURS` | `168` | Horas que se conservan las filas ya publicadas del outbox como registro de lo enviado; el relay del detector borra las más antiguas como mucho una vez por hora y en lotes acotados. `0` = conservarlas siempre |
| `FRAUD_SIMULATOR_RATE_TPS` | `5.0` | Ritmo del simulador |

## ✅ Tests automatizados

```bash
make install && make test
```

Cobertura: simulador (reproducibilidad, proporción de fraude, orden temporal), feature store (ventana de 1 h, primera transacción, país inusual, vector canónico, razones), modelo (**gate de calidad: AUC > 0.90 y AP > 0.5**, `ensure_model` idempotente) y **detector end-to-end con bus en memoria**: el tráfico normal produce < 10 % de alertas, un episodio de fraude inyectado dispara alerta con persistencia y razones, idempotencia por `tx_id`, tolerancia a campos extra, clasificación de fallos (transitorios o sistémicos frente a permanentes), dead-letter con confirmación de entrega y **outbox de alertas** (escritura atómica de alerta y mensaje, `published_at` solo tras la confirmación de Kafka, reintento con backoff tras un fallo, caída entre el commit y la entrega, reentregas sin duplicados, orden de creación y lotes, clave `card_id` y filas pendientes de antes con su clave, alertas de `POST /score` que publica el relay del detector sin que la API toque Kafka ni se dupliquen al llegar por Kafka, `message.timeout.ms` del productor del detector, purga por lotes de las publicadas antiguas sin tocar las pendientes). API completa incluida. Sin Kafka/Redis/Postgres en tests: suite en ~1 s.

Las pruebas del esquema sobre una tabla de la versión anterior y de la purga con varias réplicas también tienen variante PostgreSQL (`tests/test_db.py`): se ejecutan si `FRAUD_TEST_POSTGRES_URL` apunta a una base de datos desechable (cada prueba usa un esquema propio y lo borra) y, si no, se saltan (en GitHub las ejecuta el job `postgres` de `ci.yml`, con un servicio `postgres:16-alpine`):

```bash
docker run -d --rm --name fraud-pg-tests -e POSTGRES_PASSWORD=fraud -p 127.0.0.1:55440:5432 postgres:16-alpine
FRAUD_TEST_POSTGRES_URL=postgresql+psycopg://postgres:fraud@127.0.0.1:55440/postgres pytest -v tests/test_db.py
```

## 🔁 CI/CD (GitHub Actions)

- **`ci.yml`**: en cada push/PR invoca el workflow reutilizable [`python-ci`](https://github.com/jaisato/.github/blob/main/.github/workflows/python-ci.yml) de `jaisato/.github`: `ruff` + `pytest` + build Docker de validación. El fichero contiene las entradas propias del repo (versión de Python, comando de instalación, flags) y un job propio, `postgres`, que levanta `postgres:16-alpine` como servicio y ejecuta solo `tests/test_db.py` con `FRAUD_TEST_POSTGRES_URL`: las pruebas de PostgreSQL que el `pytest` del reutilizable se salta (alrededor de un minuto).
- **`deploy.yml`** (tag `vX.Y.Z`): build+push a **GHCR** → túnel **WireGuard** → SSH al VPS netcup → `deploy.sh` (pull, up, smoke test `/health`, rollback automático). **Una sola imagen** para `api`, `detector`, `trainer` y `simulator` (distinto comando).

## 🏭 Despliegue a producción (VPS netcup + VPN)

Guía completa: [`deploy/DESPLIEGUE_NETCUP.md`](deploy/DESPLIEGUE_NETCUP.md). Resumen: `setup-vps.sh` → peers WireGuard → login GHCR → `/opt/frauddetect-streaming` + `.env` (password Postgres, umbral) → `git tag v1.0.0 && git push --tags`. La API solo es accesible por la VPN (Caddy TLS) y exige la cabecera `X-API-Key` (`FRAUD_API_KEY`, obligatoria en producción) en todo salvo `/health`; Kafka/Redis/Postgres jamás se exponen. El simulador en producción se activa solo para demos: `docker compose -f docker-compose.prod.yml --profile demo up -d simulator`. Escalar el detector: `--scale detector=3` (mismo `group.id` de Kafka → reparto de las 3 particiones; estado compartido en Redis). Quien publique en `transactions` debe usar el `card_id` como clave, como hace el simulador: así todas las transacciones de una tarjeta van a la misma partición y las procesa una sola réplica, en orden (sin clave, una transacción anterior procesada después contaba 0 s desde la «última» y podía disparar una alerta falsa).

## 🧠 Decisiones de diseño

- ***Ports & adapters* en serio**: `MessageBus` y `FeatureStore` son protocolos; los tests ejercitan el detector real de punta a punta en memoria. Cambiar Kafka por RabbitMQ o Redis Streams es un adaptador nuevo, no un rediseño.
- **Mismas features en train y serve**: la matriz de entrenamiento se genera atravesando el feature store online → elimina la principal causa de degradación de modelos de fraude en producción.
- **Alertas explicadas**: el analista recibe *por qué* (reglas legibles) además del score — requisito habitual de cumplimiento en banca.
- **Outbox transaccional para `fraud-alerts`**: ninguna alerta de una transacción consumida se queda sin publicar, aunque Kafka caiga o el proceso muera justo después del commit. El relay va dentro del detector (sin servicio nuevo) y publica al momento o en barridos con backoff. Detalle en [Publicación de alertas](#publicación-de-alertas-outbox-transaccional).
- **Idempotencia por `tx_id`** y fallos clasificados: un mensaje inválido o con un fallo permanente se registra y se descarta (o va al dead-letter) sin parar la partición; un fallo transitorio o sistémico (infraestructura caída, esquema de la BD sin migrar, Redis que rechaza las escrituras) se reintenta y, si persiste, para el detector sin confirmar el offset. Detalle en [Fallos al procesar un mensaje](#fallos-al-procesar-un-mensaje).

## 🗺️ Posibles extensiones

Dashboard Grafana sobre Postgres, reglas duras pre-modelo (listas negras), reentrenamiento programado con datos etiquetados por analistas, detección de drift del score, y particiones de `transactions` dimensionadas para más réplicas del detector (hoy, 3 por defecto).

---
*Proyecto de portfolio orientado a **ML Engineer / Data Engineer (streaming)** en fintech y banca. Licencia MIT.*


### Fallos al procesar un mensaje

La regla: un fallo **permanente** es propio del mensaje (reintentarlo o reiniciar no cambia nada y los demás mensajes sí se pueden procesar), así que el mensaje se descarta; un fallo **transitorio o sistémico** es del entorno o del despliegue y afecta a todos los mensajes, así que se reintenta y, si persiste, se para el detector sin confirmar el offset, y Kafka reentrega los mensajes cuando se arregla. La aplica `es_fallo_transitorio_o_sistemico` (`fraud/detector.py`):

| Tipo | Ejemplos | Qué hace |
|---|---|---|
| Mensaje inválido | `ValidationError`, un JSON que no es objeto | Log sin valores y descarte; el offset se guarda. |
| Transitorio | Conexión o timeout de Redis (`redis.ConnectionError`, `redis.TimeoutError`); `OperationalError`, `InterfaceError`, `DisconnectionError` y `TimeoutError` (pool) de SQLAlchemy, o una desconexión que SQLAlchemy detecta; `KafkaException` reintentable o fatal; `BufferError` (cola del productor llena); `ConnectionError`, `TimeoutError` y errores de red o DNS; una entrega al dead-letter que Kafka no confirma (`DeliveryError`). | Reintentos a 1, 2 y 4 s. Si persiste, se relanza sin guardar el offset y Compose reinicia el detector; Kafka reentrega el mensaje y el procesado es idempotente por `tx_id`. |
| Sistémico | Esquema de la BD que no corresponde al código: `ProgrammingError` (tabla o columna inexistente, permisos), `NoSuchTableError`, `NoSuchColumnError`. Redis que rechaza todas las escrituras por su estado: memoria llena (`OOM`), réplica de solo lectura tras un failover (`READONLY`), volcado a disco fallido (`MISCONF`), permisos o autenticación (`NOPERM`, `NOAUTH`, `WRONGPASS`), carga del volcado (`LOADING`), script bloqueante (`BUSY`), clúster caído o rehaciendo slots (`CLUSTERDOWN`, `TRYAGAIN`, `MASTERDOWN`). redis-py da unos con subclase propia y otros como `ResponseError` cuyo mensaje empieza por el código, también dentro de MULTI/EXEC (la escritura del feature store). | Igual que un transitorio. No se arregla solo: el detector se queda reiniciándose (visible en los logs) hasta que se corrige (migrar la BD, liberar memoria o promover un primario en Redis...), sin perder mensajes. |
| Fallo permanente | Cualquier otra: un bug ante un payload no previsto, un `DataError` de la BD, un error de datos de Redis como `WRONGTYPE`. (Un estado de tarjeta ilegible en Redis —JSON roto, campos que faltan, tipos o números no finitos— ya no: se registra un aviso y la tarjeta empieza de cero; antes cada transacción suya fallaba aquí hasta que caducara la clave.) | Log de error con el tipo, el `tx_id` y el punto del código (sin el mensaje de la excepción, que puede llevar datos de la tarjeta) y el total de descartes desde el arranque; se descarta, se guarda el offset y se sigue con el siguiente mensaje. |

Antes todo lo que no era de validación se reintentaba y se relanzaba: un fallo determinista de un mensaje reiniciaba el detector en bucle y paraba la partición. Al revés, un esquema sin migrar o un Redis que rechaza las escrituras no pueden contarse como permanentes: con el dead-letter vacío por defecto se descartarían en silencio todas las alertas (o, con Redis, todos los mensajes).

Con `FRAUD_DLQ_TOPIC` definido, cada mensaje descartado (inválido o permanente) se publica en ese tópico como `{"source_topic", "reason": "invalid" | "permanent", "error_type", "errors" (solo inválidos), "payload"}`, con el payload original. El offset del mensaje original solo se guarda cuando Kafka confirma la entrega en el dead-letter (espera 10 s, o `FRAUD_OUTBOX_PUBLISH_TIMEOUT_SECONDS` si es mayor: comparte productor con el outbox y así recibe siempre la respuesta de librdkafka antes de rendirse; con un valor menor, el fallo llega al cumplirse ese plazo): si la entrega falla, no se confirma a tiempo o el dead-letter no está disponible, se trata como fallo transitorio, el mensaje no se confirma y se reentrega tras el reinicio. Por eso la entrega al dead-letter es al menos una vez: un reinicio puede dejar un mensaje repetido en él. Los mensajes que no son JSON los descarta antes el bus y no llegan al dead-letter. Los Kafka de los dos compose tienen activa la auto-creación de tópicos; en otro clúster crea el tópico antes.

Que Kafka no confirme la entrega de una **alerta** no entra en esta tabla: la alerta ya está guardada en el outbox, así que el offset se guarda igual y la publica un barrido posterior (ver la sección siguiente).

### Publicación de alertas (outbox transaccional)

Antes, la alerta se publicaba de forma asíncrona después de guardarla: si la entrega fallaba o el proceso moría tras el commit, la alerta quedaba en PostgreSQL pero no en `fraud-alerts`, y una reentrega no la republicaba porque ya existía. Ahora (`fraud/outbox.py`):

1. **Escritura atómica.** El detector (y también `POST /score`, ver más abajo) guarda la alerta (`alerts`) y su mensaje exacto (`alert_outbox`) en la misma transacción: quedan las dos filas o ninguna. Si esa escritura falla, se trata como cualquier otro fallo del procesado (tabla anterior). Una transacción reentregada no crea otra alerta ni otra fila; si la alerta que encuentra no tenía fila (es de antes del outbox, de `POST /score` con `FRAUD_SCORE_API_PUBLICA_ALERTAS=false` o de una API de la versión anterior durante un despliegue), se la crea para que también se publique. La tabla la crea `create_all` al arrancar, sin migraciones; las alertas anteriores al despliegue no tienen fila y solo se publican si su transacción se vuelve a consumir. En PostgreSQL, cada proceso crea y ajusta el esquema por turno, bajo un bloqueo consultivo (`pg_advisory_xact_lock` con una clave fija de la aplicación): la API y el detector arrancan a la vez en el primer `docker compose up` y, sin el turno, los dos veían la base de datos vacía y el segundo fallaba al registrar las tablas que el primero acababa de crear (Compose lo reiniciaba). Con el turno libre cuesta una consulta; si otro lo tiene, se espera a que termine (como mucho `FRAUD_SCHEMA_TURN_TIMEOUT_SECONDS`, 120 s por defecto; después el arranque falla y Compose lo reintenta; con `0` se espera sin límite) y entonces ya no hay nada que crear. Una tabla de una versión anterior se ajusta al arrancar (`ajustar_esquema`, en `fraud/db.py`): cada ajuste mira antes el catálogo y solo actúa si hace falta, así que es idempotente y varias réplicas pueden arrancar a la vez. El primero: si la tabla es de cuando la clave era el `tx_id` (`message_key VARCHAR(36)`), en PostgreSQL se amplía a `VARCHAR(40)`, el ancho de un `card_id`; no reescribe la tabla (solo cambia el catálogo), pero pide un bloqueo exclusivo, y mientras lo espera las escrituras en la tabla esperan detrás: cada intento lo espera como mucho 2 s y, si no llega, se reintenta tras una pausa al azar, hasta 10 veces; después el servicio no arranca y Compose lo reintenta. SQLite no aplica la longitud de `VARCHAR` y no necesita nada. El segundo crea, si falta, el índice de la purga (ver más abajo).
2. **Relay dentro del detector**, en el mismo hilo que el consumidor y sin servicio nuevo. Publica las filas pendientes en orden de creación (`id`), cada una en su transacción: la bloquea, la publica con su clave esperando el informe de entrega de Kafka y solo entonces marca `published_at`. Si una falla, anota `attempts`, `last_attempt_at` y `last_error` y se detiene: ninguna adelanta a la que falló. Se ejecuta:
   - justo después del commit de cada alerta, si no hay fallos recientes (milisegundos con Kafka sano; esa espera solo la pagan las transacciones que generan alerta);
   - en barridos al arrancar (lo que quedó pendiente de una caída), tras cada mensaje y en los `poll()` vacíos, cada `FRAUD_OUTBOX_SWEEP_INTERVAL_SECONDS` y con `FRAUD_OUTBOX_BATCH_SIZE` filas como mucho; si llena el lote, el siguiente barrido no espera.

   Pasados `FRAUD_OUTBOX_PUBLISH_TIMEOUT_SECONDS` un barrido no empieza otra fila (el resto, en el siguiente), así que, aunque Kafka confirme muy despacio, no retiene el consumo más de unas dos veces ese tiempo.
3. **Kafka caído: el detector sigue consumiendo.** La alerta ya está a salvo en PostgreSQL, así que no poder publicarla no es motivo para parar (al contrario que el dead-letter, cuyo mensaje solo existe en Kafka y por eso sí para el detector). Tras el primer fallo deja de publicar al momento, porque cada intento bloquearía el consumo hasta `FRAUD_OUTBOX_PUBLISH_TIMEOUT_SECONDS`, y los barridos se espacian: el intervalo y el doble con cada fallo seguido, hasta 60 s. Las alertas se acumulan como pendientes y salen en orden en el primer barrido que funcione. Un fallo de la BD durante un barrido tampoco para el detector (se reintenta igual); guardar la alerta, en cambio, sigue la política de la tabla anterior.
4. **Varias réplicas.** En PostgreSQL la fila se toma con `SELECT … FOR UPDATE SKIP LOCKED`: dos detectores que barren a la vez se reparten las pendientes en lugar de publicar las mismas. El orden se mantiene dentro de cada réplica; entre réplicas no hay orden global: dos alertas de la misma tarjeta que publiquen réplicas distintas pueden llegar a su partición en cualquier orden (`created_at` permite reordenarlas). SQLite (desarrollo) no bloquea filas: con varias réplicas sobre el mismo fichero una alerta podría publicarse dos veces.

**Clave `card_id`: orden por tarjeta.** El mensaje se publica con el `card_id` como clave de Kafka, así que todas las alertas de una tarjeta van a la misma partición de `fraud-alerts` y un consumidor las lee en el orden en que se publicaron (el de creación mientras publique un solo detector; con varias réplicas, ver el punto 4). Hasta ahora la clave era el `tx_id`: las filas que sigan pendientes al desplegar salen con esa clave, la que se les dio al escribirlas. `fraud-alerts` no debe ser un tópico compactado: con `cleanup.policy=compact` solo quedaría la última alerta de cada tarjeta (el que crea la auto-creación de tópicos usa `delete`).

**Entrega al menos una vez.** Una alerta puede llegar repetida a `fraud-alerts` si el proceso muere entre la confirmación de Kafka y el commit de `published_at`. Tras una caída de Kafka, en cambio, ya casi nunca: el productor del detector tiene `message.timeout.ms` igual a `FRAUD_OUTBOX_PUBLISH_TIMEOUT_SECONDS`, así que la copia de un intento que vence el plazo ya no se queda en la cola local: librdkafka la descarta (lo comprueba cada segundo) y `publish_and_wait` espera ese veredicto, como mucho 1,5 s más que el plazo, en lugar de rendirse con la copia aún en la cola (si en ese margen resulta entregada, cuenta como publicada). Con los 5 min por defecto de librdkafka, cada intento fallido de la caída dejaba la suya y se entregaban todas al volver Kafka, además del reintento que sí se confirmaba. Solo puede repetirse la copia que ya iba en camino al broker cuando venció el plazo: librdkafka la da por fallida, pero el broker puede haberla escrito. librdkafka solo exige que `message.timeout.ms` supere a `linger.ms` si `linger.ms` se configura (no se configura, y librdkafka lo baja si hace falta); `delivery.timeout.ms` es un alias del mismo valor. El simulador, que publica sin esperar ni reintentar, conserva el de librdkafka. **Los consumidores de `fraud-alerts` deben deduplicar por `event_id`** (UUID estable derivado del `tx_id`) o por el `tx_id` del mensaje; la clave ya no sirve para eso, porque es la de la tarjeta.

El mensaje es compatible con el anterior: los mismos campos y tres nuevos (`event_id`, `alert_id` —el de `GET /alerts/{id}`— y `created_at`):

```json
{"tx_id": "…", "card_id": "card-00042", "score": 0.97,
 "reasons": ["importe_anomalo(x11.3 sobre su media)", "pais_inusual(RO)"],
 "event_id": "c9bee9c7-0b57-53f5-a136-9a1c7cdf0011", "alert_id": "…",
 "created_at": "2026-11-03T09:25:20.426010+00:00"}
```

Para ver las alertas pendientes de publicar (en producción, con `-f docker-compose.prod.yml`):

```bash
docker compose exec postgres psql -U fraud -d fraud -c "SELECT id, tx_id, created_at, attempts, last_attempt_at, last_error FROM alert_outbox WHERE published_at IS NULL ORDER BY id;"
```

**Purga de las publicadas.** Las filas publicadas se conservan `FRAUD_OUTBOX_RETENTION_HOURS` (una semana por defecto) como registro de lo enviado y después las borra el relay del detector, sin tareas aparte: al arrancar y luego como mucho una vez por hora, tras un barrido. Cada purga borra como mucho 10 lotes de 1000 filas, cada lote en su transacción (`SELECT id … ORDER BY published_at LIMIT 1000 FOR UPDATE SKIP LOCKED` y el `DELETE` de esos `id`), así que no retiene el consumo más que unas decenas de milisegundos por lote; si llena los 10, sigue en el siguiente barrido en lugar de esperar una hora. Solo entran las filas con `published_at` anterior a la retención: una pendiente nunca, por antigua que sea. Para no recorrer la tabla, la consulta usa un índice parcial de las publicadas por `published_at` (`ix_alert_outbox_publicadas`): lo crea `create_all` en una tabla nueva y, en una de antes, `ajustar_esquema` al arrancar, con `CREATE INDEX IF NOT EXISTS` (PostgreSQL y SQLite) y solo si el catálogo dice que falta. Construirlo bloquea las escrituras en la tabla mientras dura (milisegundos con las filas de unos días; si fueran muchas más, se puede crear antes a mano con `CREATE INDEX CONCURRENTLY` y el mismo nombre), y el bloqueo se espera como el del `ALTER`. Se eligió el índice frente a borrar por rangos de `id` porque encuentra exactamente las filas a borrar, aunque haya pendientes antiguas intercaladas o filas publicadas fuera de orden por varias réplicas, a cambio de una entrada de índice por fila publicada. Con varias réplicas, la purga bloquea con `SKIP LOCKED` solo filas publicadas y los barridos solo pendientes: dos purgas a la vez se reparten las filas, y purgas y barridos nunca se esperan. Un fallo de la purga (la BD caída, por ejemplo) se registra en el log («Outbox: no se pudieron purgar…») y se reintenta en una hora, sin parar el detector ni los barridos. La API no purga. Como una alerta puede quedarse sin fila al purgarse la suya, el detector ya no le crea otra a una alerta más antigua que la retención si su transacción vuelve a llegar (un reproceso del tópico, por ejemplo): ya se publicó y volver a hacerlo la duplicaría; una más reciente que la retención no puede haber perdido su fila, así que, si no la tiene, se le crea como antes. Esto supone una retención fija e igual en la API y en los detectores: si se baja y después se sube, una alerta cuya fila se purgó con la retención corta podría volver a publicarse (los consumidores deduplican por `event_id`). Y una alerta más antigua que la retención que nunca tuvo fila (de antes del outbox o de `POST /score` sin publicar) ya no se publica aunque su transacción llegue.

Una fila que Kafka rechazara siempre bloquearía las posteriores (no debería ocurrir: el mensaje es pequeño y de forma fija); se vería en `last_error` y en el log («Outbox: no se pudo publicar…») y habría que resolverla a mano.

**Alertas de `POST /score`.** La API guarda la alerta y su fila en la misma transacción, igual que el detector, pero no las publica: no conecta con Kafka y su detector embebido no tiene relay (su bus en memoria nunca marca una fila como publicada). Las publica el relay de cualquier detector, que barre todas las pendientes en orden de creación: al momento si acaba de guardar otra alerta y, si no, en el siguiente barrido (`FRAUD_OUTBOX_SWEEP_INTERVAL_SECONDS` como mucho). Para eso la API y el detector comparten la base de datos, como en los dos compose; sin detector (por ejemplo con `make run`) las filas se quedan pendientes. Si después llega por Kafka la misma transacción, el detector encuentra la alerta con su fila y no la duplica ni la vuelve a publicar. Con `FRAUD_SCORE_API_PUBLICA_ALERTAS=false` la API solo guarda la alerta, como antes de este cambio, y si su transacción llega después por Kafka (dentro de la retención, ver la purga) el detector le crea la fila y sale como las demás. Para eso, y para las alertas de antes del outbox, el detector sigue dando su fila a la alerta que encuentra sin ella (`_encolar_si_falta`), también si la API la guarda justo entre su consulta y su commit.

### Actualizaciones concurrentes

El backend en memoria sincroniza sus actualizaciones. Redis usa WATCH/MULTI y reintenta los conflictos para no perder transacciones de una tarjeta. Las pruebas de features y simulador pueden ejecutarse sin entrenar con: PYTHONPATH=src python -m pytest --noconftest tests/test_features.py tests/test_feature_regressions.py tests/test_simulator.py -q.
