import json
from unittest.mock import MagicMock

import pytest
from redis import WatchError

from fraud.domain import Transaction
from fraud.features import InMemoryFeatureStore, RedisFeatureStore


def tx(timestamp):
    return Transaction(tx_id=str(timestamp), card_id="card", amount=10, country="ES",
                       merchant_category="online", timestamp=timestamp)


def test_zero_timestamp_is_a_real_previous_transaction():
    store = InMemoryFeatureStore()
    store.update_and_get(tx(0))
    assert store.update_and_get(tx(1)).seconds_since_last == 1


def test_redis_conflict_reloads_the_concurrent_update():
    store = object.__new__(RedisFeatureStore)
    store._ttl = 60
    store._client = MagicMock()
    pipe = store._client.pipeline.return_value.__enter__.return_value
    pipe.get.side_effect = [None, json.dumps({
        "recent": [[1, 10]], "hist_count": 1, "hist_sum": 10, "home_country": "ES"
    })]
    pipe.execute.side_effect = [WatchError(), [True]]
    result = store.update_and_get(tx(2))
    assert result.n_tx_1h == 1
    assert pipe.execute.call_count == 2
    state = json.loads(pipe.set.call_args.args[1])
    assert state["hist_count"] == 2
    assert state["hist_sum"] == 20
    assert pipe.set.call_args.kwargs["ex"] == 60


def _redis_store_con(guardado):
    store = object.__new__(RedisFeatureStore)
    store._ttl = 60
    store._client = MagicMock()
    pipe = store._client.pipeline.return_value.__enter__.return_value
    pipe.get.return_value = guardado
    pipe.execute.return_value = [True]
    return store, pipe


@pytest.mark.parametrize(
    "guardado",
    [
        "{no es json",
        json.dumps({"recent": [[1, 10]]}),  # faltan campos
        json.dumps({"recent": [["a", "b"]], "hist_count": 1, "hist_sum": 10,
                    "home_country": "ES"}),  # fallaba después, al comparar
        json.dumps({"recent": [], "hist_count": 1, "hist_sum": 10, "home_country": "ES",
                    "seen": {"2": {"n_tx_1h": 1}}}),  # features incompletas
        json.dumps({"recent": [[1, 1e400]], "hist_count": 1, "hist_sum": 10,
                    "home_country": "ES"}),  # inf
        # Los que daban OverflowError en vez de ValueError, y uno que no es ni eso:
        json.dumps({"recent": [], "hist_count": 1e400, "hist_sum": 10,
                    "home_country": "ES"}),  # int(inf)
        json.dumps({"recent": [[1, 10**400]], "hist_count": 1, "hist_sum": 10,
                    "home_country": "ES"}),  # un entero que no cabe en un float
        json.dumps({"recent": [], "hist_count": 10**400, "hist_sum": 10,
                    "home_country": "ES"}),  # fallaba después, al dividir entre él
        json.dumps({"recent": [], "hist_count": 1, "hist_sum": 10, "home_country": "ES",
                    "seen": {"9": {"n_tx_1h": 10**400, "sum_amount_1h": 1,
                                   "seconds_since_last": 1, "avg_amount_hist": 1,
                                   "is_foreign": False}}}),  # fallaba al puntuar la reentrega
        "[" * 100_000 + "]" * 100_000,  # RecursionError de json
    ],
    ids=["json-roto", "sin-campos", "tipos", "seen-incompleto", "no-finito",
         "contador-no-finito", "entero-enorme", "contador-enorme", "seen-enorme",
         "json-anidado"],
)
def test_un_estado_ilegible_en_redis_se_reinicia_en_vez_de_fallar_siempre(guardado, caplog):
    """Antes cada transacción de la tarjeta fallaba como permanente (y se descartaba)
    hasta que caducara su clave, porque el estado roto nunca se reescribía."""
    store, pipe = _redis_store_con(guardado)
    with caplog.at_level("WARNING", logger="fraud.features"):
        result = store.update_and_get(tx(2))
    assert result.n_tx_1h == 0  # empieza de cero, como una tarjeta nueva
    assert result.seconds_since_last == 86_400.0
    state = json.loads(pipe.set.call_args.args[1])  # el SET sustituye el estado roto
    assert state["hist_count"] == 1 and state["recent"] == [[2.0, 10.0]]
    assert "ilegible" in caplog.text and "tx_id='2'" in caplog.text


def test_un_estado_de_antes_del_campo_seen_sigue_valiendo():
    store, pipe = _redis_store_con(json.dumps(
        {"recent": [[1, 10]], "hist_count": 1, "hist_sum": 10, "home_country": "ES"}
    ))
    result = store.update_and_get(tx(2))
    assert result.n_tx_1h == 1 and result.seconds_since_last == 1
    assert json.loads(pipe.set.call_args.args[1])["hist_count"] == 2


def test_una_transaccion_que_llega_tarde_no_cuenta_las_posteriores():
    """Una compra offline que el terminal sube despues de otras mas nuevas.

    Antes veia la posterior como «anterior» (0 s desde ella: velocidad_extrema) y dentro
    de su ultima hora (n_tx_1h inflado): alerta falsa solo por llegar desordenada.
    """
    store = InMemoryFeatureStore()
    store.update_and_get(tx(1_000))
    store.update_and_get(tx(3_000))
    tarde = store.update_and_get(tx(2_000))
    assert tarde.n_tx_1h == 1  # solo la de t=1000
    assert tarde.seconds_since_last == 1_000
    sin_previas = InMemoryFeatureStore()
    sin_previas.update_and_get(tx(4_000))
    primera = sin_previas.update_and_get(tx(100))
    assert primera.n_tx_1h == 0
    assert primera.seconds_since_last == 86_400.0  # no tiene ninguna anterior


def test_tras_una_transaccion_tardia_el_estado_conserva_las_posteriores_en_orden():
    store = InMemoryFeatureStore()
    for ts in (1_000, 3_000, 2_000):
        store.update_and_get(tx(ts))
    siguiente = store.update_and_get(tx(3_500))
    assert siguiente.n_tx_1h == 3
    assert siguiente.seconds_since_last == 500
    assert [ts for ts, _ in store._states["card"].recent] == [1_000, 2_000, 3_000, 3_500]


def test_redis_tambien_ignora_las_posteriores_de_una_transaccion_tardia():
    store, pipe = _redis_store_con(json.dumps(
        {"recent": [[1_000, 10], [3_000, 10]], "hist_count": 2, "hist_sum": 20,
         "home_country": "ES"}
    ))
    result = store.update_and_get(tx(2_000))
    assert result.n_tx_1h == 1 and result.seconds_since_last == 1_000
    guardado = json.loads(pipe.set.call_args.args[1])["recent"]
    assert guardado == [[1_000.0, 10.0], [2_000.0, 10.0], [3_000.0, 10.0]]


def test_una_tardia_ve_sus_anteriores_aunque_una_en_vivo_haya_llegado_antes():
    """Una rafaga offline de hace dos horas, subida entre compras en vivo.

    Cada compra en vivo podaba el estado a SU ultima hora y borraba la rafaga: la
    siguiente tardia se veia como tarjeta nueva (0 en la hora, 86400 s) y la rafaga no
    contaba. El estado guarda las ultimas MAX_RECENT, no solo la hora de la ultima.
    """
    store = InMemoryFeatureStore()
    ahora = 100_000
    store.update_and_get(tx(ahora - 60))
    for i in range(6):
        tardia = store.update_and_get(tx(ahora - 7_200 + i * 5))
        store.update_and_get(tx(ahora + i))  # en vivo, intercalada
    assert tardia.n_tx_1h == 5  # las cinco anteriores de su rafaga
    assert tardia.seconds_since_last == 5
    en_vivo = store.update_and_get(tx(ahora + 10))
    assert en_vivo.n_tx_1h == 7  # la de hace un minuto y las seis en vivo, no la rafaga
    assert en_vivo.seconds_since_last == 5
