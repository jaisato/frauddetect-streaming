import json
from unittest.mock import MagicMock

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
