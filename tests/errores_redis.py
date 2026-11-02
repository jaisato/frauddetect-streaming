"""Errores de Redis tal como los entrega redis-py, para los tests del detector.

Se construyen con el parser real de redis-py a partir de la respuesta de error del
servidor: si una version nueva cambia la clase o el mensaje, los tests lo detectan.
"""

import pytest

# Redis rechaza todas las escrituras (o todos los comandos) por su propio estado.
RECHAZAN_ESCRITURAS = [
    "OOM command not allowed when used memory > 'maxmemory'.",
    "READONLY You can't write against a read only replica.",
    "MISCONF Redis is configured to save RDB snapshots, but it's currently unable to "
    "persist to disk.",
    "NOAUTH Authentication required.",
    "WRONGPASS invalid username-password pair or user is disabled.",
    "LOADING Redis is loading the dataset in memory",
    "BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSCRIPT.",
    "CLUSTERDOWN The cluster is down",
    "TRYAGAIN Multiple keys request during rehashing of slot",
    "MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.",
    "NOPERM User default has no permissions to run the 'set' command",
]
# Errores ligados a la clave o al comando concreto: fallo permanente del mensaje.
ERRORES_DE_DATOS = [
    "WRONGTYPE Operation against a key holding the wrong kind of value",
    "BUSYKEY Target key name already exists.",
    "ERR value is not an integer or out of range",
]


def codigo(linea: str) -> str:
    return linea.split(" ", 1)[0]


def error_redis(linea: str, *, cluster: bool = False, en_pipeline: bool = False) -> Exception:
    """La excepcion que da redis-py ante esa respuesta de error del servidor."""
    if cluster:
        parser_cls = pytest.importorskip("redis.cluster").ClusterParser
    else:
        parser_cls = pytest.importorskip("redis.connection").DefaultParser
    exc = parser_cls(socket_read_size=65536).parse_error(linea)
    if en_pipeline:
        # Dentro de MULTI/EXEC, como la escritura de RedisFeatureStore, redis-py
        # antepone al mensaje el comando que fallo.
        pipeline = pytest.importorskip("redis.client").Pipeline
        pipeline.annotate_exception(None, exc, 1, ("SET", "fraud:card:x", "{}", "EX", 604800))
    return exc
