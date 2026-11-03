"""Logging estructurado en JSON."""

import json
import logging
import os
import sys
import traceback
from datetime import datetime, timezone


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False)


def configure_logging(level: str = "INFO") -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(level.upper())


def origen(exc: BaseException) -> str:
    """Fichero:linea del codigo propio mas interno por el que paso la excepcion.

    Senala donde fallo sin registrar el mensaje de la excepcion, que puede llevar
    valores de la transaccion (los parametros SQL de un DataError, por ejemplo).
    """
    frames = traceback.extract_tb(exc.__traceback__)
    propios = [f for f in frames if f"{os.sep}fraud{os.sep}" in f.filename]
    if not frames:
        return "?"
    frame = (propios or frames)[-1]
    return f"{os.path.basename(frame.filename)}:{frame.lineno}"
