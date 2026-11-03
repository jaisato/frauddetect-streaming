import os
import uuid

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url

from fraud.bus import InMemoryBus
from fraud.config import Settings
from fraud.db import build_session_factory
from fraud.detector import FraudDetector
from fraud.features import InMemoryFeatureStore
from fraud.model import load, train


@pytest.fixture(scope="session")
def model_dir(tmp_path_factory) -> str:
    """Entrena una vez un modelo pequeno para toda la sesion de tests."""
    path = tmp_path_factory.mktemp("models")
    train(str(path), n_events=4000, seed=7)
    return str(path)


@pytest.fixture()
def detector(model_dir, tmp_path):
    settings = Settings(
        environment="test",
        model_dir=model_dir,
        database_url=f"sqlite:///{tmp_path}/fraud.db",
        bus_backend="memory",
        feature_store_backend="memory",
    )
    model, _ = load(model_dir)
    bus = InMemoryBus()
    det = FraudDetector(
        model=model,
        feature_store=InMemoryFeatureStore(),
        bus=bus,
        session_factory=build_session_factory(settings.database_url),
        settings=settings,
    )
    return det, bus


@pytest.fixture()
def client(model_dir, tmp_path):
    from fraud.api.main import create_app

    settings = Settings(
        environment="test",
        model_dir=model_dir,
        database_url=f"sqlite:///{tmp_path}/fraud_api.db",
        bus_backend="memory",
        feature_store_backend="memory",
    )
    app = create_app(settings)
    with TestClient(app) as c:
        yield c


@pytest.fixture()
def postgres_url():
    """URL de un esquema PostgreSQL vacio, propio de la prueba y que se borra al acabar.

    Solo con FRAUD_TEST_POSTGRES_URL (p. ej. postgresql+psycopg://u:p@localhost/db);
    sin ella la prueba se salta: la suite normal no necesita PostgreSQL.
    """
    base = os.environ.get("FRAUD_TEST_POSTGRES_URL")
    if not base:
        pytest.skip("sin FRAUD_TEST_POSTGRES_URL")
    esquema = f"prueba_{uuid.uuid4().hex[:12]}"
    admin = create_engine(base)
    with admin.begin() as conn:
        conn.execute(text(f"CREATE SCHEMA {esquema}"))
    url = make_url(base).update_query_dict({"options": f"-csearch_path={esquema}"})
    try:
        yield url.render_as_string(hide_password=False)
    finally:
        with admin.begin() as conn:
            conn.execute(text(f"DROP SCHEMA {esquema} CASCADE"))
        admin.dispose()
