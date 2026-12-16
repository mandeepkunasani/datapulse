import os
import tempfile

_tmp = tempfile.mkdtemp(prefix="datapulse-test-")
os.environ.update({
    "DATABASE_URL": f"sqlite:///{_tmp}/test.db",
    "LOCAL_LAKE_DIR": f"{_tmp}/lake",
    "SEED_ON_STARTUP": "false",
    "DEMO_STREAMS_AUTOSTART": "false",
    "REDIS_URL": "",
    "KAFKA_ENABLED": "false",
    "MINIO_ENDPOINT": "",
    "AIRFLOW_URL": "",
    "JWT_SECRET": "test-secret",
    "SERVICE_TOKEN": "svc-test",
    "RATE_LIMIT_PER_MINUTE": "100000",
    "AUTH_RATE_LIMIT_PER_MINUTE": "100000",
    "DEMO_FEED_URL": "http://testserver/api/demo/feeds/orders",
})

import pytest  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from app.db import Base, SessionLocal, engine  # noqa: E402
from app.main import app  # noqa: E402


@pytest.fixture(scope="session", autouse=True)
def seeded():
    """Seed the demo workspace and run the three batch pipelines for real (inline, local lake)."""
    import app.connectors.base as cb

    cb.make_client = lambda: TestClient(app)  # the REST demo source calls back into this app
    Base.metadata.create_all(engine)
    from app.services.seed import run_seed

    db = SessionLocal()
    run_seed(db, run_pipelines=True, start_streams=False)
    db.close()
    yield


@pytest.fixture(scope="session")
def client():
    return TestClient(app)


def _login(client, email, pw):
    r = client.post("/api/auth/login", json={"email": email, "password": pw})
    assert r.status_code == 200, r.text
    return {"Authorization": f"Bearer {r.json()['access_token']}"}


@pytest.fixture(scope="session")
def admin_h(client):
    return _login(client, "admin@datapulse.local", "Admin@12345")


@pytest.fixture(scope="session")
def eng_h(client):
    return _login(client, "engineer@datapulse.local", "Engineer@12345")


@pytest.fixture(scope="session")
def analyst_h(client):
    return _login(client, "analyst@datapulse.local", "Analyst@12345")


@pytest.fixture(scope="session")
def viewer_h(client):
    return _login(client, "viewer@datapulse.local", "Viewer@12345")


@pytest.fixture(scope="session")
def finance_h(client):
    return _login(client, "finance@datapulse.local", "Finance@12345")


@pytest.fixture
def db():
    s = SessionLocal()
    yield s
    s.close()
