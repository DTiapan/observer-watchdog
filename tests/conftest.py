import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.config import get_settings  # noqa: E402
from app.db import init_db  # noqa: E402


@pytest.fixture()
def settings(tmp_path, monkeypatch):
    monkeypatch.setenv("OBSERVER_DB", str(tmp_path / "test.db"))
    monkeypatch.delenv("WEBHOOK_URL", raising=False)
    s = get_settings()
    init_db(s.db_path)
    return s


@pytest.fixture()
def client(settings):
    from fastapi.testclient import TestClient
    from app.main import app
    with TestClient(app) as c:
        yield c
