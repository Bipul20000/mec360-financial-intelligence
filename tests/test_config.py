import os
from datetime import date

import httpx
import pytest

from mec360.config import Settings, WarehouseSettings
from mec360.watchdog import airflow_observation, authenticate_airflow


def test_private_dotenv_and_environment_override(tmp_path, monkeypatch):
    path = tmp_path / ".env"
    path.write_text(
        "GEMINI_API_KEY='test-private-key'\n"
        "MEC360_GEMINI_MODEL=models/test-model\n"
        "MEC360_AIRFLOW_PASSWORD='test-$literal-password'\n"
        "MEC360_MONITOR_INTERVAL=120\n"
        "MEC360_ENABLE_GEMINI=true\n"
    )
    path.chmod(0o600)
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    settings = Settings.load(path, environ={"MEC360_MONITOR_INTERVAL": "60"})
    assert settings.require_gemini() == ("test-private-key", "test-model")
    assert settings.airflow_password == "test-$literal-password"
    assert settings.monitor_interval == 60 and settings.enable_gemini
    assert "test-private-key" not in repr(settings)
    assert "test-$literal-password" not in repr(settings)
    assert "test-private-key" not in str(settings.status())
    assert os.getenv("GEMINI_API_KEY") is None


def test_config_override_credentials_does_not_mutate_environment(tmp_path):
    path = tmp_path / ".env"
    path.write_text("GEMINI_API_KEY=local-test\nMEC360_GEMINI_MODEL=test-model\n")
    path.chmod(0o600)
    settings = Settings.load(path, environ={"GEMINI_API_KEY": "override-test"})
    assert settings.require_gemini()[0] == "override-test"


def test_config_rejects_public_secrets_and_invalid_limits(tmp_path):
    path = tmp_path / ".env"
    path.write_text("GEMINI_API_KEY=test-secret\n")
    path.chmod(0o644)
    with pytest.raises(ValueError, match="permissions"):
        Settings.load(path, environ={})
    path.chmod(0o600)
    with pytest.raises(ValueError, match="MEC360_GEMINI_DAILY_LIMIT"):
        Settings.load(path, environ={"MEC360_GEMINI_DAILY_LIMIT": "11"})


def test_gemini_disabled_by_default_and_missing_key_fails(tmp_path):
    settings = Settings.load(tmp_path / ".env", environ={})
    assert not settings.enable_gemini
    with pytest.raises(ValueError, match="GEMINI_API_KEY"):
        settings.require_gemini()


def test_airflow_in_memory_login_and_auth_failure():
    def handler(request):
        if request.url.path == "/auth/token":
            return httpx.Response(200, json={"access_token": "synthetic-test-token"})
        return httpx.Response(401)

    with httpx.Client(base_url="http://test", transport=httpx.MockTransport(handler)) as client:
        assert authenticate_airflow(client, "admin", "test-password")
        assert client.headers["Authorization"] == "Bearer synthetic-test-token"
        result = airflow_observation(client, date(2026, 12, 28))
    assert result["airflow_auth_required"]
    assert not result["run_lookup_complete"]
    assert result["runs"] == []


def test_portable_warehouse_config(tmp_path):
    path = tmp_path / ".env"
    assert WarehouseSettings.load(path, environ={}).project == WarehouseSettings.EXAMPLE_PROJECT
    path.write_text(
        "MEC360_GCP_PROJECT=test-project-123\n"
        "MEC360_BQ_DATASET=finance_test\n"
        "MEC360_METABASE_DATABASE_ID=7\n"
    )
    config = WarehouseSettings.load(path, environ={"MEC360_GCP_PROJECT": "other-project-123"})
    assert config.project == "other-project-123"
    assert config.dataset == "finance_test"
    assert config.metabase_database_id == 7


@pytest.mark.parametrize(
    "name,value",
    [
        ("MEC360_GCP_PROJECT", "bad`project"),
        ("MEC360_BQ_DATASET", "bad.dataset"),
        ("MEC360_BQ_LOCATION", "bad location"),
        ("MEC360_METABASE_DATABASE_ID", "0"),
    ],
)
def test_invalid_warehouse_config_rejected(tmp_path, name, value):
    with pytest.raises(ValueError, match=name):
        WarehouseSettings.load(tmp_path / ".env", environ={name: value})
