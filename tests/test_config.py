from pathlib import Path

import pytest

from de_fomc_media_stocks_databricks.config import get_settings
from de_fomc_media_stocks_databricks.errors import ConfigError

pytestmark = pytest.mark.usefixtures("isolated_settings")


def test_defaults() -> None:
    settings = get_settings()
    assert settings.app_env == "dev"
    assert settings.log_level == "INFO"


def test_env_var_overrides_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("APP_ENV", "prod")
    assert get_settings().app_env == "prod"


def test_dotenv_file_is_read(tmp_path: Path) -> None:
    (tmp_path / ".env").write_text("LOG_LEVEL=DEBUG\n", encoding="utf-8")
    assert get_settings().log_level == "DEBUG"


def test_app_env_is_case_insensitive(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("APP_ENV", "PROD")
    assert get_settings().app_env == "prod"


def test_log_level_is_case_insensitive(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LOG_LEVEL", "debug")
    assert get_settings().log_level == "DEBUG"


def test_invalid_value_raises_config_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("APP_ENV", "staging")
    with pytest.raises(ConfigError, match=r"\.env\.example"):
        get_settings()
