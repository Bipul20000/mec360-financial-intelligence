"""Typed, side-effect-free MEC360 runtime configuration.

Private dotenv values are read without shell evaluation or global environment mutation.
Explicit process environment values override the local file.
"""

import argparse
import json
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import ClassVar

from dotenv import dotenv_values

DEFAULT_ENV_FILE = Path(".env")
SECRET_NAMES = ("GEMINI_API_KEY", "MEC360_AIRFLOW_PASSWORD", "MEC360_AIRFLOW_TOKEN")


def _boolean(values: Mapping[str, str], name: str, default: bool) -> bool:
    value = values.get(name, str(default)).strip().lower()
    if value in ("true", "1", "yes"):
        return True
    if value in ("false", "0", "no"):
        return False
    raise ValueError(f"{name} must be true or false")


def _integer(values: Mapping[str, str], name: str, default: int, low: int, high: int) -> int:
    try:
        value = int(values.get(name, str(default)))
    except ValueError:
        raise ValueError(f"{name} must be an integer") from None
    if not low <= value <= high:
        raise ValueError(f"{name} must be between {low} and {high}")
    return value


def runtime_values(
    env_file: Path = DEFAULT_ENV_FILE, *, environ: Mapping[str, str] | None = None
) -> dict[str, str]:
    file_values: dict[str, str] = {}
    if env_file.exists():
        if not env_file.is_file() or env_file.is_symlink():
            raise ValueError("Runtime .env must be a regular, non-symlink file")
        file_values = {
            k: v for k, v in dotenv_values(env_file, interpolate=False).items() if v is not None
        }
        if any(file_values.get(name) for name in SECRET_NAMES) and (
            env_file.stat().st_mode & 0o077
        ):
            raise ValueError("Private .env permissions must be 0600 (chmod 600 .env)")
    values = {**file_values, **(os.environ if environ is None else environ)}
    return values


@dataclass(frozen=True, slots=True)
class WarehouseSettings:
    """Validate SQL identifiers before embedding them in warehouse queries."""

    EXAMPLE_PROJECT: ClassVar[str] = "mec360-example"
    project: str = EXAMPLE_PROJECT
    dataset: str = "mec360"
    location: str = "US"
    metabase_database_id: int = 2

    @classmethod
    def load(
        cls, env_file: Path = DEFAULT_ENV_FILE, *, environ: Mapping[str, str] | None = None
    ) -> "WarehouseSettings":
        values = runtime_values(env_file, environ=environ)
        project = values.get("MEC360_GCP_PROJECT", "").strip() or cls.EXAMPLE_PROJECT
        dataset = values.get("MEC360_BQ_DATASET", "mec360").strip()
        location = values.get("MEC360_BQ_LOCATION", "US").strip()
        if not re.fullmatch(r"[a-z][a-z0-9-]{4,28}[a-z0-9]", project):
            raise ValueError("Invalid MEC360_GCP_PROJECT")
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,1023}", dataset):
            raise ValueError("Invalid MEC360_BQ_DATASET")
        if not re.fullmatch(r"[A-Za-z0-9-]{2,64}", location):
            raise ValueError("Invalid MEC360_BQ_LOCATION")
        return cls(
            project,
            dataset,
            location,
            _integer(values, "MEC360_METABASE_DATABASE_ID", 2, 1, 2147483647),
        )


@dataclass(frozen=True, slots=True)
class Settings:
    gemini_api_key: str = field(default="", repr=False)
    gemini_model: str = ""
    airflow_username: str = "admin"
    airflow_password: str = field(default="", repr=False)
    airflow_token: str = field(default="", repr=False)
    enable_gemini: bool = False
    enable_cloud: bool = False
    monitor_interval: int = 300
    grace_minutes: int = 60
    max_reports: int = 2
    daily_limit: int = 10
    rca_rules_first: bool = False
    enable_operations: bool = False

    @classmethod
    def load(
        cls, env_file: Path = DEFAULT_ENV_FILE, *, environ: Mapping[str, str] | None = None
    ) -> "Settings":
        values = runtime_values(env_file, environ=environ)
        return cls(
            gemini_api_key=values.get("GEMINI_API_KEY", "").strip(),
            gemini_model=values.get("MEC360_GEMINI_MODEL", "").strip().removeprefix("models/"),
            airflow_username=values.get("MEC360_AIRFLOW_USERNAME", "admin").strip(),
            airflow_password=values.get("MEC360_AIRFLOW_PASSWORD", ""),
            airflow_token=values.get("MEC360_AIRFLOW_TOKEN", "").strip(),
            enable_gemini=_boolean(values, "MEC360_ENABLE_GEMINI", False),
            enable_cloud=_boolean(values, "MEC360_ENABLE_CLOUD", False),
            monitor_interval=_integer(values, "MEC360_MONITOR_INTERVAL", 300, 30, 600),
            grace_minutes=_integer(values, "MEC360_GRACE_MINUTES", 60, 0, 1440),
            max_reports=_integer(values, "MEC360_MAX_REPORTS", 2, 0, 10),
            daily_limit=_integer(values, "MEC360_GEMINI_DAILY_LIMIT", 10, 0, 10),
            rca_rules_first=_boolean(values, "MEC360_RCA_RULES_FIRST", False),
            enable_operations=_boolean(values, "MEC360_ENABLE_OPERATIONS", False),
        )

    def require_gemini(self) -> tuple[str, str]:
        if not self.gemini_api_key or not re.fullmatch(r"[a-zA-Z0-9._-]+", self.gemini_model):
            raise ValueError("Set GEMINI_API_KEY and MEC360_GEMINI_MODEL in private .env")
        return self.gemini_api_key, self.gemini_model

    def status(self) -> dict:
        """Safe readiness report; never serialize the dataclass or credentials."""
        return {
            "gemini_key_configured": bool(self.gemini_api_key),
            "gemini_model": self.gemini_model or None,
            "gemini_enabled": self.enable_gemini,
            "cloud_enabled": self.enable_cloud,
            "airflow_username": self.airflow_username,
            "airflow_password_configured": bool(self.airflow_password),
            "airflow_token_configured": bool(self.airflow_token),
            "monitor_interval_seconds": self.monitor_interval,
            "grace_minutes": self.grace_minutes,
            "max_reports_per_poll": self.max_reports,
            "gemini_daily_limit": self.daily_limit,
            "rca_rules_first": self.rca_rules_first,
            "operations_enabled": self.enable_operations,
        }


def main() -> None:
    parser = argparse.ArgumentParser(description="Check configuration without exposing secrets")
    parser.add_argument("--env-file", type=Path, default=DEFAULT_ENV_FILE)
    args = parser.parse_args()
    try:
        config = Settings.load(args.env_file)
        if config.enable_gemini:
            config.require_gemini()
    except (ValueError, OSError) as exc:
        parser.error(str(exc))
    print(json.dumps(config.status(), indent=2))


if __name__ == "__main__":
    main()
