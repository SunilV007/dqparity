"""Which platform the code runs on, and what differs between them."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from .errors import ConfigError

_FABRIC_FILES = Path("/lakehouse/default")


@dataclass(frozen=True)
class Platform:
    """Where the code runs, for the records of a run."""

    name: Literal["fabric", "databricks", "local"]
    workspace: str | None
    notebook: str | None
    run_ref: str | None


def detect() -> Platform:
    """Tell which platform this is. Never raises."""
    if os.environ.get("DATABRICKS_RUNTIME_VERSION"):
        run_ref = os.environ.get("DATABRICKS_JOB_RUN_ID")
        return Platform("databricks", os.environ.get("DATABRICKS_HOST"), None, run_ref)
    context = _fabric_context()
    if context is None:
        return Platform("local", None, None, None)
    return Platform(
        "fabric",
        context.get("currentWorkspaceName") or context.get("currentWorkspaceId"),
        context.get("currentNotebookName"),
        context.get("activityId"),
    )


def _fabric_context() -> Mapping[str, Any] | None:
    """The notebook context on Fabric, or None elsewhere."""
    try:
        import notebookutils

        context = notebookutils.runtime.context
        return {
            key: context.get(key)
            for key in ("currentWorkspaceId", "currentWorkspaceName", "currentNotebookName", "activityId")
        }
    except Exception:
        # Outside Fabric the import or the context can fail in many ways, and all of them mean "not Fabric".
        return None


def get_spark(spark: Any = None) -> Any:
    """The given Spark session, else the active one, else a new one on Fabric and Databricks, else None."""
    if spark is not None:
        return spark
    try:
        from pyspark.sql import SparkSession
    except ImportError:
        return None
    active = SparkSession.getActiveSession()
    if active is not None:
        return active
    return None if detect().name == "local" else SparkSession.builder.getOrCreate()


def read_secret(reference: Mapping[str, str]) -> str:
    """Read the secret a config file points to. Messages name the reference, never the value."""
    kind = set(reference) if isinstance(reference, Mapping) else None
    if kind == {"env"}:
        return _from_environment(reference["env"])
    if kind == {"key_vault", "secret"}:
        return _from_key_vault(reference["key_vault"], reference["secret"])
    if kind == {"scope", "key"}:
        return _from_scope(reference["scope"], reference["key"])
    raise ConfigError(
        "A password, secret or token must be a reference, not a value. "
        "Use {env: NAME}, {key_vault: url, secret: name} or {scope: name, key: name}."
    )


def _from_environment(name: str) -> str:
    value = os.environ.get(name)
    if value is None:  # an empty one is allowed: some public servers have a user without a password
        raise ConfigError(f"The environment variable {name} isn't set. Set it, or point the secret somewhere else.")
    return value


def _from_key_vault(vault: str, name: str) -> str:
    if detect().name != "fabric":
        raise ConfigError("A key_vault secret can only be read on Fabric. Use {env: NAME} or {scope: name, key: name}.")
    import notebookutils

    try:
        return notebookutils.credentials.getSecret(vault, name)
    except Exception as error:
        raise ConfigError(
            f"Couldn't read secret {name} from {vault}. Check the names and that you have access. ({error})"
        ) from None


def _from_scope(scope: str, key: str) -> str:
    if detect().name != "databricks":
        raise ConfigError("A scope secret can only be read on Databricks. Use {env: NAME} or a key_vault reference.")
    dbutils = _dbutils()
    try:
        return dbutils.secrets.get(scope, key)
    except Exception as error:
        raise ConfigError(
            f"Couldn't read secret {key} from scope {scope}. Check the names and that you have access. ({error})"
        ) from None


def _dbutils() -> Any:
    try:
        from databricks.sdk.runtime import dbutils
    except ImportError:
        from pyspark.dbutils import DBUtils

        return DBUtils(get_spark())
    return dbutils


def local_path(path: str | Path) -> Path:
    """The path Python's file functions need. On Fabric "Files/..." is in the default lakehouse.

    Without a default lakehouse, and in a session started through the Livy API, its folder is an ordinary one on the
    session's own disk: writing works, and the file is gone with the session. Only the real one holds Tables.
    """
    result = Path(path)
    if result.parts[:1] != ("Files",) and _FABRIC_FILES not in result.parents:
        return result
    if detect().name != "fabric":
        return result
    if not (_FABRIC_FILES / "Tables").is_dir():
        raise ConfigError(
            f"{result.name} can't be read or written in Files, because no lakehouse is attached to this session. "
            "Attach a default lakehouse to the notebook, or use a path outside Files."
        )
    return _FABRIC_FILES / result
