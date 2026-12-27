import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest

from dqparity import platforms
from dqparity.errors import ConfigError
from dqparity.platforms import Platform


def module(monkeypatch, name, **members):
    fake = ModuleType(name)
    fake.__dict__.update(members)
    monkeypatch.setitem(sys.modules, name, fake)
    return fake


@pytest.fixture(autouse=True)
def local(monkeypatch):
    """Start every test on a plain machine."""
    monkeypatch.delenv("DATABRICKS_RUNTIME_VERSION", raising=False)
    monkeypatch.setitem(sys.modules, "notebookutils", None)


def fabric(monkeypatch, context=None, **members):
    runtime = SimpleNamespace(context=context if context is not None else {})
    module(monkeypatch, "notebookutils", runtime=runtime, **members)


def test_detects_local():
    assert platforms.detect() == Platform("local", None, None, None)


def test_detects_fabric(monkeypatch):
    fabric(
        monkeypatch,
        {"currentWorkspaceId": "w-id", "currentWorkspaceName": "Sales", "currentNotebookName": "nb", "activityId": "a"},
    )
    assert platforms.detect() == Platform("fabric", "Sales", "nb", "a")


def test_fabric_workspace_falls_back_to_the_id(monkeypatch):
    fabric(monkeypatch, {"currentWorkspaceId": "w-id"})
    assert platforms.detect() == Platform("fabric", "w-id", None, None)


def test_detects_databricks(monkeypatch):
    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "15.4")
    monkeypatch.setenv("DATABRICKS_JOB_RUN_ID", "77")
    monkeypatch.delenv("DATABRICKS_HOST", raising=False)
    assert platforms.detect() == Platform("databricks", None, None, "77")


def test_detect_never_raises(monkeypatch):
    class Broken:
        @property
        def context(self):
            raise RuntimeError("no context")

    module(monkeypatch, "notebookutils", runtime=Broken())
    assert platforms.detect().name == "local"


def session_module(monkeypatch, active):
    builder = SimpleNamespace(getOrCreate=lambda: "created")
    session = SimpleNamespace(getActiveSession=lambda: active, builder=builder)
    module(monkeypatch, "pyspark.sql", SparkSession=session)


def test_get_spark_prefers_the_given_then_the_active_session(monkeypatch):
    session_module(monkeypatch, "active")
    assert platforms.get_spark("given") == "given"
    assert platforms.get_spark() == "active"


def test_get_spark_creates_one_only_on_a_platform(monkeypatch):
    session_module(monkeypatch, None)
    assert platforms.get_spark() is None
    fabric(monkeypatch)
    assert platforms.get_spark() == "created"


def test_get_spark_without_pyspark(monkeypatch):
    monkeypatch.setitem(sys.modules, "pyspark.sql", None)
    assert platforms.get_spark() is None


def test_read_secret_from_the_environment(monkeypatch):
    monkeypatch.setenv("LP_SECRET", "s3cret")
    assert platforms.read_secret({"env": "LP_SECRET"}) == "s3cret"
    monkeypatch.setenv("LP_SECRET", "")  # a user without a password, as some public servers have
    assert platforms.read_secret({"env": "LP_SECRET"}) == ""
    monkeypatch.delenv("LP_SECRET")
    with pytest.raises(ConfigError, match="LP_SECRET isn't set"):
        platforms.read_secret({"env": "LP_SECRET"})


@pytest.mark.parametrize("reference", ["hunter2", {"value": "hunter2"}, {}])
def test_read_secret_refuses_values_without_repeating_them(reference):
    with pytest.raises(ConfigError, match="must be a reference") as caught:
        platforms.read_secret(reference)
    assert "hunter2" not in str(caught.value)


def test_read_secret_from_key_vault(monkeypatch):
    reference = {"key_vault": "https://v.vault.azure.net/", "secret": "pw"}
    with pytest.raises(ConfigError, match="only be read on Fabric"):
        platforms.read_secret(reference)
    fabric(monkeypatch, credentials=SimpleNamespace(getSecret=lambda vault, name: f"{vault}{name}"))
    assert platforms.read_secret(reference) == "https://v.vault.azure.net/pw"


def test_read_secret_reports_a_vault_failure(monkeypatch):
    def refuse(vault, name):
        raise PermissionError("forbidden")

    fabric(monkeypatch, credentials=SimpleNamespace(getSecret=refuse))
    with pytest.raises(ConfigError, match="Couldn't read secret pw"):
        platforms.read_secret({"key_vault": "https://v.vault.azure.net/", "secret": "pw"})


def test_read_secret_from_a_scope(monkeypatch):
    reference = {"scope": "s", "key": "k"}
    with pytest.raises(ConfigError, match="only be read on Databricks"):
        platforms.read_secret(reference)
    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "15.4")
    secrets = SimpleNamespace(get=lambda scope, key: f"{scope}/{key}")
    module(monkeypatch, "databricks.sdk.runtime", dbutils=SimpleNamespace(secrets=secrets))
    assert platforms.read_secret(reference) == "s/k"


def test_dbutils_falls_back_to_pyspark(monkeypatch):
    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "13.3")
    monkeypatch.setitem(sys.modules, "databricks.sdk.runtime", None)
    secrets = SimpleNamespace(get=lambda scope, key: "from pyspark")
    module(monkeypatch, "pyspark.dbutils", DBUtils=lambda spark: SimpleNamespace(secrets=secrets))
    monkeypatch.setattr(platforms, "get_spark", lambda: "session")
    assert platforms.read_secret({"scope": "s", "key": "k"}) == "from pyspark"


def test_local_path(monkeypatch, tmp_path):
    (tmp_path / "Tables").mkdir()
    monkeypatch.setattr(platforms, "_FABRIC_FILES", tmp_path)
    assert platforms.local_path("Files/checks") == Path("Files/checks")
    fabric(monkeypatch)
    assert platforms.local_path("Files/checks") == tmp_path / "Files" / "checks"
    assert platforms.local_path(tmp_path / "Files" / "checks") == tmp_path / "Files" / "checks"
    assert platforms.local_path("other/Files") == Path("other/Files")


@pytest.mark.parametrize("absolute", [False, True])
def test_files_without_a_lakehouse_are_refused_and_not_lost(monkeypatch, tmp_path, absolute):
    monkeypatch.setattr(platforms, "_FABRIC_FILES", tmp_path)
    path = tmp_path / "Files" / "r.html" if absolute else Path("Files/r.html")
    assert platforms.local_path(path) == path  # outside Fabric it is a path like any other
    fabric(monkeypatch)
    with pytest.raises(ConfigError, match=r"^r\.html can't be .* no lakehouse is attached"):
        platforms.local_path(path)
    assert not (tmp_path / "Files").exists()
    assert platforms.local_path(tmp_path.parent / "r.html") == tmp_path.parent / "r.html"
