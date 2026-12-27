"""Keeps the README and the examples true: what they show has to load, parse and exist."""

from __future__ import annotations

import ast
import inspect
import json
import re
from pathlib import Path
from typing import Any

import pytest
import yaml

import dqparity
from dqparity import config
from dqparity.errors import ConfigError
from dqparity.model import ConnectionSpec, Settings

ROOT = Path(__file__).parents[2]
EXAMPLES = ROOT / "examples"
NOTEBOOKS = sorted(EXAMPLES.glob("*.ipynb"))
SETTINGS_KEYS = {"connections", "results", "defaults"}


def blocks(language: str) -> list[Any]:
    """The README's code blocks in one language, each named by the line it starts on."""
    text = (ROOT / "README.md").read_text(encoding="utf-8")
    return [
        pytest.param(found[1], id=f"line-{text.count(chr(10), 0, found.start(1))}")
        for found in re.finditer(rf"^```{language}\n(.*?)^```", text, re.MULTILINE | re.DOTALL)
    ]


def test_the_readme_has_blocks_to_check():
    assert blocks("yaml") and blocks("python")


@pytest.mark.parametrize("block", blocks("yaml"))
def test_readme_yaml_loads(block, tmp_path):
    path = tmp_path / "block.yml"
    path.write_text(block, encoding="utf-8")
    try:
        if any(SETTINGS_KEYS & set(document) for document in yaml.safe_load_all(block)):
            config.load_settings(path)
        else:
            names = ("erp", "shop")
            connections = {name: ConnectionSpec(name, "host", "database") for name in names}
            config.load_checks(path, Settings(connections=connections))
    except (ConfigError, yaml.YAMLError) as error:
        pytest.fail(f"{error}\nin this block of README.md:\n{block}")


def check_python(code: str, where: str) -> None:
    """The code parses, and calls `run` and the drafting functions only with arguments they have."""
    try:
        tree = ast.parse(code)
    except SyntaxError as error:
        pytest.fail(f"{error}\nin this block of {where}:\n{code}")
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)):
            continue
        owner, name = node.func.value, node.func.attr
        if not (
            isinstance(owner, ast.Name) and owner.id == "dqparity" and name in ("run", "draft", "draft_from_pipeline")
        ):
            continue
        keywords = {keyword.arg: None for keyword in node.keywords if keyword.arg}
        try:
            inspect.signature(getattr(dqparity, name)).bind(*node.args, **keywords)
        except TypeError as error:
            pytest.fail(f"dqparity.{name}: {error}\nin this block of {where}:\n{code}")


@pytest.mark.parametrize("block", blocks("python"))
def test_readme_python_uses_the_real_functions(block):
    check_python(block, "README.md")


@pytest.mark.parametrize(
    "code",
    [
        "dqparity.run('checks', parallel=2)",
        "dqparity.draft('erp', 'sales')",
        "dqparity.draft_from_pipeline('load')",
        "dqparity.run(",
    ],
)
def test_wrong_code_is_noticed(code):
    with pytest.raises(pytest.fail.Exception, match="in this block"):
        check_python(code, "a test")


def test_the_example_files_are_one_project():
    checks = EXAMPLES / "checks"
    found = config.find_settings(checks)
    assert found == (EXAMPLES / "dqparity.yml").resolve()

    tables = {table.name: table for table in config.load_checks(checks, config.load_settings(found))}

    assert set(tables) == {"customers", "orders"}
    assert tables["orders"].cutoff is not None and tables["customers"].cutoff is None
    assert tables["customers"].rename == {"cust_no": "customer_id"}


def test_the_postgres_and_mysql_example_is_one_project():
    checks = EXAMPLES / "postgres_mysql" / "checks"
    settings = config.load_settings(config.find_settings(checks))

    tables = config.load_checks(checks, settings)

    assert {table.name for table in tables} == {"accounts", "orders"}
    assert {connection.type for connection in settings.connections.values()} == {"postgres", "mysql"}


def test_there_is_a_notebook_for_each_platform():
    assert [path.name for path in NOTEBOOKS] == ["databricks_quickstart.ipynb", "fabric_quickstart.ipynb"]


@pytest.mark.parametrize("path", NOTEBOOKS, ids=lambda path: path.stem)
def test_notebook_is_clean_and_its_code_parses(path):
    notebook = json.loads(path.read_text(encoding="utf-8"))
    assert (notebook["nbformat"], notebook["nbformat_minor"]) == (4, 5)
    assert len({cell["id"] for cell in notebook["cells"]}) == len(notebook["cells"])

    code = [cell for cell in notebook["cells"] if cell["cell_type"] == "code"]

    assert 0 < len(code) <= 6
    for cell in code:
        assert cell["outputs"] == [] and cell["execution_count"] is None
        lines = "".join(cell["source"]).splitlines()
        check_python("\n".join(line for line in lines if not line.startswith("%")), path.name)
