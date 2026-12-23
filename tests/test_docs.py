"""The code in the documentation must parse, and its calls must fit the real methods."""

from __future__ import annotations

import ast
import inspect
import re
from pathlib import Path
from typing import Any

import pytest

import tableau_api_client
from tableau_api_client import TableauApiClient

ROOT = Path(__file__).parent.parent
DOCUMENTS = [ROOT / "README.md", ROOT / "docs" / "vizportal.md", ROOT / "docs" / "architecture.md"]
BLOCKS = [
    pytest.param(code, id=f"{path.name}-{number}")
    for path in DOCUMENTS
    for number, code in enumerate(re.findall(r"```python\n(.*?)```", path.read_text(encoding="utf-8"), re.S), 1)
]


def resolve(node: ast.expr, names: dict[str, Any]) -> Any:
    if isinstance(node, ast.Name):
        return names.get(node.id)
    if isinstance(node, ast.Attribute):
        owner = resolve(node.value, names)
        return None if owner is None else getattr(owner, node.attr)
    return None


@pytest.mark.parametrize("code", BLOCKS)
def test_example(code: str) -> None:
    client = TableauApiClient("https://tableau.example.com", api_version="3.30")
    names = {"client": client, "vizportal": client.vizportal}
    names.update(
        {name: getattr(tableau_api_client, name) for name in tableau_api_client.__all__ if name != "vizportal"}
    )
    checked = 0
    for node in ast.walk(ast.parse(code)):
        if isinstance(node, ast.ImportFrom) and node.module == "tableau_api_client":
            assert {alias.name for alias in node.names} <= set(tableau_api_client.__all__)
        if isinstance(node, ast.Attribute):
            resolve(node, names)
        if isinstance(node, ast.Call):
            target = resolve(node.func, names)
            if target is not None:
                keywords = {keyword.arg: None for keyword in node.keywords if keyword.arg}
                inspect.signature(target).bind(*node.args, **keywords)
                checked += 1
    assert checked or "client" not in code


def test_vizportal_guide_lists_every_method() -> None:
    guide = (ROOT / "docs" / "vizportal.md").read_text(encoding="utf-8")
    methods = [name for name in vars(type(TableauApiClient("https://x").vizportal)) if not name.startswith("_")]
    assert [name for name in methods if name != "namespace" and f"`{name}`" not in guide] == []
    assert len(methods) > 40


@pytest.mark.parametrize("path", DOCUMENTS, ids=lambda path: path.name)
def test_links_to_files(path: Path) -> None:
    text = path.read_text(encoding="utf-8")
    base = r"https://(?:github\.com|raw\.githubusercontent\.com)/NemesLaszlo/Tableau-API-Python/(?:blob/)?main/"
    for target in re.findall(base + r"([^)#\s]+)", text):
        assert (ROOT / target).is_file(), target
    for target in re.findall(r"\]\((?!https?:|#)([^)#]+)", text):
        assert (path.parent / target).is_file(), target
