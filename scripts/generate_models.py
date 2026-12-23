"""Regenerate ``tableau_api_client/models/ts_api.py`` from Tableau's REST API XML schema.

    pip install -e ".[dev]"
    python scripts/generate_models.py 3.30            # downloads the schema from help.tableau.com
    python scripts/generate_models.py path/to/ts-api_3_30.xsd

The generated classes are adjusted in four ways, all listed below so that nothing is edited by hand:

* Every field is optional. The schema marks many attributes as required that real servers leave out
  (older servers, Tableau Cloud, partial responses with ``fields=``), and a response must still parse.
* ``ENUM_ADDITIONS`` holds values that servers send or accept but the published schema lacks.
* ``METADATA_LISTS`` restores the lists of databases, tables and columns, which the schema no longer describes.
* ``accept_month_days`` lets a monthly schedule name the day by its number.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import tempfile
import urllib.request
from pathlib import Path

TARGET = Path(__file__).resolve().parent.parent / "tableau_api_client" / "models" / "ts_api.py"
SCHEMA_URL = "https://help.tableau.com/samples/en-us/rest_api/ts-api_{}.xsd"

# class -> {member: value}; skipped when a newer schema already defines the member.
ENUM_ADDITIONS: dict[str, dict[str, str | int]] = {
    # Tableau Cloud only; documented for "Add User to Site".
    "SiteUserAuthSettingType": {"TABLEAU_ID_WITH_MFA": "TableauIDWithMFA"},
    # Sent for schedules created in the web UI and on Tableau Cloud.
    "IntervalTypeHours": {"VALUE_24": 24},
    "IntervalTypeMinutes": {"VALUE_60": 60},
    # Dropped from the schema with Pulse; servers before 2024.2 still use it.
    "CapabilityTypeName": {"CREATE_REFRESH_METRICS": "CreateRefreshMetrics"},
    # Subscriptions to flows, Tableau Server 2025.1 and later.
    "SubscriptionContentTypeType": {"FLOW": "Flow"},
}

# Lists that "Query Databases", "Query Tables" and "Query Columns" return. The schema had them up to 3.8 (columns
# up to 3.19), the API still sends them.
METADATA_LISTS = {
    "databases": ("DatabaseListType", "databaseListType", "database", "DatabaseType"),
    "tables": ("TableListType", "tableListType", "table", "TableType"),
    "columns": ("ColumnListType", "columnListType", "column", "ColumnType"),
}

COLUMN_TYPE = """

@dataclass(kw_only=True)
class ColumnType:
    class Meta:
        name = "columnType"

    site: None | SiteType = field(
        default=None,
        metadata={"type": "Element", "namespace": "http://tableau.com/api"},
    )
    tags: None | TagListType = field(
        default=None,
        metadata={"type": "Element", "namespace": "http://tableau.com/api"},
    )
    id: None | str = field(default=None, metadata={"type": "Attribute"})
    name: None | str = field(default=None, metadata={"type": "Attribute"})
    description: None | str = field(default=None, metadata={"type": "Attribute"})
    nullable: None | bool = field(default=None, metadata={"type": "Attribute"})
    remote_type: None | str = field(default=None, metadata={"name": "remoteType", "type": "Attribute"})
    parent_table_id: None | str = field(default=None, metadata={"name": "parentTableId", "type": "Attribute"})
"""

LIST_TYPE = """

@dataclass(kw_only=True)
class {cls}:
    class Meta:
        name = "{xml_name}"

    {field}: list[{item}] = field(
        default_factory=list,
        metadata={{"type": "Element", "namespace": "http://tableau.com/api"}},
    )
"""

RESPONSE_FIELD = """    {name}: None | {cls} = field(
        default=None,
        metadata={{"type": "Element"}},
    )
"""

SINGLE_COLUMN = RESPONSE_FIELD.format(name="column", cls="ColumnType")

HEADER = '''"""Data classes generated from Tableau's REST API XML schema {version}.

Do not edit: run ``python scripts/generate_models.py {version}`` instead.
"""
'''


def fetch_schema(source: str, folder: Path) -> tuple[Path, str]:
    """Return the schema file and its version, downloading it when a version number is given."""
    if re.fullmatch(r"\d+\.\d+", source):
        name = source.replace(".", "_")
        target = folder / f"ts-api_{name}.xsd"
        with urllib.request.urlopen(SCHEMA_URL.format(name)) as response:
            target.write_bytes(response.read())
        return target, source
    path = Path(source).resolve()
    match = re.search(r"(\d+)_(\d+)", path.name)
    return path, ".".join(match.groups()) if match else "unknown"


def run_xsdata(schema: Path, folder: Path) -> str:
    """Generate the classes with xsdata and return the module's source."""
    # xsdata formats its output with ruff, which sits next to this interpreter.
    env = {**os.environ, "PATH": str(Path(sys.executable).parent) + os.pathsep + os.environ.get("PATH", "")}
    subprocess.run(
        [
            sys.executable, "-m", "xsdata", "generate", str(schema),
            "--package", "ts_api", "--structure-style", "single-package", "--docstring-style", "Blank",
        ],
        cwd=folder,
        env=env,
        check=True,
    )  # fmt: skip
    return (folder / "ts_api.py").read_text(encoding="utf-8")


def make_fields_optional(source: str) -> str:
    """Make None the default of every field that is not a list.

    That includes fields with a default in the schema: sent unasked, they would reach servers that do not know them.
    """
    source = re.sub(
        r"^( +\w+): (?!None \|)([^\n=]+) = field\(\n( +)default=(?!None,)[^\n]+,$",
        r"\1: None | \2 = field(\n\3default=None,",
        source,
        flags=re.M,
    )
    pattern = re.compile(r"^(?P<indent> +)(?P<name>\w+): (?P<type>[^\n=]+) = field\(\n(?P<first>[^\n]*)", re.M)

    def fix(match: re.Match[str]) -> str:
        if match["first"].strip().startswith(("default=", "default_factory=", "init=")):
            return match[0]
        indent = match["indent"]
        return f"{indent}{match['name']}: None | {match['type']} = field(\n{indent}    default=None,\n{match['first']}"

    source = pattern.sub(fix, source)
    return re.sub(r"^( +\w+): ([^\n=]+) = field\(\)$", r"\1: None | \2 = field(default=None)", source, flags=re.M)


def add_enum_members(source: str) -> str:
    """Append the members of ENUM_ADDITIONS that the schema lacks."""
    for name, members in ENUM_ADDITIONS.items():
        match = re.search(rf"^class {name}\(\w+\):\n((?:    \w+ = .*\n)+)", source, re.M)
        if match is None:
            raise SystemExit(f"{name} is not an enum in this schema; update ENUM_ADDITIONS")
        extra = "".join(
            f"    {key} = {json.dumps(value)}\n" for key, value in members.items() if f" {key} = " not in match[1]
        )
        source = source[: match.end()] + extra + source[match.end() :]
    return source


def add_metadata_lists(source: str) -> str:
    """Add the classes and tsResponse fields of METADATA_LISTS."""
    lists = {name: entry for name, entry in METADATA_LISTS.items() if f"\nclass {entry[0]}:" not in source}
    extra = COLUMN_TYPE if "columns" in lists else ""
    response_fields = ""
    for name, (cls, xml_name, item_field, item) in lists.items():
        extra += LIST_TYPE.format(cls=cls, xml_name=xml_name, field=item_field, item=item)
        response_fields += RESPONSE_FIELD.format(name=name, cls=cls)
    if columns_missing := "columns" in lists:
        response_fields += SINGLE_COLUMN
    source = insert_field(source, "TsResponse", "    pagination: ", response_fields)
    if columns_missing:
        source = insert_field(source, "TsRequest", "    connection: ", SINGLE_COLUMN)
    return source + extra


def insert_field(source: str, cls: str, anchor: str, field: str) -> str:
    """Insert a field into a class, before the field the anchor names."""
    head, separator, body = source.partition(f"class {cls}:\n")
    if not separator or anchor not in body:
        raise SystemExit(f"{cls} has an unexpected shape; update insert_field")
    return head + separator + body.replace(anchor, field + anchor, 1)


def accept_month_days(source: str) -> str:
    """The schema allows 1 to 31 or LastDay as the day of a month; xsdata keeps only the latter."""
    changed = source.replace("month_day: None | IntervalTypeValue", "month_day: None | int | IntervalTypeValue")
    if changed == source:
        raise SystemExit("IntervalType.month_day has an unexpected type; update accept_month_days")
    return changed


def main() -> None:
    """Generate the module."""
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    with tempfile.TemporaryDirectory() as temp:
        folder = Path(temp)
        schema, version = fetch_schema(sys.argv[1], folder)
        source = accept_month_days(
            add_metadata_lists(add_enum_members(make_fields_optional(run_xsdata(schema, folder))))
        )
    names = sorted(re.findall(r"^class (\w+)", source, re.M))
    exports = "__all__ = [\n" + "".join(f'    "{name}",\n' for name in names) + "]\n"
    source = source.replace(
        '__NAMESPACE__ = "http://tableau.com/api"\n', f'__NAMESPACE__ = "http://tableau.com/api"\n\n{exports}', 1
    )
    TARGET.write_text(HEADER.format(version=version) + source, encoding="utf-8", newline="\n")
    print(f"{TARGET}: {len(names)} classes from schema {version}")


if __name__ == "__main__":
    main()
