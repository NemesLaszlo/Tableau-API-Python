"""What VizPortal returns, as read-only data classes.

VizPortal is not documented, so nothing here relies on a field being present: a missing or unreadable value is None,
and ``raw`` holds the JSON object exactly as the server sent it, including fields that have no attribute here.
"""

from __future__ import annotations

import types
import typing
from collections.abc import Mapping
from dataclasses import dataclass, field, fields
from datetime import UTC, datetime
from functools import cache
from typing import Any, ClassVar, Generic, TypeVar

T = TypeVar("T")
M = TypeVar("M", bound="VizPortalModel")


@dataclass(frozen=True, kw_only=True)
class VizPortalModel:
    """Base of the models.

    Attributes:
        raw: The JSON object as the server sent it.
    """

    raw: dict[str, Any] = field(default_factory=dict, repr=False, compare=False)

    @classmethod
    def from_json(cls: type[M], data: Mapping[str, Any], **extra: Any) -> M:
        """Build the model from a JSON object. ``extra`` sets attributes that are not part of it."""
        values = {name: _convert(data.get(key), kind) for name, key, kind in _json_fields(cls)}  # type: ignore[arg-type]
        values = {name: value for name, value in values.items() if value is not None}
        return cls(**{**values, **extra, "raw": dict(data)})


@cache
def _json_fields(cls: type[Any]) -> list[tuple[str, str, Any]]:
    """Attribute name, JSON name and type of every field that is read from the JSON object."""
    hints = typing.get_type_hints(cls)
    result = []
    for item in fields(cls):
        if item.name == "raw" or item.metadata.get("joined"):
            continue
        first, *rest = item.name.split("_")
        name = item.metadata.get("json") or first + "".join(word.title() for word in rest)
        hint = hints[item.name]
        if typing.get_origin(hint) in (types.UnionType, typing.Union):
            hint = next(option for option in typing.get_args(hint) if option is not type(None))
        result.append((item.name, name, hint))
    return result


def _convert(value: Any, kind: Any) -> Any:
    """Convert a JSON value to the type of the attribute, or to None if it does not fit."""
    if value is None:
        return None
    if typing.get_origin(kind) is tuple:
        if not isinstance(value, list):
            return None
        items = (_convert(item, typing.get_args(kind)[0]) for item in value)
        return tuple(item for item in items if item is not None)
    if isinstance(kind, type) and issubclass(kind, VizPortalModel):
        return kind.from_json(value) if isinstance(value, dict) else None
    if kind is str:
        return value if isinstance(value, str) else str(value) if isinstance(value, (int, float)) else None
    if kind is bool:
        return value if isinstance(value, bool) else {"true": True, "false": False}.get(str(value).lower())
    try:
        if kind is int:  # Ids arrive as strings of digits, or as numbers from older servers.
            return None if isinstance(value, bool) else int(value)
        if kind is datetime:
            when = datetime.fromisoformat(value)
            return when if when.tzinfo else when.replace(tzinfo=UTC)
    except (TypeError, ValueError):
        return None
    return value


@dataclass(frozen=True, kw_only=True)
class ContentUser(VizPortalModel):
    """The owner of a workbook or data source."""

    id: int | None = None
    display_name: str | None = None
    domain_name: str | None = None
    user_name: str | None = field(default=None, metadata={"json": "username"})
    has_server_display: bool | None = None
    read_only: bool | None = None


@dataclass(frozen=True, kw_only=True)
class ContentProject(VizPortalModel):
    """The project of a workbook or data source."""

    id: int | None = None
    name: str | None = None


@dataclass(frozen=True, kw_only=True)
class Workbook(VizPortalModel):
    """A workbook. ``owner`` and ``project`` come from the same answer, so they cost no extra request.

    ``project`` is None for a workbook in someone's personal space.
    """

    id: int | None = None
    luid: str | None = None
    name: str | None = None
    description: str | None = None
    owner_id: int | None = None
    owner: ContentUser | None = field(default=None, metadata={"joined": True})
    project: ContentProject | None = field(default=None, metadata={"joined": True})
    tags: tuple[str, ...] = ()
    updated_at: datetime | None = None
    modified_by_user_id: int | None = None
    size: float | None = None
    sheet_count: int | None = None
    display_tabs: bool | None = None
    default_view_id: int | None = None
    default_view_url: str | None = None
    repository_url: str | None = None
    download_url: str | None = None
    thumbnail_url: str | None = None
    has_alert: bool | None = None
    has_extracts: bool | None = None
    has_encryptable_extracts: bool | None = None
    extract_encryption_state: str | None = None
    extract_creation_pending: bool | None = None


@dataclass(frozen=True, kw_only=True)
class CertificationDetails(VizPortalModel):
    """Whether a data source is certified."""

    is_certified: bool | None = None


@dataclass(frozen=True, kw_only=True)
class ConnectionDetails(VizPortalModel):
    """The connection of a data source."""

    type: str | None = None
    server_name: str | None = None
    server_port: str | None = None
    file_name: str | None = None
    database_username: str | None = None
    has_embedded_password: bool | None = None


@dataclass(frozen=True, kw_only=True)
class DataQualityIndicator(VizPortalModel):
    """A data quality warning or similar label on a data source."""

    id: str | None = None
    type: str | None = None
    category: str | None = None
    message: str | None = None
    is_active: bool | None = None
    is_severe: bool | None = None
    updated_at: datetime | None = None
    owner: ContentUser | None = None


@dataclass(frozen=True, kw_only=True)
class Datasource(VizPortalModel):
    """A published data source.

    The other calls take its ``id``, which **changes when the data source is overwritten**. ``luid`` and
    ``datasource_id``, its key in the ``datasources`` table of the repository, stay the same.
    """

    id: int | None = None
    datasource_id: int | None = None
    luid: str | None = None
    name: str | None = None
    description: str | None = None
    owner_id: int | None = None
    owner: ContentUser | None = field(default=None, metadata={"joined": True})
    project: ContentProject | None = field(default=None, metadata={"joined": True})
    tags: tuple[str, ...] = ()
    updated_at: datetime | None = None
    datasource_modified_at: datetime | None = None
    last_refreshed_at: datetime | None = None
    modified_by_user_id: int | None = None
    certification_details: CertificationDetails | None = None
    data_quality_indicators: tuple[DataQualityIndicator, ...] = ()
    connection_type: str | None = None
    connection_type_display_name: str | None = None
    connection_type_editable: bool | None = None
    connection_details: ConnectionDetails | None = None
    connection_oauth: bool | None = field(default=None, metadata={"json": "connectionOAuth"})
    connected_workbooks_count: int | None = None
    data_connections_count: int | None = None
    repository_url: str | None = None
    download_url: str | None = None
    has_alert: bool | None = None
    has_extracts: bool | None = None
    has_encryptable_extracts: bool | None = None
    has_incremental_extract: bool | None = None
    extract_encryption_state: str | None = None
    extract_creation_pending: bool | None = None
    is_extract_only: bool | None = None
    is_file_based: bool | None = None
    is_hierarchical: bool | None = None
    testing_connection_allowed: bool | None = None
    using_remote_query_agent: bool | None = None


@dataclass(frozen=True, kw_only=True)
class Project(VizPortalModel):
    """A project with the number of items in it."""

    id: int | None = None
    luid: str | None = None
    name: str | None = None
    description: str | None = None
    owner_id: int | None = None
    created_at: datetime | None = None
    updated_at: datetime | None = None
    top_level_project: bool | None = None
    controlled_permissions_enabled: bool | None = None
    nested_projects_permissions_included: bool | None = None
    child_project_count: int | None = None
    workbook_count: int | None = None
    view_count: int | None = None
    datasource_count: int | None = None
    database_count: int | None = None
    table_count: int | None = None
    favorites_total: int | None = None


@dataclass(frozen=True, kw_only=True)
class User(VizPortalModel):
    """A user of the site."""

    id: int | None = None
    luid: str | None = None
    user_name: str | None = field(default=None, metadata={"json": "username"})
    display_name: str | None = None
    domain_name: str | None = None
    site_role: str | None = None
    last_sign_in: datetime | None = None
    has_email: bool | None = None
    notification_enabled: bool | None = None
    auth_setting: str | None = None


@dataclass(frozen=True, kw_only=True)
class Group(VizPortalModel):
    """A group of the site."""

    id: int | None = None
    luid: str | None = field(default=None, metadata={"json": "groupLuid"})
    name: str | None = None
    domain_name: str | None = None
    user_count: int | None = None
    is_all_users_group: bool | None = None
    external_user_enabled: bool | None = None
    minimum_site_role: str | None = None
    grant_license_mode: str | None = None


@dataclass(frozen=True, kw_only=True)
class ScheduleDetails(VizPortalModel):
    """When a schedule runs, with the numbers as the server sends them."""

    start_time: int | None = None
    end_time: int | None = None
    recurrence_minutes: int | None = None
    recurrence_days_of_week: tuple[str, ...] = ()
    recurrence_day_of_month: str | None = None


@dataclass(frozen=True, kw_only=True)
class Schedule(VizPortalModel):
    """A schedule, with the number of its tasks and its next run."""

    id: int | None = None
    name: str | None = None
    schedule_type: str | None = None
    scheduled_action: str | None = None
    schedule_details: ScheduleDetails | None = None
    run_next_at: datetime | None = None
    task_count: int | None = None
    priority: int | None = None
    parallel: bool | None = None
    enabled_for_linked_tasks: bool | None = None
    defined_by: str | None = None
    time_zone_display_name: str | None = None
    server_timezone_offset: int | None = None


@dataclass(frozen=True, kw_only=True)
class ExtractRefreshTask(VizPortalModel):
    """An extract refresh of a workbook or data source."""

    id: int | None = None
    schedule_id: int | None = None
    site_id: int | None = None
    target_id: int | None = None
    target_type: str | None = None
    type: str | None = None
    state: str | None = None
    priority: int | None = None
    last_run_at: datetime | None = None
    run_next_at: datetime | None = None


@dataclass(frozen=True, kw_only=True)
class Subscription(VizPortalModel):
    """A subscription of a user to a view, workbook or flow."""

    id: int | None = None
    subject: str | None = None
    user_id: int | None = None
    creator_id: int | None = None
    creator_user_status: str | None = None
    schedule_id: int | None = None
    site_id: int | None = None
    target_id: int | None = None
    target_type: str | None = None
    target_name: str | None = None
    target_path: str | None = None
    run_next_at: datetime | None = None
    suspended: bool | None = None
    failed: bool | None = None
    detailed_message: str | None = None
    last_sent_at: datetime | None = None
    attach_image: bool | None = None
    attach_pdf: bool | None = None
    page_orientation: str | None = None
    page_size_option: str | None = None
    data_condition_type: str | None = None
    can_specify_data_condition: bool | None = None
    can_manage_subscription: bool | None = None
    refresh_extract_triggered: bool | None = None
    extract_refresh_convertable: bool | None = None


@dataclass(frozen=True, kw_only=True)
class SessionInfo(VizPortalModel):
    """The signed-in user and site, as the web UI sees them.

    Attributes:
        site_id: The integer ID of the site, which the REST API does not give.
        site: The JSON object of the site.
        user: The JSON object of the user.
    """

    site_id: int | None = field(default=None, metadata={"joined": True})
    site: dict[str, Any] = field(default_factory=dict)
    user: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class VizPortalPage(Generic[T]):
    """One page of a query.

    Attributes:
        items: The items.
        total_count: Number of items on all pages, if the server gives it.
        more_items: Whether there is another page.
        raw: The answer as the server sent it.
    """

    items: tuple[T, ...]
    total_count: int | None
    more_items: bool
    raw: dict[str, Any] = field(repr=False)

    DEFAULT_SIZE: ClassVar[int] = 100
