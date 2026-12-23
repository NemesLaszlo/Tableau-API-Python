"""Client for VizPortal, the JSON API behind Tableau's web pages."""

from __future__ import annotations

import json
import secrets
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from typing import Any, TypeVar

from .._http import retry_after_seconds
from .._urls import path_of
from ..attributes import OnPremiseOnlyAttribute
from ..clients._base import BaseClient
from ..exceptions import TableauRequestException
from ..models.tableau_session import TableauSession
from ..models.ts_api import ErrorType, SiteRoleType
from .models import (
    ContentProject,
    ContentUser,
    Datasource,
    ExtractRefreshTask,
    Group,
    Project,
    Schedule,
    SessionInfo,
    Subscription,
    User,
    VizPortalModel,
    VizPortalPage,
    Workbook,
)

M = TypeVar("M", bound=VizPortalModel)
L = TypeVar("L", Workbook, Datasource, Project, User, Group)
Id = int | str
Ids = int | str | Iterable[int | str]

BASE_PATH = "vizportal/api/web/v1"


class VizPortalClient(BaseClient):
    """VizPortal, the API that Tableau's own web pages use.

    It fills gaps of the REST API, such as acting on many items in one request or running all tasks of a schedule. It
    takes the same session as the REST API.

    VizPortal knows content by **integer IDs**, not by the LUIDs of the REST API. Workbooks, data sources, projects,
    users and groups carry both, and the ``find_*`` methods turn a LUID into the VizPortal object. All actions take one
    ID or many. Lists can lag a second or two behind a change.

    Tableau does not document or support VizPortal and can change it in any release. Every model keeps the server's
    answer in ``raw``, and :meth:`request` calls methods that have no wrapper here.
    """

    namespace = "vizportal"

    # Any method

    def request(
        self, session: TableauSession, method_name: str, params: Mapping[str, Any] | None = None
    ) -> dict[str, Any]:
        """Call any VizPortal method. The browser's developer tools show which ones the web pages use.

        Args:
            session: The session to use.
            method_name: Name of the method, such as ``getWorkbooks``.
            params: Its parameters, named as VizPortal expects them.

        Returns:
            The ``result`` object of the answer.

        Raises:
            TableauRequestException: VizPortal reported an error. Its code is in ``details.code``.
        """
        return self._call(session, method_name, params)

    def paginate(
        self,
        session: TableauSession,
        method_name: str,
        result_key: str,
        filters: Mapping[str, Any] | None = None,
        order_by: str | None = None,
        params: Mapping[str, Any] | None = None,
        page_size: int = VizPortalPage.DEFAULT_SIZE,
    ) -> Iterator[dict[str, Any]]:
        """Iterate over the JSON objects of any VizPortal list method, fetching page after page as needed.

        Args:
            session: The session to use.
            method_name: Name of the method, such as ``getViews``.
            result_key: The list to read from the answer, such as ``views``.
            filters: Fields and the values they must equal.
            order_by: Field to sort by, ascending.
            params: More parameters.
            page_size: Items per request.
        """
        query = {**_query(filters, order_by), **(params or {})}
        pages = self._pages(session, method_name, query, page_size)
        return (item for page in pages for item in _objects(page, result_key))

    # Session

    def get_session_info(self, session: TableauSession) -> SessionInfo:
        """Get the signed-in user and site."""
        info = self._call(session, "getSessionInfo")
        site = info.get("site")
        site_id = _int(site.get("id")) if isinstance(site, dict) else None
        return SessionInfo(
            raw=info,
            site_id=site_id if site_id is not None else _int(info.get("siteId")),
            site=site if isinstance(site, dict) else {},
            user=info["user"] if isinstance(info.get("user"), dict) else {},
        )

    def get_current_site_id(self, session: TableauSession) -> int | None:
        """Get the integer ID of the session's site, which some filters need."""
        return self.get_session_info(session).site_id

    # Workbooks

    def query_workbooks(self, session: TableauSession) -> Iterator[Workbook]:
        """Iterate over the workbooks of the site by name, each with its owner and project."""
        return (workbook for page in self.query_workbook_pages(session) for workbook in page.items)

    def query_workbook_pages(
        self, session: TableauSession, page_size: int = VizPortalPage.DEFAULT_SIZE
    ) -> Iterator[VizPortalPage[Workbook]]:
        """Like :meth:`query_workbooks`, but page by page and with the total count."""
        pages = self._pages(session, "getWorkbooks", _query(order_by="name"), page_size)
        return (_page_of(page, _join(page, "workbooks", "WORKBOOK", Workbook)) for page in pages)

    def find_workbook(self, session: TableauSession, luid: str) -> Workbook | None:
        """Find a workbook by the LUID the REST API uses. Reads the list of workbooks until it is found."""
        return _by_luid(self.query_workbooks(session), luid)

    def move_workbooks(self, session: TableauSession, workbook_ids: Ids, project_id: Id) -> None:
        """Move workbooks to another project."""
        self._move(session, "workbook", workbook_ids, project_id)

    def rename_workbook(self, session: TableauSession, workbook_id: Id, new_name: str) -> None:
        """Rename a workbook."""
        self._act(session, "renameWorkbook", id=_id(workbook_id), name=new_name)

    def change_workbooks_owner(self, session: TableauSession, workbook_ids: Ids, new_owner_id: Id) -> None:
        """Give workbooks a new owner."""
        self._act(session, "setWorkbooksOwner", ids=_ids(workbook_ids), ownerId=int(_id(new_owner_id)))

    def delete_workbooks(self, session: TableauSession, workbook_ids: Ids) -> None:
        """Delete workbooks."""
        self._act(session, "deleteWorkbooks", ids=_ids(workbook_ids))

    def add_tags_to_workbooks(self, session: TableauSession, workbook_ids: Ids, tags: str | Iterable[str]) -> None:
        """Add one or more tags to workbooks."""
        self._act(session, "addTagsToWorkbooks", ids=_ids(workbook_ids), tags=_tags(tags))

    def remove_tags_from_workbooks(self, session: TableauSession, workbook_ids: Ids, tags: str | Iterable[str]) -> None:
        """Remove one or more tags from workbooks."""
        self._act(session, "removeTagsFromWorkbooks", ids=_ids(workbook_ids), tags=_tags(tags))

    # Data sources

    def query_datasources(self, session: TableauSession) -> Iterator[Datasource]:
        """Iterate over the published data sources of the site by name, each with its owner and project."""
        return (datasource for page in self.query_datasource_pages(session) for datasource in page.items)

    def query_datasource_pages(
        self, session: TableauSession, page_size: int = VizPortalPage.DEFAULT_SIZE
    ) -> Iterator[VizPortalPage[Datasource]]:
        """Like :meth:`query_datasources`, but page by page and with the total count."""
        pages = self._pages(session, "getDatasources", _query({"isPublished": True}, "name"), page_size)
        return (_page_of(page, _join(page, "datasources", "DATASOURCE", Datasource)) for page in pages)

    def find_datasource(self, session: TableauSession, luid: str) -> Datasource | None:
        """Find a data source by the LUID the REST API uses. Reads the list of data sources until it is found."""
        return _by_luid(self.query_datasources(session), luid)

    def move_datasources(self, session: TableauSession, datasource_ids: Ids, project_id: Id) -> None:
        """Move data sources to another project."""
        self._move(session, "datasource", datasource_ids, project_id)

    def rename_datasource(self, session: TableauSession, datasource_id: Id, new_name: str) -> None:
        """Rename a data source."""
        self._act(session, "renameDatasource", id=_id(datasource_id), name=new_name)

    def change_datasources_owner(self, session: TableauSession, datasource_ids: Ids, new_owner_id: Id) -> None:
        """Give data sources a new owner."""
        self._act(session, "setDatasourcesOwner", ids=_ids(datasource_ids), ownerId=int(_id(new_owner_id)))

    def delete_datasources(self, session: TableauSession, datasource_ids: Ids) -> None:
        """Delete data sources."""
        self._act(session, "deleteDatasources", ids=_ids(datasource_ids))

    def add_tags_to_datasources(self, session: TableauSession, datasource_ids: Ids, tags: str | Iterable[str]) -> None:
        """Add one or more tags to data sources."""
        self._act(session, "addTagsToDatasources", ids=_ids(datasource_ids), tags=_tags(tags))

    def remove_tags_from_datasources(
        self, session: TableauSession, datasource_ids: Ids, tags: str | Iterable[str]
    ) -> None:
        """Remove one or more tags from data sources."""
        self._act(session, "removeTagsFromDatasources", ids=_ids(datasource_ids), tags=_tags(tags))

    # Projects

    def query_projects(self, session: TableauSession) -> Iterator[Project]:
        """Iterate over the projects of the site by name, each with the number of items in it."""
        return self._items(session, "getProjects", "projects", Project, _query(order_by="name"))

    def find_project(self, session: TableauSession, luid: str) -> Project | None:
        """Find a project by the LUID the REST API uses. Reads the list of projects until it is found."""
        return _by_luid(self.query_projects(session), luid)

    def move_projects(self, session: TableauSession, project_ids: Ids, target_project_id: Id) -> None:
        """Move projects into another project."""
        self._move(session, "project", project_ids, target_project_id)

    def rename_project(self, session: TableauSession, project_id: Id, new_name: str) -> None:
        """Rename a project."""
        self._act(session, "setProjectName", id=_id(project_id), name=new_name)

    def change_projects_owner(self, session: TableauSession, project_ids: Ids, new_owner_id: Id) -> None:
        """Give projects a new owner."""
        self._act(session, "setProjectsOwner", ids=_ids(project_ids), ownerId=int(_id(new_owner_id)))

    def delete_projects(self, session: TableauSession, project_ids: Ids) -> None:
        """Delete projects with everything in them."""
        self._act(session, "deleteProjects", ids=_ids(project_ids))

    # Users and groups

    def query_users(self, session: TableauSession) -> Iterator[User]:
        """Iterate over the users of the site by display name, with their role and last sign-in."""
        pages = self._token_pages(session, "getSiteUsersWithToken", _query(order_by="displayName"))
        return (User.from_json(item) for page in pages for item in _objects(page, "users"))

    def find_user(self, session: TableauSession, luid: str) -> User | None:
        """Find a user by the LUID the REST API uses. Reads the list of users until it is found."""
        return _by_luid(self.query_users(session), luid)

    def change_users_role(self, session: TableauSession, user_ids: Ids, site_role: SiteRoleType | str) -> None:
        """Give users another site role."""
        self._act(session, "updateUsersSiteRole", siteRole=str(site_role), userIds=_ids(user_ids))

    def delete_users(self, session: TableauSession, user_ids: Ids) -> None:
        """Remove users from the site."""
        self._act(session, "deleteUsers", ids=_ids(user_ids))

    def query_groups(self, session: TableauSession) -> Iterator[Group]:
        """Iterate over the groups of the site by name, each with the number of its users."""
        return self._items(session, "getGroups", "groups", Group, _query(order_by="name"))

    def find_group(self, session: TableauSession, luid: str) -> Group | None:
        """Find a group by the LUID the REST API uses, or None."""
        return _by_luid(self.query_groups(session), luid)

    def query_group_users(self, session: TableauSession, group_id: Id) -> Iterator[User]:
        """Iterate over the users of a group by display name."""
        query = _query({"groupIds": _id(group_id)}, "displayName", operator="has")
        return self._items(session, "getSiteUsers", "users", User, query)

    def query_groups_of_users(self, session: TableauSession, user_ids: Ids) -> list[Group]:
        """List the groups that users belong to."""
        answer = self._call(session, "getUsersGroupMembership", {"userIds": _ids(user_ids)})
        return [Group.from_json(item) for item in _objects(answer, "groups")]

    def change_group_membership(
        self, session: TableauSession, user_ids: Ids, add_to: Ids = (), remove_from: Ids = ()
    ) -> None:
        """Add users to some groups and remove them from others, in one request.

        Args:
            session: The session to use.
            user_ids: The users.
            add_to: Groups they join.
            remove_from: Groups they leave.
        """
        joins, leaves = _ids(add_to, may_be_empty=True), _ids(remove_from, may_be_empty=True)
        if not joins and not leaves:
            raise ValueError("Pass groups in add_to or remove_from")
        self._act(
            session,
            "updateUsersGroupMembership",
            addToGroupIds=joins,
            removeFromGroupIds=leaves,
            userIds=_ids(user_ids),
        )

    def delete_groups(self, session: TableauSession, group_ids: Ids) -> None:
        """Delete groups. Their users stay on the site."""
        self._act(session, "deleteGroups", ids=_ids(group_ids))

    # Schedules

    @OnPremiseOnlyAttribute()
    def query_schedules(
        self, session: TableauSession, site_id: Id | None = None, schedule_id: Id | None = None
    ) -> Iterator[Schedule]:
        """Iterate over the schedules by name. Tableau Cloud refuses this; its tasks have schedules of their own.

        Args:
            session: The session to use.
            site_id: Only those of this site; an integer ID, see :meth:`get_current_site_id`.
            schedule_id: Only this one.
        """
        filters = _some(siteId=site_id, id=schedule_id)
        return self._items(session, "getSchedules", "schedules", Schedule, _query(filters, "name"))

    def run_schedules(self, session: TableauSession, schedule_ids: Ids) -> None:
        """Run all tasks of schedules now."""
        self._act(session, "runSchedules", ids=_ids(schedule_ids))

    # Extract refreshes

    def query_extract_refreshes_for_workbook(
        self, session: TableauSession, workbook_id: Id
    ) -> Iterator[ExtractRefreshTask]:
        """Iterate over the extract refreshes of a workbook."""
        return self._extract_refreshes(session, _some(workbookId=workbook_id))

    def query_extract_refreshes_for_datasource(
        self, session: TableauSession, datasource_id: Id
    ) -> Iterator[ExtractRefreshTask]:
        """Iterate over the extract refreshes of a data source. Yields nothing for one without extracts."""
        filters = _some(datasourceId=datasource_id)

        def has_extracts() -> bool:
            return self._call(session, "getDatasource", {"id": filters["datasourceId"]}).get("hasExtracts") is True

        return self._extract_refreshes(session, filters, has_extracts)

    def query_extract_refreshes_for_schedule(
        self, session: TableauSession, schedule_id: Id, site_id: Id | None = None
    ) -> Iterator[ExtractRefreshTask]:
        """Iterate over the extract refreshes of a schedule. Yields nothing if there is no such schedule."""
        filters = _some(scheduleId=schedule_id, siteId=site_id)
        return self._extract_refreshes(session, filters, lambda: self._has_schedule(session, schedule_id, site_id))

    def change_extract_refreshes_schedule(
        self, session: TableauSession, extract_refresh_ids: Ids, schedule_id: Id
    ) -> None:
        """Move extract refreshes to another schedule."""
        self._act(session, "setExtractTasksSchedule", ids=_ids(extract_refresh_ids), scheduleId=_id(schedule_id))

    def run_extract_refreshes(self, session: TableauSession, extract_refresh_ids: Ids) -> None:
        """Run extract refreshes now."""
        self._act(session, "runExtractTasks", ids=_ids(extract_refresh_ids))

    def delete_extract_refreshes(self, session: TableauSession, extract_refresh_ids: Ids) -> None:
        """Delete extract refreshes."""
        self._act(session, "deleteExtractTasks", ids=_ids(extract_refresh_ids))

    # Subscriptions

    def query_subscriptions_for_workbook(self, session: TableauSession, workbook_id: Id) -> Iterator[Subscription]:
        """Iterate over the subscriptions to a workbook by subject."""
        return self._subscriptions(session, _some(workbookId=workbook_id))

    def query_subscriptions_for_schedule(
        self, session: TableauSession, schedule_id: Id, site_id: Id | None = None
    ) -> Iterator[Subscription]:
        """Iterate over the subscriptions of a schedule. Yields nothing if there is no such schedule."""
        filters = _some(scheduleId=schedule_id, siteId=site_id)
        return self._subscriptions(session, filters, lambda: self._has_schedule(session, schedule_id, site_id))

    def change_subscriptions_schedule(
        self,
        session: TableauSession,
        subscription_ids: Ids,
        schedule_id: Id,
        subscribe_on_extract_refresh: bool = False,
    ) -> None:
        """Move subscriptions to another schedule.

        Args:
            session: The session to use.
            subscription_ids: The subscriptions.
            schedule_id: The new schedule.
            subscribe_on_extract_refresh: Whether to send them when the extract was refreshed.
        """
        self._act(
            session,
            "setSubscriptionsSchedule",
            ids=_ids(subscription_ids),
            scheduleId=_id(schedule_id),
            subscribeOnExtractRefresh=subscribe_on_extract_refresh,
        )

    def delete_subscriptions(self, session: TableauSession, subscription_ids: Ids) -> None:
        """Delete subscriptions."""
        self._act(session, "deleteSubscriptions", ids=_ids(subscription_ids))

    # Helpers

    def _call(
        self, session: TableauSession, method_name: str, params: Mapping[str, Any] | None = None
    ) -> dict[str, Any]:
        if not session.token:
            raise ValueError("The session has no token")
        # VizPortal takes the REST token as its session cookie, and an XSRF header that matches the XSRF cookie.
        xsrf = secrets.token_hex(16)
        headers = {
            "Cookie": f"workgroup_session_id={session.token}; XSRF-TOKEN={xsrf}",
            "X-Xsrf-Token": xsrf,
        }
        response = self._api_client.send_json(
            session,
            f"{BASE_PATH}/{path_of([method_name])}",
            json.dumps({"method": method_name, "params": dict(params or {})}).encode(),
            headers,
            is_read=method_name.startswith("get"),
        )
        try:
            answer = response.json()
        except ValueError:
            answer = None
        result = answer.get("result") if isinstance(answer, dict) else None
        errors = result.get("errors") if isinstance(result, dict) else None
        if response.status_code != 200 or errors or not isinstance(result, dict):
            details = _error_of(method_name, errors)
            if details is None and response.status_code == 200:
                details = ErrorType(
                    code=100, summary="Invalid VizPortal answer", detail="The answer has no 'result' object"
                )
            raise TableauRequestException(
                response.url, response.status_code, details, retry_after=retry_after_seconds(response)
            )
        return result

    def _act(self, session: TableauSession, method_name: str, **params: Any) -> None:
        self._call(session, method_name, params)

    def _move(self, session: TableauSession, kind: str, content_ids: Ids, project_id: Id) -> None:
        self._act(
            session,
            "moveContentToContainer",
            containerId=_id(project_id),
            containerType="PROJECT",
            contentItems=[
                {"contentId": content_id, "contentType": kind, "moveType": None} for content_id in _ids(content_ids)
            ],
        )

    def _pages(
        self, session: TableauSession, method_name: str, query: Mapping[str, Any], page_size: int
    ) -> Iterator[dict[str, Any]]:
        start = 0
        while True:
            page = {"startIndex": start, "maxItems": page_size}
            answer = self._call(session, method_name, {**query, "page": page})
            yield answer
            if not answer.get("moreItems") or _is_empty(answer):
                return
            start += page_size

    def _token_pages(
        self, session: TableauSession, method_name: str, query: Mapping[str, Any]
    ) -> Iterator[dict[str, Any]]:
        token = None
        while True:
            page = {"size": VizPortalPage.DEFAULT_SIZE, "token": token}
            answer = self._call(session, method_name, {**query, "pageWithToken": page})
            yield answer
            next_token = answer.get("nextPageToken")
            # Without a new token the next request would return the same page again.
            if not answer.get("moreItems") or _is_empty(answer) or not next_token or next_token == token:
                return
            token = next_token

    def _items(
        self, session: TableauSession, method_name: str, key: str, model: type[M], query: Mapping[str, Any]
    ) -> Iterator[M]:
        pages = self._pages(session, method_name, query, VizPortalPage.DEFAULT_SIZE)
        return (model.from_json(item) for page in pages for item in _objects(page, key))

    def _extract_refreshes(
        self, session: TableauSession, filters: Mapping[str, Any], condition: Callable[[], bool] | None = None
    ) -> Iterator[ExtractRefreshTask]:
        query = _query(filters, "scheduleName")
        return _if(condition, self._items(session, "getExtractTasks", "tasks", ExtractRefreshTask, query))

    def _subscriptions(
        self, session: TableauSession, filters: Mapping[str, Any], condition: Callable[[], bool] | None = None
    ) -> Iterator[Subscription]:
        query = _query(filters, "subject")
        return _if(condition, self._items(session, "getSubscriptions", "subscriptions", Subscription, query))

    def _has_schedule(self, session: TableauSession, schedule_id: Id, site_id: Id | None) -> bool:
        # Tableau Server fails the queries below a schedule that does not exist. Tableau Cloud answers them with an
        # empty list, and does not list schedules.
        if self._api_client.is_tableau_cloud:
            return True
        query = {**_query(_some(siteId=site_id, id=schedule_id)), "page": {"startIndex": 0, "maxItems": 1}}
        return bool(_objects(self._call(session, "getSchedules", query), "schedules"))


def _if(condition: Callable[[], bool] | None, items: Iterator[M]) -> Iterator[M]:
    """The items if the condition holds. It is checked when the first item is asked for."""
    if condition is None or condition():
        yield from items


def _query(
    filters: Mapping[str, Any] | None = None, order_by: str | None = None, operator: str = "eq"
) -> dict[str, Any]:
    query: dict[str, Any] = {}
    if filters is not None:
        clauses = [{"operator": operator, "field": name, "value": value} for name, value in filters.items()]
        query["filter"] = {"operator": "and", "clauses": clauses}
    if order_by:
        query["order"] = [{"field": order_by, "ascending": True}]
    return query


def _some(**ids: Id | None) -> dict[str, str]:
    """The IDs that are given, by the name of their filter field."""
    return {name: _id(value) for name, value in ids.items() if value is not None}


def _id(value: Id) -> str:
    text = str(value).strip()
    if isinstance(value, bool) or not (text.isascii() and text.isdigit()):
        raise ValueError(f"'{value}' is not a VizPortal ID. VizPortal uses integers; find_* turns a LUID into one")
    return text


def _ids(values: Ids, may_be_empty: bool = False) -> list[str]:
    result = [_id(values)] if isinstance(values, (int, str)) else [_id(value) for value in values]
    if not result and not may_be_empty:
        raise ValueError("Pass at least one ID")
    return result


def _tags(tags: str | Iterable[str]) -> list[str]:
    result = [tags] if isinstance(tags, str) else list(tags)
    if not result or not all(tag.strip() for tag in result):
        raise ValueError("Pass at least one tag, and no empty ones")
    # The quotes keep a tag with spaces or commas in one piece.
    return [f'"{tag}"' for tag in result]


def _int(value: Any) -> int | None:
    try:
        return None if value is None or isinstance(value, bool) else int(value)
    except (TypeError, ValueError):
        return None


def _objects(answer: Mapping[str, Any], key: str) -> list[dict[str, Any]]:
    value = answer.get(key)
    return [item for item in value if isinstance(item, dict)] if isinstance(value, list) else []


def _is_empty(answer: Mapping[str, Any]) -> bool:
    return not any(isinstance(value, list) and value for value in answer.values())


def _page_of(answer: dict[str, Any], items: Sequence[M]) -> VizPortalPage[M]:
    return VizPortalPage(
        items=tuple(items),
        total_count=_int(answer.get("totalCount")),
        more_items=answer.get("moreItems") is True,
        raw=answer,
    )


def _join(answer: Mapping[str, Any], key: str, contents_key: str, model: type[M]) -> list[M]:
    """Build the items of a page, with the owners and projects that the page lists separately."""
    items = _objects(answer, key)
    owners = {user.id: user for user in map(ContentUser.from_json, _objects(answer, "users")) if user.id is not None}
    projects: dict[int, ContentProject] = {}
    for entry in _objects(answer, "projects"):
        contents = entry.get("contents")
        ids = contents.get(contents_key) if isinstance(contents, dict) else None
        for content_id in ids if isinstance(ids, list) else []:
            number = _int(content_id)
            if number is not None:
                projects[number] = ContentProject.from_json(entry)
    # Data sources have two IDs. The one the projects refer to is the one that all entries on the page match.
    id_name = next(
        (name for name in ("id", "datasourceId") if projects.keys() <= {_int(item.get(name)) for item in items}), None
    )
    return [
        model.from_json(
            item,
            owner=owners.get(_int(item.get("ownerId")) or -1),
            project=projects.get(_int(item.get(id_name)) or -1) if id_name else None,
        )
        for item in items
    ]


def _by_luid(items: Iterable[L], luid: str) -> L | None:
    return next((item for item in items if (item.luid or "").lower() == luid.strip().lower()), None)


def _error_of(method_name: str, errors: Any) -> ErrorType | None:
    if not errors:
        return None
    first = errors[0] if isinstance(errors, list) else errors
    code = _int(first.get("code")) if isinstance(first, dict) else None
    message = first.get("message") if isinstance(first, dict) else None
    return ErrorType(
        code=100 if code is None else code,
        summary=f"VizPortal method {method_name} failed",
        detail=str(message) if message else "VizPortal gives no further information",
    )
