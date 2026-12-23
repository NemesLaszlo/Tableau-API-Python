# VizPortal guide

VizPortal is the JSON API that Tableau's web pages call. `client.vizportal` makes it usable from Python with the session
of a normal REST sign-in.

> Tableau does not document or support VizPortal and may change it in any release. Try your calls on a test site of the
> same version first, above all those that delete something.

## When to use it

Use the REST API where it does the job, as it is the supported one. VizPortal helps when you want to

- act on many items in one request: move, change owner, tag, delete, change role or group membership;
- run all tasks of a schedule now, or move extract refreshes and subscriptions between schedules;
- read what the web pages show, such as the next run and number of tasks of a schedule or failed subscriptions;
- reach something only the web pages can do, with `request`.

## IDs

VizPortal identifies everything by an integer. The REST API uses LUIDs. Workbooks, data sources, projects, users and
groups have both, so they are the bridge between the two:

```mermaid
flowchart LR
    rest["REST API<br/>workbook.id = 'a1b2-…' (LUID)"]
    viz["VizPortal<br/>workbook.id = 1337<br/>workbook.luid = 'a1b2-…'"]
    rest -- "vizportal.find_workbook(session, luid)" --> viz
    viz -- "workbook.luid" --> rest
```

`find_workbook`, `find_datasource`, `find_project`, `find_user` and `find_group` read the list until they meet the LUID. To translate
many, build a dictionary once:

```python
workbook_ids = {workbook.luid: workbook.id for workbook in client.vizportal.query_workbooks(session)}
```

**Overwriting a data source gives it a new integer ID**, while its LUID stays the same. Store LUIDs, and look the integer
up shortly before you use it.

Schedules, extract refreshes and subscriptions have only the integer. A LUID passed where an integer belongs
raises `ValueError` before anything is sent.

## What a call does

```mermaid
sequenceDiagram
    participant You
    participant Client as client.vizportal
    participant Tableau
    You->>Client: query_workbooks(session)
    loop until there are no more items
        Client->>Tableau: POST /vizportal/api/web/v1/getWorkbooks<br/>session cookie and XSRF token
        Tableau-->>Client: workbooks, users, projects
        Client-->>You: workbooks with owner and project
    end
```

Queries return iterators and fetch a page only when you get to it. An error of VizPortal, which often comes with HTTP
200, raises `TableauRequestException` with VizPortal's number in `details.code`.

## Methods

`ids` stands for one ID or any iterable of IDs.

| Topic | Read | Change |
|---|---|---|
| Workbooks | `query_workbooks`, `query_workbook_pages`, `find_workbook` | `move_workbooks`, `rename_workbook`, `change_workbooks_owner`, `delete_workbooks`, `add_tags_to_workbooks`, `remove_tags_from_workbooks` |
| Data sources | `query_datasources`, `query_datasource_pages`, `find_datasource` | `move_datasources`, `rename_datasource`, `change_datasources_owner`, `delete_datasources`, `add_tags_to_datasources`, `remove_tags_from_datasources` |
| Projects | `query_projects`, `find_project` | `move_projects`, `rename_project`, `change_projects_owner`, `delete_projects` |
| Users | `query_users`, `find_user`, `query_groups_of_users` | `change_users_role`, `delete_users` |
| Groups | `query_groups`, `find_group`, `query_group_users` | `change_group_membership`, `delete_groups` |
| Schedules (Tableau Server) | `query_schedules` | `run_schedules` |
| Extract refreshes | `query_extract_refreshes_for_workbook`, `query_extract_refreshes_for_datasource`, `query_extract_refreshes_for_schedule` | `change_extract_refreshes_schedule`, `run_extract_refreshes`, `delete_extract_refreshes` |
| Subscriptions | `query_subscriptions_for_workbook`, `query_subscriptions_for_schedule` | `change_subscriptions_schedule`, `delete_subscriptions` |
| Session | `get_session_info`, `get_current_site_id` | |
| Anything else | `request`, `paginate` | `request` |

The models are in `tableau_api_client.vizportal`. Fields VizPortal leaves out are `None`, and `raw` holds the complete
JSON object, so new fields are available before this package knows them.

## Worth knowing

These were seen on Tableau Server 2025.1.5 and Tableau Cloud 2026.3:

- **Lists lag behind changes** by a second or two. A workbook you just published may not be found at once, and a renamed
  one may still show its old name.
- **Error code 11** means that there is no item with this ID, for example because a data source was overwritten.
- **Tableau Cloud does not list schedules.** There, each task has a schedule of its own. `query_schedules` raises
  `TableauOnlineNotSupportedException`; the ID of the schedule is in the `schedule_id` of an extract refresh.
- **Workbooks in a personal space** have no project, so their `project` is `None`.

## Examples

Move the subscriptions of one schedule to another (Tableau Server):

```python
site_id = client.vizportal.get_current_site_id(session)
schedules = {schedule.name: schedule.id for schedule in client.vizportal.query_schedules(session, site_id)}
subscriptions = client.vizportal.query_subscriptions_for_schedule(session, schedules["Hourly"], site_id)
ids = [subscription.id for subscription in subscriptions]
if ids:
    client.vizportal.change_subscriptions_schedule(session, ids, schedules["Daily"])
```

List users who have not signed in this year:

```python
from datetime import datetime, timezone

limit = datetime(2026, 1, 1, tzinfo=timezone.utc)
for user in client.vizportal.query_users(session):
    if user.last_sign_in is None or user.last_sign_in < limit:
        print(user.user_name, user.site_role, user.last_sign_in)
```

Move a user between groups in one request:

```python
client.vizportal.change_group_membership(session, 42, add_to=[7, 8], remove_from=9)
```

## Methods without a wrapper

Open the page in Tableau that does what you need, and watch the requests to `/vizportal/api/web/v1/` in the network tab
of the browser's developer tools. The body names the method and its parameters. Pass both to `request`:

```python
info = client.vizportal.request(session, "getSessionInfo")
```

For a method that returns a list in pages, `paginate` adds the paging and gives one JSON object after another. The last
argument here is the key of the list in the answer:

```python
for view in client.vizportal.paginate(session, "getViews", "views", order_by="name"):
    print(view)
```
