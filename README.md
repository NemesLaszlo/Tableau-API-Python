# Tableau API Client for Python

[![PyPI](https://img.shields.io/pypi/v/tableau-api-client)](https://pypi.org/project/tableau-api-client/)
[![Python](https://img.shields.io/pypi/pyversions/tableau-api-client)](https://pypi.org/project/tableau-api-client/)
[![CI](https://github.com/NemesLaszlo/Tableau-API-Python/actions/workflows/ci.yml/badge.svg)](https://github.com/NemesLaszlo/Tableau-API-Python/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/NemesLaszlo/Tableau-API-Python/blob/main/LICENSE)

A typed Python client for Tableau Server and Tableau Cloud that covers three APIs with one sign-in:

- the **REST API**, with models generated from Tableau's own schema (up to version 3.30),
- the **Metadata API**, for lineage queries in GraphQL and data quality warnings,
- **VizPortal**, the undocumented API behind Tableau's web pages, for bulk actions and details the REST API lacks.

![One session is used for the REST API, the Metadata API and VizPortal](https://raw.githubusercontent.com/NemesLaszlo/Tableau-API-Python/main/docs/images/overview.svg)

> Not affiliated with or endorsed by Tableau or Salesforce. Tableau is a trademark of Salesforce, Inc.

## Install

```bash
pip install tableau-api-client
```

Needs Python 3.11 or newer. The only direct dependencies are `requests` and `xsdata`.

## Quick start

```python
from tableau_api_client import TableauApiClient

client = TableauApiClient("https://tableau.example.com")

# Signs out at the end of the block. Leave the site out for the Default site.
with client.authentication.sign_in_with_pat("token-name", "token-secret", "MySite") as session:
    # paginate() fetches page after page from any list method.
    for workbook in client.paginate(
        client.workbooks_views.query_workbooks_for_site, session, filter_expression="projectName:eq:Finance"
    ):
        print(workbook.name, workbook.project.name, workbook.updated_at)
```

The client asks the server for its REST API version and uses the newest one both support. Pass `api_version="3.24"` to
fix it.

Other ways to sign in are `sign_in` (user name and password) and `sign_in_with_jwt` (connected apps). If you already
have a token, use `TableauSession(token=..., site_id=...)`.

## VizPortal

VizPortal is what Tableau's web pages call. It takes the same session, and most actions accept one ID or many:

```python
vizportal = client.vizportal

# Everything on the site, with owner and project already joined in.
for workbook in vizportal.query_workbooks(session):
    print(workbook.id, workbook.luid, workbook.name, workbook.project, workbook.owner)

# Hand over all workbooks of someone who left, in one request.
old_owner = vizportal.find_user(session, "LUID of the old owner")
new_owner = vizportal.find_user(session, "LUID of the new owner")
ids = [workbook.id for workbook in vizportal.query_workbooks(session) if workbook.owner_id == old_owner.id]
if ids:
    vizportal.change_workbooks_owner(session, ids, new_owner.id)

# Run everything on a schedule now (Tableau Server).
nightly = next(schedule for schedule in vizportal.query_schedules(session) if schedule.name == "Nightly")
vizportal.run_schedules(session, nightly.id)

# Call any other method that the web pages use.
answer = vizportal.request(session, "getSessionInfo")
```

VizPortal uses **integer IDs**, not the LUIDs of the REST API; the `find_*` methods translate. Tableau does not document
or support it and may change it in any release, so test it against the version you run. The
[VizPortal guide](https://github.com/NemesLaszlo/Tableau-API-Python/blob/main/docs/vizportal.md) lists all methods.

## Examples

### Publish

```python
from tableau_api_client import ConnectionCredentialsType, ConnectionType

connection = ConnectionType(
    server_address="db.example.com",
    connection_credentials=ConnectionCredentialsType(name="reader", password="secret", embed="true"),
)
workbook = client.publishing.publish_workbook_file(
    session, "Sales.twbx", project_id, connections=[connection], overwrite=True
)

# Large files are always uploaded in parts. For slow ones, let Tableau process them in the background too:
job = client.publishing.publish_datasource_file_as_job(session, "Sales.hyper", project_id, overwrite=True)
client.jobs_tasks_schedules.wait_for_job(session, job, timeout=3600)
```

### Download and export

```python
from tableau_api_client import PageType, TableauImageWidth

path = client.workbooks_views.save_workbook(session, workbook_id, "backup/")  # streams to disk

png = client.workbooks_views.query_view_image(
    session, view_id, TableauImageWidth.High_1568, filters=[("Region", "EMEA")], max_age=1
)
with open("view.png", "wb") as file:
    file.write(png.read())

pdf = client.workbooks_views.query_view_pdf(session, view_id, PageType.A4)
```

### Refresh an extract and wait

```python
from tableau_api_client import TableauJobException

job = client.datasources.update_data_source_now(session, datasource_id)
try:
    client.jobs_tasks_schedules.wait_for_job(session, job, timeout=1800)
except TableauJobException as error:
    print(error)  # includes Tableau's notes on what went wrong
```

### Permissions

```python
from tableau_api_client import CapabilityTypeName, grantee_capabilities

client.permissions.add_project_permissions(
    session,
    project_id,
    [grantee_capabilities(group_id=group_id, allow=[CapabilityTypeName.READ], deny=[CapabilityTypeName.WRITE])],
)
```

### Lineage

Lineage shows where the data of a workbook comes from: database → table → data source → workbook. It answers questions
such as "which workbooks break if I change this table?". Tableau offers it through its Metadata API, which is queried in
[GraphQL](https://graphql.org/learn/): you name the fields you want and get exactly those back. This lists each workbook
with the database tables it reads:

```python
query = """
query ($first: Int, $after: String) {
  workbooksConnection(first: $first, after: $after) {
    nodes { name upstreamTables { name database { name } } }
    pageInfo { hasNextPage endCursor }
  }
}"""
for workbook in client.metadata.graphql_nodes(session, query):
    print(workbook["name"], [table["name"] for table in workbook["upstreamTables"]])
```

And the other way around, everything that depends on one table:

```python
query = """
query ($table: String) {
  databaseTables(filter: {name: $table}) {
    database { name }
    downstreamWorkbooks { name projectName owner { username } }
  }
}"""
for table in client.metadata.graphql(session, query, {"table": "orders"})["data"]["databaseTables"]:
    print(table["database"]["name"], [workbook["name"] for workbook in table["downstreamWorkbooks"]])
```

`graphql_nodes` fetches all pages of a `...Connection` query, `graphql` runs any query once. On Tableau Server, an
administrator has to switch the Metadata API on. You can try out queries in the browser at
`https://<your server>/metadata/graphiql`.

### Endpoints without a method

`client.request` reaches any REST endpoint, and the models cover the whole schema:

```python
answer = client.request("GET", session, "sites", session.site_id, "virtualConnections", params=[("pageSize", 100)])
for connection in answer.virtual_connections.virtual_connection:
    print(connection.name)
```

## What is covered

| Attribute of the client | Content |
|---|---|
| `authentication` | Sign in with password, personal access token or JWT; impersonate; switch site; sign out |
| `workbooks_views` | Workbooks and views: query, download, export (PNG, PDF, CSV, Excel, PowerPoint), tag, refresh, update |
| `custom_views` | Custom views: query, export, rename, change owner, delete |
| `datasources` | Published data sources and their connections |
| `flows` | Prep flows, runs, tasks and linked tasks |
| `publishing` | Workbooks, data sources and flows of any size |
| `projects` | Projects |
| `permissions` | Permissions on content and default permissions of projects |
| `users_groups`, `group_sets` | Users, groups, Active Directory imports, group sets |
| `jobs_tasks_schedules` | Background jobs, extract refresh tasks, server schedules |
| `subscriptions`, `data_alerts`, `webhooks` | Notifications |
| `favorites`, `revisions` | Favorites, earlier versions of content |
| `sites`, `server` | Sites, server information |
| `metadata` | GraphQL, databases, tables, columns, data quality warnings |
| `vizportal` | [Workbooks, data sources, projects, users, groups, schedules, extract refreshes, subscriptions](https://github.com/NemesLaszlo/Tableau-API-Python/blob/main/docs/vizportal.md) |

Each method has a docstring, and each request it sends is listed in
[`tests/all_requests.txt`](https://github.com/NemesLaszlo/Tableau-API-Python/blob/main/tests/all_requests.txt).

## Compared with the official library

[`tableauserverclient`](https://github.com/tableau/server-client-python) is Tableau's own library. This comparison is
with its version 0.42 (December 2026):

| | `tableau-api-client` | `tableauserverclient` |
|---|---|---|
| Maintained by Tableau | no | **yes** |
| VizPortal | **yes** | no |
| Models | generated from Tableau's XML schema 3.30 | written by hand |
| Signed-in state | in a session object you pass, so one client serves many users and sites | in the `Server` object |
| Endpoints without a method | `client.request` with typed models | build the request yourself |
| Virtual connections, OIDC settings, extension settings | through `client.request` | **own methods** |
| Hidden pagination | `client.paginate(...)`, `vizportal` iterators | `Pager`, `QuerySet` |

If you want support from Tableau, use the official library. If you need VizPortal or work with many users at once, this
one fits better. Both can be used side by side.

## Behavior worth knowing

- **Errors.** Everything the package raises derives from `TableauException`. `TableauRequestException` carries
  `status_code` and Tableau's own `details` (`code`, `summary`, `detail`). Network failures come as the exceptions of
  `requests`.
- **Checks before sending.** An endpoint newer than the API version raises `TableauApiVersionException`; a server-only
  one on Tableau Cloud raises `TableauOnlineNotSupportedException`. With `strict_api_version_check=False` the first is
  only logged.
- **Retries.** HTTP 429 is retried after the time the server asks for. Reads are also retried after 502, 503, 504 or a
  lost connection. Other writes are never repeated, as the first attempt may have worked.
- **Redirects.** Tokens and passwords are not sent to another host or from https to http.
- **Threads.** A client can be shared between threads. In async code, use `await asyncio.to_thread(method, ...)`.
- **Newer servers.** Elements the schema does not know are ignored. An unknown enum value is kept as text, with a
  warning.

```python
from datetime import timedelta

client = TableauApiClient(
    "https://tableau.example.com",
    api_version="3.24",
    timeout=timedelta(minutes=10),
    ca_bundle="company-ca.pem",
    max_retries=5,
)
```

How the parts work together is described in
[docs/architecture.md](https://github.com/NemesLaszlo/Tableau-API-Python/blob/main/docs/architecture.md).

## Upgrading from 1.x

Method names and the order of their arguments are the same. The
[changelog](https://github.com/NemesLaszlo/Tableau-API-Python/blob/main/CHANGELOG.md) lists what is different; most
important are Python 3.11 as the minimum, models that take keyword arguments only, and errors raised where 1.x returned
`None`.

## Development

```bash
pip install -e ".[dev]"
python -m pytest        # needs no Tableau: a local server plays its part
ruff check . && ruff format --check . && mypy
python scripts/generate_models.py 3.30   # rebuild the models from Tableau's schema
```

Version 2.1 was also tried out on Tableau Server 2025.1.5 and Tableau Cloud 2026.3. If something behaves differently on
your version, please [open an issue](https://github.com/NemesLaszlo/Tableau-API-Python/issues).

`tests/test_live.py` runs read-only checks against a real server when `TABLEAU_URL`, `TABLEAU_TOKEN_NAME`,
`TABLEAU_TOKEN_SECRET` and `TABLEAU_SITE` are set.

## License

[MIT](https://github.com/NemesLaszlo/Tableau-API-Python/blob/main/LICENSE)
