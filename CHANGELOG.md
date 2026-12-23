# Changelog

## 2.1.0 (2026-12-23)

The first release that was tried out on real sites: Tableau Server 2025.1.5 and Tableau Cloud 2026.3.

### Added

- `client.vizportal.find_group`, and more VizPortal fields: `luid`, `minimum_site_role`, `grant_license_mode` and
  `external_user_enabled` of groups, `description` of data sources, `auth_setting` of users, `last_sent_at` and
  `detailed_message` of subscriptions.
- The documentation explains lineage queries and what to expect of VizPortal's lists and IDs.

### Fixed

- `user_name` of VizPortal users and content owners was always `None`.
- `query_extract_refreshes_for_schedule` and `query_subscriptions_for_schedule` failed on Tableau Cloud.
- Tags with a space or comma added through the REST API became several tags.
- Enum values that servers write in another case than Tableau's schema, such as `daily` or `PROJECT`, are now read as
  enum members instead of text with a warning.

### Changed

- `client.vizportal.query_schedules` raises `TableauOnlineNotSupportedException` on Tableau Cloud, which refuses the
  request.

## 2.0.0 (2026-12-23)

A new core, VizPortal, the Metadata API and REST API 3.30. Method names and the order of their arguments are unchanged.

### Added

- `client.vizportal`: a client for VizPortal, the undocumented API behind Tableau's web pages.
- `client.metadata`: GraphQL queries, databases, tables, columns and data quality warnings.
- `client.webhooks`, `client.custom_views`, `client.data_alerts` and `client.group_sets`.
- One-call publishing of files of any size: `publish_workbook_file`, `publish_datasource_file`, `publish_flow_file`, and
  variants that run as a background job. Flows can be published, downloaded and deleted.
- `client.paginate` iterates over any list method; `wait_for_job` waits for a background job.
- `save_*` methods stream downloads to disk.
- `sign_in_with_jwt`; sessions sign out at the end of a `with` block and can be built from an existing token.
- `client.request` for REST endpoints without a method.
- Updates of schedules, days for weekly and monthly schedules, updates of Active Directory groups, PowerPoint export,
  `map_assets_to` when removing a user, and new names or descriptions in several update methods.
- The API version is negotiated with the server when none is given.
- Retries for throttled requests and failed reads, and `ca_bundle` for a company's own certificate authority.
- Offline tests, CI on Python 3.11 to 3.14, and documentation with diagrams.

### Changed

- **Python 3.11** is the minimum.
- The models are generated from schema 3.30 (before: 3.23). They take **keyword arguments only**, and enums such as
  `SiteRoleType` are now also strings.
- An endpoint returns its object or raises. Where 1.x returned `None` for an answer without the expected element,
  `TableauResponseException` is raised.
- A missing required argument raises `ValueError` before anything is sent.
- `create_monthly_schedule` runs on day 1 unless `day_to_run` says otherwise, and `create_hourly_schedule` needs an
  interval.
- `lxml`, `typing-extensions` and `urllib3` are no longer direct dependencies.
- Tokens and passwords are never sent to another host by a redirect.

### Fixed

- Downloads and exports (workbooks, images, PDF, CSV, Excel, thumbnails) failed with `TypeError`.
- Error details from Tableau were lost, and `TableauRequestException.details` was always empty.
- Schedules were created, but reported as an error.
- Uploads are sent as `multipart/mixed`, as Tableau expects, and `publish_workbook` accepts `connections`.
- `update_project` changed the content permissions without being asked to; connection updates switched off the embedded
  password; `add_user_to_site` always sent an authentication setting.
- The methods that delete permissions used the names of Python's enum members in the URL.
- `get_extract_refresh_task` used a wrong path, and `delete_group` was refused on Tableau Cloud.
- `add_*_to_favorites` returned `None`; `add_workbook_to_schedule` now returns the task.
- Tags, filters and other values are escaped in URLs.
- API versions above 3.23 were compared incorrectly.

### Removed

- From the models, following Tableau's schema: `SiteType.data_story_enabled` and
  `ExplanationTypeType.DATA_MONITORING_CANDIDATE`.

## 1.0.2

Last release of the first version.
