"""Events a webhook can react to."""

from enum import Enum


class WebhookEvent(Enum):
    """Events a webhook can react to."""

    DATASOURCE_CREATED = "datasource-created"
    DATASOURCE_UPDATED = "datasource-updated"
    DATASOURCE_DELETED = "datasource-deleted"
    DATASOURCE_REFRESH_STARTED = "datasource-refresh-started"
    DATASOURCE_REFRESH_SUCCEEDED = "datasource-refresh-succeeded"
    DATASOURCE_REFRESH_FAILED = "datasource-refresh-failed"
    FLOW_COMPLETED = "flow-completed"
    LABEL_CREATED = "label-created"
    LABEL_UPDATED = "label-updated"
    LABEL_DELETED = "label-deleted"
    VIEW_DELETED = "view-deleted"
    WORKBOOK_CREATED = "workbook-created"
    WORKBOOK_UPDATED = "workbook-updated"
    WORKBOOK_DELETED = "workbook-deleted"
    WORKBOOK_REFRESH_STARTED = "workbook-refresh-started"
    WORKBOOK_REFRESH_SUCCEEDED = "workbook-refresh-succeeded"
    WORKBOOK_REFRESH_FAILED = "workbook-refresh-failed"
