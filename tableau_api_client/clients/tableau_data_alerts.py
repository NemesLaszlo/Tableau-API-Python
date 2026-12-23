"""Data-driven alerts."""

from __future__ import annotations

from ..attributes import ApiVersionAttribute
from ..models.tableau_session import TableauSession
from ..models.ts_api import DataAlertListType, DataAlertType, DataAlertTypeFrequency, PaginationType, UserType
from ._base import BaseClient


class TableauDataAlertsClient(BaseClient):
    """Data-driven alerts, which email users when a value crosses a threshold."""

    namespace = "data_alerts"

    @ApiVersionAttribute(3, 2)
    def query_data_alerts(
        self, session: TableauSession, page_size: int = 100, page_number: int = 1
    ) -> tuple[PaginationType, list[DataAlertType]]:
        """List the alerts of the site, one page at a time."""
        return self._page(
            DataAlertListType,
            lambda found: found.data_alert,
            session,
            "dataAlerts",
            page_size=page_size,
            page_number=page_number,
        )

    @ApiVersionAttribute(3, 2)
    def query_data_alert(self, session: TableauSession, data_alert_id: str) -> DataAlertType:
        """Get an alert with its recipients."""
        return self._one(DataAlertType, "GET", session, "dataAlerts", data_alert_id)

    @ApiVersionAttribute(3, 2)
    def update_data_alert(
        self,
        session: TableauSession,
        data_alert_id: str,
        new_subject: str | None = None,
        new_frequency: DataAlertTypeFrequency | None = None,
        new_owner_id: str | None = None,
        new_public: bool | None = None,
    ) -> DataAlertType:
        """Change an alert. What is left None stays as it is."""
        alert = DataAlertType(
            subject=new_subject,
            frequency=new_frequency,
            public=new_public,
            owner=UserType(id=new_owner_id) if new_owner_id else None,
        )
        return self._one(DataAlertType, "PUT", session, "dataAlerts", data_alert_id, body=alert)

    @ApiVersionAttribute(3, 2)
    def add_user_to_data_alert(self, session: TableauSession, data_alert_id: str, user_id: str) -> UserType:
        """Add a recipient to an alert."""
        return self._one(UserType, "POST", session, "dataAlerts", data_alert_id, "users", body=UserType(id=user_id))

    @ApiVersionAttribute(3, 2)
    def remove_user_from_data_alert(self, session: TableauSession, data_alert_id: str, user_id: str) -> None:
        """Remove a recipient from an alert."""
        self._send("DELETE", session, "dataAlerts", data_alert_id, "users", user_id)

    @ApiVersionAttribute(3, 2)
    def delete_data_alert(self, session: TableauSession, data_alert_id: str) -> None:
        """Delete an alert."""
        self._send("DELETE", session, "dataAlerts", data_alert_id)
