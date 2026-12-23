"""Subscriptions."""

from __future__ import annotations

from ..attributes import ApiVersionAttribute
from ..models.tableau_session import TableauSession
from ..models.ts_api import (
    PaginationType,
    ScheduleType,
    SubscriptionContentType,
    SubscriptionContentTypeType,
    SubscriptionListType,
    SubscriptionType,
    UserType,
)
from ._base import BaseClient


class TableauSubscriptionsClient(BaseClient):
    """Subscriptions, which email a view or workbook on a schedule."""

    namespace = "subscriptions"

    @ApiVersionAttribute(2, 3)
    def create_subscription(
        self,
        session: TableauSession,
        subscription_subject: str,
        content_type: SubscriptionContentTypeType,
        content_id: str,
        schedule_id: str,
        user_id: str,
    ) -> SubscriptionType:
        """Subscribe a user to a view or workbook.

        Args:
            session: The session to use.
            subscription_subject: Subject of the emails.
            content_type: Whether ``content_id`` is a view or a workbook.
            content_id: LUID of the content.
            schedule_id: LUID of the schedule.
            user_id: LUID of the user, who needs an email address.
        """
        subscription = SubscriptionType(
            subject=subscription_subject,
            content=SubscriptionContentType(type_value=content_type, id=content_id),
            schedule=ScheduleType(id=schedule_id),
            user=UserType(id=user_id),
        )
        return self._one(SubscriptionType, "POST", session, "subscriptions", body=subscription)

    @ApiVersionAttribute(2, 3)
    def query_subscription(self, session: TableauSession, subscription_id: str) -> SubscriptionType:
        """Get a subscription."""
        return self._one(SubscriptionType, "GET", session, "subscriptions", subscription_id)

    @ApiVersionAttribute(2, 3)
    def query_subscriptions(
        self, session: TableauSession, page_size: int = 100, page_number: int = 1
    ) -> tuple[PaginationType, list[SubscriptionType]]:
        """List the subscriptions of the site, one page at a time."""
        return self._page(
            SubscriptionListType,
            lambda found: found.subscription,
            session,
            "subscriptions",
            page_size=page_size,
            page_number=page_number,
        )

    @ApiVersionAttribute(2, 3)
    def update_subscription(
        self,
        session: TableauSession,
        subscription_id: str,
        new_subject: str | None = None,
        new_schedule_id: str | None = None,
    ) -> SubscriptionType:
        """Change the subject or the schedule of a subscription. What is left None stays as it is."""
        subscription = SubscriptionType(
            subject=new_subject, schedule=ScheduleType(id=new_schedule_id) if new_schedule_id else None
        )
        return self._one(SubscriptionType, "PUT", session, "subscriptions", subscription_id, body=subscription)

    @ApiVersionAttribute(2, 3)
    def delete_subscription(self, session: TableauSession, subscription_id: str) -> None:
        """Delete a subscription."""
        self._send("DELETE", session, "subscriptions", subscription_id)
