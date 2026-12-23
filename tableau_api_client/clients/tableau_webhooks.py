"""Webhooks."""

from __future__ import annotations

from ..attributes import ApiVersionAttribute
from ..enums import WebhookEvent
from ..models import ts_api
from ..models.tableau_session import TableauSession
from ..models.ts_api import (
    WebhookDestinationHttpType,
    WebhookDestinationHttpTypeMethod,
    WebhookDestinationType,
    WebhookListType,
    WebhookSourceType,
    WebhookTestResultType,
    WebhookType,
)
from ._base import BaseClient


class TableauWebhooksClient(BaseClient):
    """Webhooks, with which Tableau calls an https address when something happens on the site."""

    namespace = "webhooks"

    @ApiVersionAttribute(3, 6)
    def create_webhook(self, session: TableauSession, name: str, event: WebhookEvent, url: str) -> WebhookType:
        """Create a webhook.

        Args:
            session: The session to use.
            name: Its name.
            event: The event it reacts to.
            url: The https address Tableau sends a POST request to.
        """
        words = event.value.split("-")
        source_class = getattr(ts_api, f"WebhookSourceEvent{''.join(word.title() for word in words)}Type")
        source = WebhookSourceType(**{f"webhook_source_event_{'_'.join(words)}": source_class()})
        http = WebhookDestinationHttpType(method=WebhookDestinationHttpTypeMethod.POST, url=url)
        webhook = WebhookType(
            name=name, webhook_source=source, webhook_destination=WebhookDestinationType(webhook_destination_http=http)
        )
        return self._one(WebhookType, "POST", session, "webhooks", body=webhook)

    @ApiVersionAttribute(3, 6)
    def query_webhooks(self, session: TableauSession) -> list[WebhookType]:
        """List the webhooks of the site."""
        found = self._find(WebhookListType, "GET", session, "webhooks")
        return found.webhook if found else []

    @ApiVersionAttribute(3, 6)
    def query_webhook(self, session: TableauSession, webhook_id: str) -> WebhookType:
        """Get a webhook."""
        return self._one(WebhookType, "GET", session, "webhooks", webhook_id)

    @ApiVersionAttribute(3, 6)
    def test_webhook(self, session: TableauSession, webhook_id: str) -> WebhookTestResultType:
        """Let Tableau call the webhook's address with test data, and return the status and body it got."""
        return self._one(WebhookTestResultType, "GET", session, "webhooks", webhook_id, "test")

    @ApiVersionAttribute(3, 6)
    def delete_webhook(self, session: TableauSession, webhook_id: str) -> None:
        """Delete a webhook."""
        self._send("DELETE", session, "webhooks", webhook_id)
