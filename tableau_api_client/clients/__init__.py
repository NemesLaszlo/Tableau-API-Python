"""The endpoint groups of the REST API. Use them through :class:`~tableau_api_client.TableauApiClient`."""

from .tableau_authentication import TableauAuthenticationClient
from .tableau_custom_views import TableauCustomViewsClient
from .tableau_data_alerts import TableauDataAlertsClient
from .tableau_datasources import TableauDatasourcesClient
from .tableau_favorites import TableauFavoritesClient
from .tableau_flows import TableauFlowsClient
from .tableau_group_sets import TableauGroupSetsClient
from .tableau_jobs_tasks_schedules import TableauJobsTasksSchedulesClient
from .tableau_metadata import TableauMetadataClient
from .tableau_permissions import TableauPermissionsClient, grantee_capabilities
from .tableau_projects import TableauProjectsClient
from .tableau_publishing import TableauPublishingClient
from .tableau_revisions import TableauRevisionsClient
from .tableau_server import TableauServerInfoClient
from .tableau_sites import TableauSitesClient
from .tableau_subscriptions import TableauSubscriptionsClient
from .tableau_users_groups import TableauUsersGroupsClient
from .tableau_webhooks import TableauWebhooksClient
from .tableau_workbooks_views import TableauWorkbooksViewsClient

__all__ = [
    "TableauAuthenticationClient",
    "TableauCustomViewsClient",
    "TableauDataAlertsClient",
    "TableauDatasourcesClient",
    "TableauFavoritesClient",
    "TableauFlowsClient",
    "TableauGroupSetsClient",
    "TableauJobsTasksSchedulesClient",
    "TableauMetadataClient",
    "TableauPermissionsClient",
    "TableauProjectsClient",
    "TableauPublishingClient",
    "TableauRevisionsClient",
    "TableauServerInfoClient",
    "TableauSitesClient",
    "TableauSubscriptionsClient",
    "TableauUsersGroupsClient",
    "TableauWebhooksClient",
    "TableauWorkbooksViewsClient",
    "grantee_capabilities",
]
