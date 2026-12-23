"""Client for the Tableau REST API, the Metadata API and VizPortal.

Example::

    from tableau_api_client import TableauApiClient

    client = TableauApiClient("https://tableau.example.com")
    with client.authentication.sign_in_with_pat("token-name", "token-secret", "MySite") as session:
        for workbook in client.paginate(client.workbooks_views.query_workbooks_for_site, session):
            print(workbook.name)
"""

import logging as _logging

from . import attributes, clients, enums, exceptions, models, vizportal
from ._version import __version__
from .attributes import *  # noqa: F403
from .clients import *  # noqa: F403
from .enums import *  # noqa: F403
from .exceptions import *  # noqa: F403
from .models import *  # noqa: F403
from .tableau_api_client import TableauApiClient
from .vizportal import VizPortalClient

# The models of VizPortal stay in tableau_api_client.vizportal, as they have names such as Workbook.
__all__ = [  # noqa: PLE0604
    "TableauApiClient",
    "VizPortalClient",
    "__version__",
    *attributes.__all__,
    *clients.__all__,
    *enums.__all__,
    *exceptions.__all__,
    *models.__all__,
    "vizportal",
]

# Where log output goes is up to the application.
_logging.getLogger("tableau_api_client").addHandler(_logging.NullHandler())
