"""Assets that can carry a data quality warning."""

from enum import Enum


class MetadataContentType(Enum):
    """Assets that can carry a data quality warning."""

    database = "database"
    table = "table"
    datasource = "datasource"
    flow = "flow"
    column = "column"
