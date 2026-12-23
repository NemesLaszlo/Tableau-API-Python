"""File formats of a published data source. Tableau 2024.2 and later refuse tde."""

from enum import Enum


class DatasourceFileType(Enum):
    """File formats of a published data source. Tableau 2024.2 and later refuse tde."""

    hyper = "hyper"
    tds = "tds"
    tdsx = "tdsx"
    tde = "tde"
