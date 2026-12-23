"""File formats of a Tableau Prep flow."""

from enum import Enum


class FlowFileType(Enum):
    """File formats of a Tableau Prep flow."""

    tfl = "tfl"
    tflx = "tflx"
