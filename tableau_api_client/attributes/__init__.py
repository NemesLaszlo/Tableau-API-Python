"""Decorators that describe an endpoint: its minimum API version and whether Tableau Cloud has it."""

from .api_version_attribute import ApiVersionAttribute
from .on_premise_only_attribute import OnPremiseOnlyAttribute

__all__ = ["ApiVersionAttribute", "OnPremiseOnlyAttribute"]
