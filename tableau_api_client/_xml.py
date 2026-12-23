"""Reads and writes the tsResponse and tsRequest documents of the REST API."""

from __future__ import annotations

import types
import typing
from dataclasses import fields
from enum import EnumMeta, StrEnum
from functools import lru_cache
from typing import Any, TypeVar

from xsdata.exceptions import ConverterError
from xsdata.formats.converter import EnumConverter, converter
from xsdata.formats.dataclass.context import XmlContext
from xsdata.formats.dataclass.parsers import XmlParser
from xsdata.formats.dataclass.parsers.config import ParserConfig
from xsdata.formats.dataclass.parsers.handlers import XmlEventHandler
from xsdata.formats.dataclass.serializers import XmlSerializer
from xsdata.formats.dataclass.serializers.config import SerializerConfig

from .models import ts_api
from .models.ts_api import TsRequest, TsResponse

T = TypeVar("T")

NAMESPACE = "http://tableau.com/api"
_OLD_NAMESPACE = b"http://tableausoftware.com/api"

# Building the metadata of a class is the slow part of xsdata, so all clients share one context.
_CONTEXT = XmlContext()
# Newer servers send elements this schema does not know; they are skipped instead of failing the response.
_PARSER_CONFIG = ParserConfig(fail_on_unknown_properties=False, fail_on_unknown_attributes=False)
_SERIALIZER_CONFIG = SerializerConfig(xml_declaration=False)


class _LenientEnumConverter(EnumConverter):
    """Servers write some values differently than the schema, such as PROJECT for Project."""

    def deserialize(self, value: Any, data_type: EnumMeta | None = None, **kwargs: Any) -> Any:
        try:
            return super().deserialize(value, data_type, **kwargs)
        except ConverterError:
            for member in typing.cast(Any, data_type or ()):
                if _plain(member.value) == _plain(value):
                    return member
            raise


def _plain(value: Any) -> str:
    return str(value).strip().replace("_", "").lower()


# Registered for the enums of this package only, as xsdata's converters are shared by the whole process.
for _enum in vars(ts_api).values():
    if isinstance(_enum, type) and issubclass(_enum, StrEnum) and _enum is not StrEnum:
        converter.register_converter(_enum, _LenientEnumConverter())


def parse_response(content: bytes) -> TsResponse:
    """Parse a tsResponse document. API versions before 2.4 use an older namespace, which is translated."""
    content = content.replace(_OLD_NAMESPACE, NAMESPACE.encode())
    parser = XmlParser(config=_PARSER_CONFIG, context=_CONTEXT, handler=XmlEventHandler)
    return parser.from_bytes(content, TsResponse)


def find(response: TsResponse, cls: type[T]) -> T | None:
    """The first element of the response that is of the given class, or None."""
    for item in fields(response):
        value = getattr(response, item.name)
        if isinstance(value, cls):
            return value
        if isinstance(value, list):
            for entry in value:
                if isinstance(entry, cls):
                    return entry
    return None


@lru_cache(maxsize=1)
def _request_fields() -> dict[type, str]:
    """Which tsRequest field takes which class."""
    result: dict[type, str] = {}
    for name, hint in typing.get_type_hints(TsRequest, vars(ts_api)).items():
        if typing.get_origin(hint) in (types.UnionType, typing.Union):
            for option in typing.get_args(hint):
                if isinstance(option, type) and option not in (type(None), str):
                    result.setdefault(option, name)
    return result


def build_request(body: Any) -> bytes:
    """Serialize a model as a tsRequest document. None gives the empty request some calls require."""
    if isinstance(body, TsRequest):
        request = body
    elif body is None:
        request = TsRequest()
    else:
        field_name = _request_fields().get(type(body))
        if field_name is None:
            raise TypeError(f"{type(body).__name__} cannot be the body of a Tableau request")
        request = TsRequest(**{field_name: body})
    xml = XmlSerializer(context=_CONTEXT, config=_SERIALIZER_CONFIG).render(request, ns_map={None: NAMESPACE})
    # Requests go without a namespace, as in Tableau's documentation; every API version accepts that.
    return xml.replace(f' xmlns="{NAMESPACE}"', "", 1).encode()
