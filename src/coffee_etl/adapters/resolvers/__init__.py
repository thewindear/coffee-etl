"""Lazy payload resolver adapters (Inline, File, HTTP, OSS, Composite)."""

from coffee_etl.adapters.resolvers.composite import CompositeResolver
from coffee_etl.adapters.resolvers.file import FileResolver
from coffee_etl.adapters.resolvers.http import HttpResolver
from coffee_etl.adapters.resolvers.inline import InlineResolver
from coffee_etl.adapters.resolvers.oss import (
    ObjectStorageReadClient,
    OssObjectData,
    OssResolver,
)

__all__ = [
    "CompositeResolver",
    "FileResolver",
    "HttpResolver",
    "InlineResolver",
    "ObjectStorageReadClient",
    "OssObjectData",
    "OssResolver",
]
