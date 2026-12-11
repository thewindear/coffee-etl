"""Dual-mode HTML/JSON/stream extraction utilities."""

from coffee_etl.extract.encoding import decode_bytes
from coffee_etl.extract.executor import ParseExecutor
from coffee_etl.extract.html import HTMLDocument
from coffee_etl.extract.json import JSONDocument
from coffee_etl.extract.stream import (
    XMLElementSnapshot,
    stream_json_items,
    stream_jsonl,
    stream_xml_elements,
)

__all__ = [
    "HTMLDocument",
    "JSONDocument",
    "ParseExecutor",
    "XMLElementSnapshot",
    "decode_bytes",
    "stream_json_items",
    "stream_jsonl",
    "stream_xml_elements",
]
