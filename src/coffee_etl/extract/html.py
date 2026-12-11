"""Non-blocking HTML document parser backed by selectolax."""

from __future__ import annotations

import asyncio
import re

from selectolax.lexbor import LexborHTMLParser, LexborNode

from coffee_etl.extract.encoding import decode_bytes
from coffee_etl.extract.executor import ParseExecutor

_META_CHARSET_RE = re.compile(
    rb"""<meta[^>]+charset\s*=\s*["']?\s*([a-zA-Z0-9_-]+)""",
    re.IGNORECASE,
)


def _sniff_meta_charset(raw: bytes) -> str | None:
    match = _META_CHARSET_RE.search(raw[:2048])
    if match:
        return match.group(1).decode("ascii", errors="ignore")
    return None


class HTMLDocument:
    """Wrapper around selectolax HTMLParser with convenient extraction helpers."""

    def __init__(self, parser: LexborHTMLParser, encoding: str = "utf-8") -> None:
        self._parser = parser
        self.encoding = encoding

    @classmethod
    def parse(
        cls,
        raw: bytes | str,
        *,
        hint_encoding: str | None = None,
        strict_encoding: bool = True,
    ) -> HTMLDocument:
        """Synchronously parse HTML bytes or text (intended for worker thread execution)."""
        if isinstance(raw, bytes):
            effective_hint = hint_encoding or _sniff_meta_charset(raw)
            text, detected = decode_bytes(
                raw,
                hint_encoding=effective_hint,
                strict=strict_encoding,
            )
        else:
            text, detected = raw, "utf-8"
        return cls(LexborHTMLParser(text), encoding=detected)

    @classmethod
    async def parse_async(
        cls,
        raw: bytes | str,
        *,
        executor: ParseExecutor | None = None,
        hint_encoding: str | None = None,
        strict_encoding: bool = True,
    ) -> HTMLDocument:
        """Parse HTML in a bounded ParseExecutor (or asyncio.to_thread) without blocking loop."""
        if executor is not None:
            return await executor.run(
                cls.parse,
                raw,
                hint_encoding=hint_encoding,
                strict_encoding=strict_encoding,
            )
        return await asyncio.to_thread(
            cls.parse,
            raw,
            hint_encoding=hint_encoding,
            strict_encoding=strict_encoding,
        )

    def css(self, selector: str) -> list[LexborNode]:
        """Return all matching selectolax LexborNodes."""
        return list(self._parser.css(selector))

    def css_first(self, selector: str) -> LexborNode | None:
        """Return the first matching selectolax LexborNode or None."""
        return self._parser.css_first(selector)

    def css_first_text(self, selector: str, *, strip: bool = True) -> str | None:
        """Extract text from the first matching CSS selector."""
        node = self._parser.css_first(selector)
        if node is None:
            return None
        return node.text(strip=strip)

    def css_text_list(self, selector: str, *, strip: bool = True) -> list[str]:
        """Extract text from all matching CSS selectors."""
        return [node.text(strip=strip) for node in self._parser.css(selector)]

    def css_first_attr(self, selector: str, attr: str) -> str | None:
        """Extract an attribute value from the first matching CSS selector."""
        node = self._parser.css_first(selector)
        if node is None:
            return None
        return node.attributes.get(attr)

    def text(self, *, strip: bool = True) -> str:
        """Return full document text."""
        return self._parser.text(strip=strip)
