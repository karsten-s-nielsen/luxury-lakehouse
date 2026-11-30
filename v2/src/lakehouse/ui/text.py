"""Text from data in a Markdown value of a page (telemetry spec §20.4, O11).

A `Text` element renders Markdown. A text that comes from the lake (a match name, an error type, a library name) must
show as it is written: `plain` makes it inert for the running text, and `code` gives it as a code span. Every page
that puts a text from data into a Markdown value takes these two functions. The module imports no Taipy and no lake
package, so the data module of the public page can use it.
"""

from __future__ import annotations

import re
from typing import Final

__all__ = ["code", "plain"]

# The characters that start a Markdown construct anywhere in a line: an escape, a code span, emphasis, a link or an
# image, a tag or an autolink, an entity, a heading, and (with the GFM extensions) a table and a strikethrough.
_MARKDOWN_MARK: Final = re.compile(r"[\\`*_\[\]<>&#|~]")
# What starts a block at the start of a text: a numbered list (`1. FC Köln`), a bullet, a rule or a heading underline.
_BLOCK_START: Final = re.compile(r"^(?:(\d{1,9})([.)])(?=\s|$)|([-+=]))")
_BACKTICKS: Final = re.compile(r"`+")


def _inert_start(found: re.Match[str]) -> str:
    number, delimiter, marker = found.groups()
    return f"{number}\\{delimiter}" if number else f"\\{marker}"


def plain(text: str) -> str:
    """Text from data for the running text of a Markdown value. Each character that Markdown gives a meaning to gets
    a backslash, and the text becomes one line, so the page shows the text as it is written: it cannot add emphasis,
    a link, an image, a list or a new block."""
    one_line = " ".join(text.split())
    return _BLOCK_START.sub(_inert_start, _MARKDOWN_MARK.sub(r"\\\g<0>", one_line))


def code(text: str) -> str:
    """Text from data as a Markdown code span. In a code span every character is literal (an entity or a backslash
    would show as written), so the text is not changed. The fence is longer than each run of backticks in the text,
    so the text cannot end the span."""
    one_line = " ".join(text.split())
    if not one_line:
        return "`(empty)`"
    fence = "`" * (max((len(run) for run in _BACKTICKS.findall(one_line)), default=0) + 1)
    pad = " " if one_line[0] == "`" or one_line[-1] == "`" else ""
    return f"{fence}{pad}{one_line}{pad}{fence}"
