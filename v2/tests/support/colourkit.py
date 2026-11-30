"""The WCAG contrast ratio of two colours, for the tests of what a page draws itself (an SVG chart or graph).

The app has one theme: light words on dark paper (`web/main.py`, `dark_mode=True`). A word that a page draws on the
paper needs a contrast ratio of 4.5 or more against it (WCAG 2.1 AA for small text), and a line or an outline 3 or
more (WCAG 2.1, 1.4.11). The formulas are the ones of WCAG 2.1 ("relative luminance", "contrast ratio").
"""

from __future__ import annotations

import re
from typing import Final

__all__ = ["LINE_MINIMUM", "TEXT_MINIMUM", "contrast"]

#: The smallest contrast ratio of small text against its background (WCAG 2.1 AA, 1.4.3).
TEXT_MINIMUM: Final = 4.5
#: The smallest contrast ratio of a line or an outline that carries meaning (WCAG 2.1 AA, 1.4.11).
LINE_MINIMUM: Final = 3.0

_HEX: Final = re.compile(r"^#[0-9a-fA-F]{6}$")


def _luminance(colour: str) -> float:
    if not _HEX.match(colour):
        raise ValueError(f"not a #rrggbb colour: {colour!r}")
    channels = [int(colour[index : index + 2], 16) / 255 for index in (1, 3, 5)]
    linear = [value / 12.92 if value <= 0.04045 else ((value + 0.055) / 1.055) ** 2.4 for value in channels]
    return 0.2126 * linear[0] + 0.7152 * linear[1] + 0.0722 * linear[2]


def contrast(one: str, other: str) -> float:
    """The contrast ratio of two `#rrggbb` colours: 1 (the same) to 21 (black on white)."""
    lighter, darker = sorted((_luminance(one), _luminance(other)), reverse=True)
    return (lighter + 0.05) / (darker + 0.05)
