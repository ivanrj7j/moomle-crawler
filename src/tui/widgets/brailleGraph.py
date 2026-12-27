from __future__ import annotations

from collections import deque

from rich.text import Text
from textual.app import ComposeResult
from textual.containers import Horizontal, Vertical
from textual.widgets import Static

# Unicode Braille 2x4 sub-pixel bit masks indexed by [row][col].
_BRAILLE_BITS = (
    (0x01, 0x08),
    (0x02, 0x10),
    (0x04, 0x20),
    (0x40, 0x80),
)


class BrailleCanvas(Static):
    """High-resolution Unicode Braille line/area chart supporting 1 or 2 overlaid series."""

    def __init__(
        self,
        primaryColor: str = "#ff2800",
        secondaryColor: str = "#ffd000",
        overlapColor: str = "#ff9900",
        primaryMax: float | None = None,
        secondaryMax: float | None = None,
        fillPrimary: bool = False,
        emptyText: str = "",
        maxSamples: int = 160,
    ):
        """Initialize rolling sample buffers and visual style options."""
        super().__init__("", classes="graph-canvas")
        self._primaryColor = primaryColor
        self._secondaryColor = secondaryColor
        self._overlapColor = overlapColor
        self._primaryMax = primaryMax
        self._secondaryMax = secondaryMax
        self._fillPrimary = fillPrimary
        self._emptyText = emptyText
        self._primary: deque[float] = deque(maxlen=maxSamples)
        self._secondary: deque[float] = deque(maxlen=maxSamples)
        self._hasSecondary = False

    def push(self, primaryValue: float, secondaryValue: float | None = None) -> None:
        """Append a sample (or pair of overlaid samples) and trigger a redraw."""
        self._primary.append(max(0.0, primaryValue))
        if secondaryValue is not None:
            self._hasSecondary = True
            self._secondary.append(max(0.0, secondaryValue))
        self.refresh()

    def on_resize(self) -> None:
        """Redraw graph whenever widget dimensions change."""
        self.refresh()

    def _computeMax(self, values: list[float], fixedMax: float | None) -> float:
        """Return fixedMax when provided, otherwise a smooth auto-scaled ceiling."""
        if fixedMax is not None and fixedMax > 0:
            return fixedMax
        peak = max(values) if values else 0.0
        return max(1.0, peak * 1.15)

    def _plotSeries(
        self,
        values: list[float],
        maxVal: float,
        pxW: int,
        pxH: int,
        fill: bool,
    ) -> list[list[int]]:
        """Rasterize values right-aligned onto a character-sized grid of Braille bitmasks."""
        charW = pxW // 2
        charH = pxH // 4
        grid = [[0] * charW for _ in range(charH)]
        if not values:
            return grid

        # Keep the newest pxW samples right-aligned across the canvas.
        visible = values[-pxW:]
        xOffset = pxW - len(visible)
        prevY: int | None = None

        for i, val in enumerate(visible):
            x = xOffset + i
            norm = min(1.0, max(0.0, val / maxVal))
            y = int(round((1.0 - norm) * (pxH - 1)))
            if fill:
                for fy in range(y, pxH):
                    grid[fy // 4][x // 2] |= _BRAILLE_BITS[fy % 4][x % 2]
            else:
                yStart = y if prevY is None else min(prevY, y)
                yEnd = y if prevY is None else max(prevY, y)
                for ly in range(yStart, yEnd + 1):
                    grid[ly // 4][x // 2] |= _BRAILLE_BITS[ly % 4][x % 2]
            prevY = y

        return grid

    def render(self) -> Text:
        """Render the current Braille chart with subtle gridlines."""
        charW = max(10, self.size.width)
        charH = max(4, self.size.height)
        text = Text()

        if self._emptyText and not self._primary:
            midRow = charH // 2
            for row in range(charH):
                if row == midRow:
                    line = self._emptyText.center(charW)
                    text.append(line, style="#6f605a")
                elif row % 2 == 0:
                    text.append("·" * charW, style="#261818")
                else:
                    text.append(" " * charW)
                if row < charH - 1:
                    text.append("\n")
            return text

        pxW = charW * 2
        pxH = charH * 4
        primVals = list(self._primary)
        primMax = self._computeMax(primVals, self._primaryMax)
        gridA = self._plotSeries(primVals, primMax, pxW, pxH, fill=self._fillPrimary)

        if self._hasSecondary and self._secondary:
            secVals = list(self._secondary)
            secMax = self._computeMax(secVals, self._secondaryMax)
            gridB = self._plotSeries(secVals, secMax, pxW, pxH, fill=False)
        else:
            gridB = None

        for row in range(charH):
            isGridRow = row in (0, charH // 2, charH - 1)
            for col in range(charW):
                a = gridA[row][col]
                b = gridB[row][col] if gridB is not None else 0
                if a and b:
                    text.append(chr(0x2800 | a | b), style=self._overlapColor)
                elif a:
                    text.append(chr(0x2800 | a), style=self._primaryColor)
                elif b:
                    text.append(chr(0x2800 | b), style=self._secondaryColor)
                elif isGridRow:
                    text.append("┈", style="#2a1b1b")
                else:
                    text.append(" ")
            if row < charH - 1:
                text.append("\n")
        return text


class BrailleGraph(Vertical):
    """Task-Manager-style framed graph panel with header title, live readout, canvas, and footer."""

    def __init__(
        self,
        title: str,
        primaryColor: str = "#ff2800",
        secondaryColor: str = "#ffd000",
        primaryMax: float | None = None,
        secondaryMax: float | None = None,
        fillPrimary: bool = False,
        accent: str = "red",
        emptyText: str = "",
        footerText: str = "",
    ):
        """Initialize the framed chart panel."""
        super().__init__(classes=f"graph-panel {accent}")
        self._title = title
        self._headerVal: Static | None = None
        self._footer: Static | None = None
        self._footerText = footerText
        self._canvas = BrailleCanvas(
            primaryColor=primaryColor,
            secondaryColor=secondaryColor,
            primaryMax=primaryMax,
            secondaryMax=secondaryMax,
            fillPrimary=fillPrimary,
            emptyText=emptyText,
        )

    def compose(self) -> ComposeResult:
        """Compose header, Braille canvas, and compact axis/legend footer."""
        with Horizontal(classes="graph-header"):
            yield Static(self._title, classes="graph-title")
            self._headerVal = Static("--", classes="graph-value")
            yield self._headerVal
        yield self._canvas
        self._footer = Static(self._footerText, classes="graph-footer")
        yield self._footer

    def push(
        self,
        primaryValue: float,
        headerText: str,
        footerText: str | None = None,
        secondaryValue: float | None = None,
    ) -> None:
        """Append new sample(s) and update header/footer readouts."""
        self._canvas.push(primaryValue, secondaryValue)
        if self._headerVal is not None:
            self._headerVal.update(headerText)
        if footerText is not None and self._footer is not None:
            self._footer.update(footerText)

    def setReadout(self, headerText: str, footerText: str | None = None) -> None:
        """Update header/footer text without appending a graph sample (e.g. empty Disk panel)."""
        if self._headerVal is not None:
            self._headerVal.update(headerText)
        if footerText is not None and self._footer is not None:
            self._footer.update(footerText)
