"""Palette, formatters, and small presentation helpers."""

from __future__ import annotations

from datetime import datetime
from typing import Any

import altair as alt
import pandas as pd
import streamlit as st

ACCENT = "#1F5A6E"
SECONDARY = "#8A94A6"
TEXT = "#1F2933"
GRID = "#E5E7EB"
BACKGROUND = "#FFFFFF"

# Colorblind-safe category colors, without purple or neon.
CATEGORY_COLORS = [
    "#1F5A6E",
    "#4C9F70",
    "#C28E0E",
    "#B5543B",
    "#5B7DB1",
]

STATE_ORDER = [
    "MOVING",
    "SLOW_MOVEMENT",
    "STATIONARY",
    "HIGH_SPEED",
    "UNKNOWN",
    "SIGNAL_GAP",
]

# Five distinct colors. UNKNOWN and SIGNAL_GAP share the neutral blue.
STATE_COLORS = {
    "MOVING": ACCENT,
    "STATIONARY": SECONDARY,
    "SLOW_MOVEMENT": "#C28E0E",
    "HIGH_SPEED": "#B5543B",
    "UNKNOWN": "#5B7DB1",
    "SIGNAL_GAP": "#5B7DB1",
}


def _is_missing(value: Any) -> bool:
    if value is None:
        return True
    try:
        return bool(pd.isna(value))
    except (TypeError, ValueError):
        return False


def format_count(value: Any) -> str:
    """Format an integer count with thousands separators."""
    if _is_missing(value):
        return "No data"
    return f"{int(value):,}"


def format_decimal(value: Any, unit: str = "") -> str:
    """Format a decimal value with one place and an optional unit."""
    if _is_missing(value):
        return "No data"
    text = f"{float(value):,.1f}"
    return f"{text} {unit}".strip()


def format_timestamp(value: Any) -> str:
    """Format a UTC timestamp for a KPI or caption."""
    if _is_missing(value):
        return "No data"
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M UTC")
    return str(value)


def zoom_for_points(latitudes: pd.Series, longitudes: pd.Series) -> int:
    """Pick a map zoom level from the coordinate span."""
    lat_span = float(latitudes.max() - latitudes.min())
    lon_span = float(longitudes.max() - longitudes.min())
    span = max(lat_span, lon_span)
    if span < 0.02:
        return 11
    if span < 0.1:
        return 10
    if span < 0.3:
        return 9
    if span < 1:
        return 8
    if span < 3:
        return 6
    if span < 10:
        return 4
    if span < 30:
        return 2
    return 1


def state_color_scale(states: list[str]) -> alt.Scale:
    """Build a color scale for activity states, capped at five colors."""
    present = [state for state in STATE_ORDER if state in states]
    present += [state for state in dict.fromkeys(states) if state not in present]
    return alt.Scale(
        domain=present,
        range=[STATE_COLORS.get(state, SECONDARY) for state in present],
    )


def finalize_chart(chart: alt.Chart, height: int = 280) -> alt.Chart:
    """Apply the shared chart styling."""
    return (
        chart.properties(height=height)
        .configure_view(stroke=None)
        .configure_axis(
            grid=True,
            gridColor=GRID,
            labelColor=TEXT,
            titleColor=TEXT,
            labelFontSize=11,
            titleFontSize=12,
        )
        .configure_legend(
            labelColor=TEXT,
            titleColor=TEXT,
            orient="bottom",
        )
        .configure_title(color=TEXT, fontSize=14, anchor="start")
    )


def empty_state(message: str) -> None:
    """Render the standard empty state for a chart or table."""
    st.info(message)
