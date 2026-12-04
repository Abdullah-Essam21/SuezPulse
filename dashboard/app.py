"""SuezPulse Streamlit dashboard entry point."""

from __future__ import annotations

import sys
from datetime import date
from pathlib import Path

import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from dashboard.data import (  # noqa: E402
    QueryError,
    load_date_bounds,
    load_freshness,
)
from dashboard.theme import format_timestamp  # noqa: E402
from dashboard.views import movement, overview, ports, voyages  # noqa: E402

PAGES = [
    "Overview",
    "Vessel movement",
    "Ports and calls",
    "Voyages and fleet",
    "Daily trends and coverage",
]

PLANNED_PHASE = {
    "Daily trends and coverage": "Phase 5",
}


def _reset_filters() -> None:
    default = st.session_state.get("default_date_range")
    if default:
        st.session_state["start_date"], st.session_state["end_date"] = default
    st.session_state["vessel_search"] = ""
    for key in (
        "movement_vessel",
        "movement_class",
        "ports_country",
        "ports_port",
        "ports_confidence",
        "ports_directory_search",
        "voyages_vessel",
        "voyages_destination",
    ):
        st.session_state.pop(key, None)


def _sidebar() -> tuple[str, date, date, QueryError | None]:
    st.sidebar.title("SuezPulse")
    page = st.sidebar.radio("Page", PAGES, key="page")

    if st.sidebar.button("Refresh data", width="stretch"):
        st.cache_data.clear()
        st.rerun()

    bounds = load_date_bounds()
    if isinstance(bounds, QueryError):
        return page, date.today(), date.today(), bounds

    first_date, last_date = bounds
    default_range = (first_date, last_date)
    st.session_state["default_date_range"] = default_range

    current_start = st.session_state.get("start_date", first_date)
    current_end = st.session_state.get("end_date", last_date)
    if (
        not isinstance(current_start, date)
        or not first_date <= current_start <= last_date
    ):
        current_start = first_date
    if (
        not isinstance(current_end, date)
        or not first_date <= current_end <= last_date
    ):
        current_end = last_date
    st.session_state["start_date"] = current_start
    st.session_state["end_date"] = current_end

    st.sidebar.date_input(
        "Start date (UTC)",
        min_value=first_date,
        max_value=last_date,
        key="start_date",
        format="YYYY-MM-DD",
    )
    st.sidebar.date_input(
        "End date (UTC)",
        min_value=first_date,
        max_value=last_date,
        key="end_date",
        format="YYYY-MM-DD",
    )
    st.sidebar.text_input(
        "Vessel search",
        key="vessel_search",
        placeholder="Name or MMSI",
    )

    st.sidebar.button(
        "Reset filters",
        on_click=_reset_filters,
        width="stretch",
    )

    freshness = load_freshness()
    if isinstance(freshness, QueryError):
        st.sidebar.caption("Latest position: unavailable")
    elif freshness is None:
        st.sidebar.caption("Latest position: no data")
    else:
        st.sidebar.caption(f"Latest position: {format_timestamp(freshness)}")

    return page, st.session_state["start_date"], st.session_state["end_date"], None


def main() -> None:
    st.set_page_config(
        page_title="SuezPulse",
        layout="wide",
        initial_sidebar_state="expanded",
    )

    page, start_date, end_date, error = _sidebar()
    if error is not None:
        st.error(error.message)
        st.stop()

    if end_date < start_date:
        st.error("End date must be on or after start date.")
        st.stop()

    st.title(page)
    st.caption("Maritime trade and logistics tracker")

    if page == "Overview":
        overview.render(start_date, end_date, st.session_state["vessel_search"])
        return

    if page == "Vessel movement":
        movement.render(start_date, end_date, st.session_state["vessel_search"])
        return

    if page == "Ports and calls":
        ports.render(start_date, end_date, st.session_state["vessel_search"])
        return

    if page == "Voyages and fleet":
        voyages.render(start_date, end_date, st.session_state["vessel_search"])
        return

    st.subheader(page)
    st.info(f"This page is planned for {PLANNED_PHASE[page]}.")


if __name__ == "__main__":
    main()
