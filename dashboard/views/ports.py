"""Ports and calls page: port usage, dwell, confidence, and repeat visits."""

from __future__ import annotations

from datetime import date

import altair as alt
import pandas as pd
import pydeck as pdk
import streamlit as st

from dashboard.data import (
    QueryError,
    load_port_calls,
    load_port_directory,
    load_port_filter_options,
)
from dashboard.theme import (
    ACCENT,
    TEXT,
    empty_state,
    finalize_chart,
    format_count,
    format_decimal,
    zoom_for_points,
)

ALL_COUNTRIES = "All"
ALL_PORTS = 0
ALL_CONFIDENCE = "All"

NO_CALLS = "No port calls in the selected period."
NO_CLOSED_CALLS = "No closed port calls in the selected period."
NO_REPEAT_VISITS = "No repeat visits in the selected period."
NO_PORTS = "No ports match the search."


def render(start_date: date, end_date: date, vessel_search: str) -> None:
    """Render the Ports and calls page."""
    options = load_port_filter_options()
    if isinstance(options, QueryError):
        st.error(options.message)
        return

    countries = [ALL_COUNTRIES] + options.countries
    if st.session_state.get("ports_country") not in countries:
        st.session_state["ports_country"] = ALL_COUNTRIES

    confidence_levels = [ALL_CONFIDENCE] + options.confidence_levels
    if st.session_state.get("ports_confidence") not in confidence_levels:
        st.session_state["ports_confidence"] = ALL_CONFIDENCE

    country_column, port_column, confidence_column = st.columns([1, 2, 1])
    with country_column:
        country = st.selectbox("Country", countries, key="ports_country")

    available_ports = [
        port
        for port in options.ports
        if country == ALL_COUNTRIES or port["country_code"] == country
    ]
    port_keys = [ALL_PORTS] + [port["port_key"] for port in available_ports]
    port_labels = {ALL_PORTS: "All ports"}
    port_labels.update(
        {port["port_key"]: port["label"] for port in available_ports}
    )
    if st.session_state.get("ports_port") not in port_keys:
        st.session_state["ports_port"] = ALL_PORTS

    with port_column:
        port_key = st.selectbox(
            "Port",
            port_keys,
            format_func=lambda value: port_labels[value],
            key="ports_port",
        )
    with confidence_column:
        confidence_level = st.selectbox(
            "Confidence level",
            confidence_levels,
            key="ports_confidence",
        )

    st.caption(
        f"Date: {start_date.isoformat()} to {end_date.isoformat()} UTC"
        f" | Country: {country}"
        f" | Port: {port_labels[port_key]}"
        f" | Confidence: {confidence_level}"
        f" | Vessel search: {vessel_search.strip() or 'none'}"
    )

    data = load_port_calls(
        start_date,
        end_date,
        vessel_search,
        country,
        port_key,
        confidence_level,
    )
    if isinstance(data, QueryError):
        st.error(data.message)
        return

    _render_kpis(data.kpis)
    st.caption("Dwell uses closed calls only.")

    _render_port_map(data.ports_map)

    left, right = st.columns(2)
    with left:
        _render_top_ports_by_calls(data.top_ports_by_calls)
    with right:
        _render_top_ports_by_dwell(data.top_ports_by_dwell)

    _render_calls_per_hour(data.calls_per_hour)
    _render_calls_per_day(data.calls_per_day)

    left, right = st.columns(2)
    with left:
        _render_confidence_counts(data.confidence_counts)
    with right:
        _render_match_counts(data.match_counts)

    _render_calls_table(data.calls, data.kpis.get("port_calls"))
    _render_repeat_visits(data.repeat_visits)
    _render_port_directory()


def _render_kpis(kpis: dict) -> None:
    first = st.columns(3)
    first[0].metric("Port calls", format_count(kpis.get("port_calls")))
    first[1].metric(
        "Unique vessels with calls",
        format_count(kpis.get("unique_vessels")),
    )
    first[2].metric(
        "Unique ports with calls",
        format_count(kpis.get("unique_ports")),
    )

    second = st.columns(3)
    second[0].metric(
        "Median dwell",
        format_decimal(kpis.get("median_dwell_minutes"), "min"),
    )
    second[1].metric("Open calls", format_count(kpis.get("open_calls")))
    second[2].metric(
        "Calls with destination match",
        format_count(kpis.get("destination_matches")),
    )


def _render_port_map(frame: pd.DataFrame) -> None:
    st.subheader("Ports by call count")
    if frame.empty:
        empty_state(NO_CALLS)
        return

    plot = frame.copy()
    plot["port_label"] = (
        plot["port_name"] + " (" + plot["port_code"] + ")"
    )
    plot["radius"] = 1500 + plot["calls"].clip(upper=50) * 500

    layer = pdk.Layer(
        "ScatterplotLayer",
        data=plot,
        get_position=["longitude", "latitude"],
        get_radius="radius",
        radius_min_pixels=5,
        radius_max_pixels=30,
        get_fill_color=[31, 90, 110, 190],
        get_line_color=[255, 255, 255],
        line_width_min_pixels=1,
        pickable=True,
        auto_highlight=True,
    )
    view_state = pdk.ViewState(
        latitude=float(plot["latitude"].mean()),
        longitude=float(plot["longitude"].mean()),
        zoom=zoom_for_points(plot["latitude"], plot["longitude"]),
        pitch=0,
    )
    deck = pdk.Deck(
        layers=[layer],
        initial_view_state=view_state,
        map_style="https://basemaps.cartocdn.com/gl/positron-gl-style/style.json",
        tooltip={
            "text": (
                "{port_label}\n"
                "Country: {country_code}\n"
                "Calls: {calls}"
            )
        },
    )
    st.pydeck_chart(deck, height=420)


def _render_top_ports_by_calls(frame: pd.DataFrame) -> None:
    st.subheader("Top ports by calls")
    if frame.empty:
        empty_state(NO_CALLS)
        return

    plot = frame.copy()
    plot["port_label"] = (
        plot["port_name"] + " (" + plot["port_code"] + ")"
    )
    max_calls = float(plot["calls"].max())
    base = alt.Chart(plot).encode(
        y=alt.Y("port_label:N", title=None, sort="-x"),
        x=alt.X(
            "calls:Q",
            title="Calls",
            scale=alt.Scale(domainMax=max_calls * 1.18),
        ),
        tooltip=[
            alt.Tooltip("port_label:N", title="Port"),
            alt.Tooltip("country_code:N", title="Country"),
            alt.Tooltip("calls:Q", title="Calls", format=","),
        ],
    )
    bars = base.mark_bar(color=ACCENT)
    labels = base.mark_text(align="left", dx=4, color=TEXT).encode(
        text=alt.Text("calls:Q", format=",")
    )
    st.altair_chart(
        finalize_chart(bars + labels, height=340),
        width="stretch",
    )


def _render_top_ports_by_dwell(frame: pd.DataFrame) -> None:
    st.subheader("Top ports by median dwell")
    if frame.empty:
        empty_state(NO_CLOSED_CALLS)
        return

    plot = frame.copy()
    plot["port_label"] = (
        plot["port_name"] + " (" + plot["port_code"] + ")"
    )
    max_dwell = float(plot["median_dwell_minutes"].max())
    base = alt.Chart(plot).encode(
        y=alt.Y("port_label:N", title=None, sort="-x"),
        x=alt.X(
            "median_dwell_minutes:Q",
            title="Median dwell (min)",
            scale=alt.Scale(domainMax=max_dwell * 1.18),
        ),
        tooltip=[
            alt.Tooltip("port_label:N", title="Port"),
            alt.Tooltip("country_code:N", title="Country"),
            alt.Tooltip(
                "median_dwell_minutes:Q",
                title="Median dwell (min)",
                format=",.1f",
            ),
            alt.Tooltip("closed_calls:Q", title="Closed calls", format=","),
        ],
    )
    bars = base.mark_bar(color=ACCENT)
    labels = base.mark_text(align="left", dx=4, color=TEXT).encode(
        text=alt.Text("median_dwell_minutes:Q", format=",.1f")
    )
    st.altair_chart(
        finalize_chart(bars + labels, height=340),
        width="stretch",
    )
    st.caption("Closed calls only.")


def _render_calls_per_hour(frame: pd.DataFrame) -> None:
    st.subheader("Calls per hour")
    if frame.empty:
        empty_state(NO_CALLS)
        return

    max_calls = float(frame["port_calls"].max())
    base = alt.Chart(frame).encode(
        x=alt.X(
            "hour_label:N",
            title="Hour of day (UTC)",
            axis=alt.Axis(labelAngle=0),
        ),
        y=alt.Y(
            "port_calls:Q",
            title="Port calls",
            scale=alt.Scale(domainMax=max_calls * 1.15),
        ),
        tooltip=[
            alt.Tooltip("hour_label:N", title="Hour"),
            alt.Tooltip("port_calls:Q", title="Port calls", format=","),
        ],
    )
    chart = base.mark_bar(color=ACCENT)
    if len(frame) <= 14:
        chart = chart + base.mark_text(dy=-6, color=TEXT).encode(
            text=alt.Text("port_calls:Q", format=",")
        )
    st.altair_chart(finalize_chart(chart), width="stretch")


def _render_calls_per_day(frame: pd.DataFrame) -> None:
    st.subheader("Calls per day")
    if frame.empty:
        empty_state(NO_CALLS)
        return

    max_calls = float(frame["port_calls"].max())
    base = alt.Chart(frame).encode(
        x=alt.X(
            "date:T",
            title="Date (UTC)",
            axis=alt.Axis(format="%Y-%m-%d", labelAngle=0),
        ),
        y=alt.Y(
            "port_calls:Q",
            title="Port calls",
            scale=alt.Scale(domainMax=max_calls * 1.15),
        ),
        tooltip=[
            alt.Tooltip("date:T", title="Date", format="%Y-%m-%d"),
            alt.Tooltip("port_calls:Q", title="Port calls", format=","),
        ],
    )
    chart = base.mark_bar(color=ACCENT)
    if len(frame) <= 14:
        chart = chart + base.mark_text(dy=-6, color=TEXT).encode(
            text=alt.Text("port_calls:Q", format=",")
        )
    st.altair_chart(finalize_chart(chart), width="stretch")


def _render_confidence_counts(frame: pd.DataFrame) -> None:
    st.subheader("Confidence level distribution")
    if frame.empty:
        empty_state(NO_CALLS)
        return

    max_calls = float(frame["calls"].max())
    base = alt.Chart(frame).encode(
        x=alt.X(
            "confidence_level:N",
            title=None,
            sort="-y",
            axis=alt.Axis(labelAngle=0),
        ),
        y=alt.Y(
            "calls:Q",
            title="Calls",
            scale=alt.Scale(domainMax=max_calls * 1.18),
        ),
        tooltip=[
            alt.Tooltip("confidence_level:N", title="Confidence"),
            alt.Tooltip("calls:Q", title="Calls", format=","),
        ],
    )
    bars = base.mark_bar(color=ACCENT)
    labels = base.mark_text(dy=-6, color=TEXT).encode(
        text=alt.Text("calls:Q", format=",")
    )
    st.altair_chart(finalize_chart(bars + labels), width="stretch")


def _render_match_counts(frame: pd.DataFrame) -> None:
    st.subheader("Destination match status")
    if frame.empty:
        empty_state(NO_CALLS)
        return

    max_calls = float(frame["calls"].max())
    base = alt.Chart(frame).encode(
        x=alt.X(
            "destination_match_status:N",
            title=None,
            sort="-y",
            axis=alt.Axis(labelAngle=-20),
        ),
        y=alt.Y(
            "calls:Q",
            title="Calls",
            scale=alt.Scale(domainMax=max_calls * 1.18),
        ),
        tooltip=[
            alt.Tooltip(
                "destination_match_status:N",
                title="Match status",
            ),
            alt.Tooltip("calls:Q", title="Calls", format=","),
        ],
    )
    bars = base.mark_bar(color=ACCENT)
    labels = base.mark_text(dy=-6, color=TEXT).encode(
        text=alt.Text("calls:Q", format=",")
    )
    st.altair_chart(finalize_chart(bars + labels), width="stretch")


def _render_calls_table(frame: pd.DataFrame, total_calls: object) -> None:
    st.subheader("Port calls")
    if frame.empty:
        empty_state(NO_CALLS)
        return

    display = frame.copy()
    display["port"] = (
        display["port_name"] + " (" + display["port_code"] + ")"
    )
    display["open_label"] = display["is_open"].apply(
        lambda value: "Yes" if pd.notna(value) and bool(value) else "No"
    )
    display = display[
        [
            "vessel_name",
            "mmsi",
            "port",
            "country_code",
            "arrival_timestamp",
            "departure_timestamp",
            "duration_minutes",
            "positions_inside_port",
            "confidence_level",
            "open_label",
            "destination_match_status",
        ]
    ].rename(
        columns={
            "vessel_name": "Vessel",
            "mmsi": "MMSI",
            "port": "Port",
            "country_code": "Country",
            "arrival_timestamp": "Arrival (UTC)",
            "departure_timestamp": "Departure (UTC)",
            "duration_minutes": "Duration (min)",
            "positions_inside_port": "Inside positions",
            "confidence_level": "Confidence",
            "open_label": "Open",
            "destination_match_status": "Match status",
        }
    )
    st.dataframe(
        display,
        hide_index=True,
        width="stretch",
        column_config={
            "Arrival (UTC)": st.column_config.DatetimeColumn(
                format="YYYY-MM-DD HH:mm"
            ),
            "Departure (UTC)": st.column_config.DatetimeColumn(
                format="YYYY-MM-DD HH:mm"
            ),
            "Duration (min)": st.column_config.NumberColumn(format="%.1f"),
            "Inside positions": st.column_config.NumberColumn(format="%d"),
        },
    )
    st.caption(
        "UTC times. Open calls have no departure or duration."
    )
    if total_calls is not None and not pd.isna(total_calls):
        if len(frame) < int(total_calls):
            st.caption(
                f"Showing the latest {len(frame):,} of "
                f"{int(total_calls):,} calls."
            )


def _render_repeat_visits(frame: pd.DataFrame) -> None:
    st.subheader("Repeat visits and turnaround")
    if frame.empty:
        empty_state(NO_REPEAT_VISITS)
        return

    display = frame.copy()
    display["port"] = (
        display["port_name"] + " (" + display["port_code"] + ")"
    )
    display = display[
        [
            "vessel_name",
            "port",
            "call_count",
            "first_arrival",
            "last_arrival",
            "median_days_between_arrivals",
            "median_hours_between_calls",
        ]
    ].rename(
        columns={
            "vessel_name": "Vessel",
            "port": "Port",
            "call_count": "Calls",
            "first_arrival": "First arrival (UTC)",
            "last_arrival": "Last arrival (UTC)",
            "median_days_between_arrivals": (
                "Median days between arrivals"
            ),
            "median_hours_between_calls": "Median hours between calls",
        }
    )
    st.dataframe(
        display,
        hide_index=True,
        width="stretch",
        column_config={
            "Calls": st.column_config.NumberColumn(format="%d"),
            "First arrival (UTC)": st.column_config.DatetimeColumn(
                format="YYYY-MM-DD HH:mm"
            ),
            "Last arrival (UTC)": st.column_config.DatetimeColumn(
                format="YYYY-MM-DD HH:mm"
            ),
            "Median days between arrivals": st.column_config.NumberColumn(
                format="%.1f"
            ),
            "Median hours between calls": st.column_config.NumberColumn(
                format="%.1f"
            ),
        },
    )
    st.caption(
        "Median hours uses the departure of a closed call to the next "
        "arrival. Open calls are excluded from that gap."
    )


def _render_port_directory() -> None:
    st.subheader("Port directory")
    st.text_input(
        "Search ports",
        key="ports_directory_search",
        placeholder="Code, name, or country",
    )
    frame = load_port_directory(
        st.session_state.get("ports_directory_search", "")
    )
    if isinstance(frame, QueryError):
        st.error(frame.message)
        return
    st.caption(
        "Current reference data. The directory ignores the date and "
        "call filters."
    )
    if frame.empty:
        empty_state(NO_PORTS)
        return

    display = frame.rename(
        columns={
            "port_code": "Code",
            "port_name": "Name",
            "country_code": "Country",
            "latitude": "Latitude",
            "longitude": "Longitude",
        }
    )
    st.dataframe(
        display,
        hide_index=True,
        width="stretch",
        column_config={
            "Latitude": st.column_config.NumberColumn(format="%.4f"),
            "Longitude": st.column_config.NumberColumn(format="%.4f"),
        },
    )
