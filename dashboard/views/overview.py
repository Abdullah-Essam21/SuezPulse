"""Overview page: data volume, freshness, vessels, and places."""

from __future__ import annotations

from datetime import date

import altair as alt
import pandas as pd
import pydeck as pdk
import streamlit as st

from dashboard.data import QueryError, load_fleet_composition, load_overview
from dashboard.theme import (
    ACCENT,
    TEXT,
    empty_state,
    finalize_chart,
    format_count,
    format_decimal,
    format_timestamp,
    zoom_for_points,
)

NO_POSITIONS = "No position data in the selected period."
NO_DAILY = "No daily activity in the selected period."
NO_CALLS = "No port calls in the selected period."
NO_VESSEL_TYPES = "No vessel type data for the current search."
NO_VESSEL_LENGTHS = "No vessel length data for the current search."


def render(start_date: date, end_date: date, vessel_search: str) -> None:
    """Render the Overview page."""
    data = load_overview(start_date, end_date, vessel_search)
    if isinstance(data, QueryError):
        st.error(data.message)
        return
    composition = load_fleet_composition(vessel_search)
    if isinstance(composition, QueryError):
        st.error(composition.message)
        return

    _render_filter_caption(start_date, end_date, vessel_search)
    _render_kpis(data.kpis)

    left, right = st.columns(2)
    with left:
        _render_positions_per_hour(data.positions_per_hour)
        _render_positions_per_day(data.positions_per_day)
    with right:
        _render_active_vessels_per_hour(data.active_vessels_per_hour)
        _render_active_vessels_per_day(data.active_vessels_per_day)

    left, right = st.columns(2)
    with left:
        _render_transponder_counts(data.transponder_counts)
    with right:
        _render_area_counts(data.area_counts)

    left, right = st.columns(2)
    with left:
        _render_vessel_types(composition.vessel_types)
    with right:
        _render_vessel_lengths(composition.vessel_lengths)

    _render_latest_positions(data.latest_positions)
    _render_port_calls_per_hour(data.port_calls_per_hour)
    _render_port_calls_per_day(data.port_calls_per_day)


def _render_filter_caption(
    start_date: date,
    end_date: date,
    vessel_search: str,
) -> None:
    search = vessel_search.strip() or "none"
    st.caption(
        f"Date: {start_date.isoformat()} to {end_date.isoformat()} UTC"
        f" | Vessel search: {search}"
    )


def _render_kpis(kpis: dict) -> None:
    first = st.columns(4)
    first[0].metric("Positions", format_count(kpis.get("positions")))
    first[1].metric("Active vessels", format_count(kpis.get("active_vessels")))
    first[2].metric("Ports with calls", format_count(kpis.get("ports_with_calls")))
    first[3].metric(
        "Total observed distance",
        format_decimal(kpis.get("total_distance_nm"), "nm"),
    )

    second = st.columns(3)
    second[0].metric("Port calls", format_count(kpis.get("port_calls")))
    second[1].metric("Active days", format_count(kpis.get("active_days")))
    second[2].metric(
        "Data freshness",
        format_timestamp(kpis.get("latest_position")),
    )


def _render_positions_per_hour(frame: pd.DataFrame) -> None:
    st.subheader("Positions per hour")
    if frame.empty:
        empty_state(NO_POSITIONS)
        return
    chart = (
        alt.Chart(frame)
        .mark_line(color=ACCENT, strokeWidth=2)
        .encode(
            x=alt.X(
                "hour_label:N",
                title="Hour of day (UTC)",
                axis=alt.Axis(labelAngle=0),
            ),
            y=alt.Y("positions:Q", title="Positions"),
            tooltip=[
                alt.Tooltip("hour_label:N", title="Hour"),
                alt.Tooltip("positions:Q", title="Positions", format=","),
            ],
        )
    )
    st.altair_chart(finalize_chart(chart), width="stretch")


def _render_positions_per_day(frame: pd.DataFrame) -> None:
    st.subheader("Positions per day")
    if frame.empty:
        empty_state(NO_POSITIONS)
        return
    chart = (
        alt.Chart(frame)
        .mark_line(point=True, color=ACCENT, strokeWidth=2)
        .encode(
            x=alt.X(
                "date:T",
                title="Date (UTC)",
                axis=alt.Axis(format="%Y-%m-%d", labelAngle=0),
            ),
            y=alt.Y("positions:Q", title="Positions"),
            tooltip=[
                alt.Tooltip("date:T", title="Date", format="%Y-%m-%d"),
                alt.Tooltip("positions:Q", title="Positions", format=","),
            ],
        )
    )
    st.altair_chart(finalize_chart(chart), width="stretch")


def _render_active_vessels_per_hour(frame: pd.DataFrame) -> None:
    st.subheader("Active vessels per hour")
    if frame.empty:
        empty_state(NO_DAILY)
        return
    chart = (
        alt.Chart(frame)
        .mark_line(color=ACCENT, strokeWidth=2)
        .encode(
            x=alt.X(
                "hour_label:N",
                title="Hour of day (UTC)",
                axis=alt.Axis(labelAngle=0),
            ),
            y=alt.Y("active_vessels:Q", title="Vessels"),
            tooltip=[
                alt.Tooltip("hour_label:N", title="Hour"),
                alt.Tooltip("active_vessels:Q", title="Vessels", format=","),
            ],
        )
    )
    st.altair_chart(finalize_chart(chart), width="stretch")


def _render_active_vessels_per_day(frame: pd.DataFrame) -> None:
    st.subheader("Active vessels per day")
    if frame.empty:
        empty_state(NO_DAILY)
        return
    chart = (
        alt.Chart(frame)
        .mark_line(point=True, color=ACCENT, strokeWidth=2)
        .encode(
            x=alt.X(
                "date:T",
                title="Date (UTC)",
                axis=alt.Axis(format="%Y-%m-%d", labelAngle=0),
            ),
            y=alt.Y("active_vessels:Q", title="Vessels"),
            tooltip=[
                alt.Tooltip("date:T", title="Date", format="%Y-%m-%d"),
                alt.Tooltip("active_vessels:Q", title="Vessels", format=","),
            ],
        )
    )
    st.altair_chart(finalize_chart(chart), width="stretch")


def _render_transponder_counts(frame: pd.DataFrame) -> None:
    st.subheader("Vessels by transponder class")
    if frame.empty:
        empty_state(NO_POSITIONS)
        return
    base = alt.Chart(frame).encode(
        x=alt.X(
            "transponder_class:N",
            title="Transponder class",
            sort="-y",
            axis=alt.Axis(labelAngle=0),
        ),
        y=alt.Y(
            "vessels:Q",
            title="Vessels",
            scale=alt.Scale(domainMax=float(frame["vessels"].max()) * 1.15),
        ),
        tooltip=[
            alt.Tooltip("transponder_class:N", title="Class"),
            alt.Tooltip("vessels:Q", title="Vessels", format=","),
        ],
    )
    bars = base.mark_bar(color=ACCENT)
    labels = base.mark_text(dy=-6, color=TEXT).encode(
        text=alt.Text("vessels:Q", format=",")
    )
    st.altair_chart(finalize_chart(bars + labels), width="stretch")


def _render_area_counts(frame: pd.DataFrame) -> None:
    st.subheader("Observations by maritime area")
    if frame.empty:
        empty_state("No maritime area data in the selected period.")
        return
    max_observations = float(frame["observations"].max())
    base = alt.Chart(frame).encode(
        y=alt.Y(
            "maritime_area:N",
            title=None,
            sort="-x",
        ),
        x=alt.X(
            "observations:Q",
            title="Observations",
            scale=alt.Scale(domainMax=max_observations * 1.18),
        ),
        tooltip=[
            alt.Tooltip("maritime_area:N", title="Maritime area"),
            alt.Tooltip("observations:Q", title="Observations", format=","),
        ],
    )
    bars = base.mark_bar(color=ACCENT)
    labels = base.mark_text(align="left", dx=4, color=TEXT).encode(
        text=alt.Text("observations:Q", format=",")
    )
    st.altair_chart(finalize_chart(bars + labels, height=320), width="stretch")


def _render_vessel_types(frame: pd.DataFrame) -> None:
    st.subheader("Vessel count by type")
    if frame.empty:
        empty_state(NO_VESSEL_TYPES)
        return

    max_vessels = float(frame["vessels"].max())
    base = alt.Chart(frame).encode(
        x=alt.X(
            "type_label:N",
            title=None,
            sort="-y",
            axis=alt.Axis(labelAngle=-20),
        ),
        y=alt.Y(
            "vessels:Q",
            title="Vessels",
            scale=alt.Scale(domainMax=max_vessels * 1.18),
        ),
        tooltip=[
            alt.Tooltip("type_label:N", title="Type"),
            alt.Tooltip("vessels:Q", title="Vessels", format=","),
        ],
    )
    bars = base.mark_bar(color=ACCENT)
    labels = base.mark_text(dy=-6, color=TEXT).encode(
        text=alt.Text("vessels:Q", format=",")
    )
    st.altair_chart(finalize_chart(bars + labels), width="stretch")
    st.caption("Fleet view. Follows the vessel search only.")


def _render_vessel_lengths(frame: pd.DataFrame) -> None:
    st.subheader("Vessel length distribution")
    if frame.empty:
        empty_state(NO_VESSEL_LENGTHS)
        return

    chart = (
        alt.Chart(frame)
        .mark_bar(color=ACCENT)
        .encode(
            x=alt.X(
                "length_meters:Q",
                bin=alt.Bin(maxbins=20),
                title="Length (m)",
            ),
            y=alt.Y("count():Q", title="Vessels"),
            tooltip=[
                alt.Tooltip("count():Q", title="Vessels", format=","),
            ],
        )
    )
    st.altair_chart(finalize_chart(chart), width="stretch")
    st.caption("Fleet view. Follows the vessel search only.")


def _render_latest_positions(frame: pd.DataFrame) -> None:
    st.subheader("Latest position per vessel")
    if frame.empty:
        empty_state(NO_POSITIONS)
        return

    plot = frame.copy()
    plot["speed_label"] = plot["speed_over_ground"].apply(
        lambda value: "n/a" if pd.isna(value) else f"{float(value):.1f} kn"
    )
    plot["timestamp_label"] = pd.to_datetime(plot["timestamp_utc"]).dt.strftime(
        "%Y-%m-%d %H:%M UTC"
    )

    layer = pdk.Layer(
        "ScatterplotLayer",
        data=plot,
        get_position=["longitude", "latitude"],
        get_fill_color=[31, 90, 110, 190],
        get_line_color=[255, 255, 255],
        get_radius=900,
        radius_min_pixels=4,
        radius_max_pixels=14,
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
                "{vessel_name}\n"
                "MMSI {mmsi}\n"
                "{speed_label}\n"
                "{timestamp_label}"
            )
        },
    )
    st.pydeck_chart(deck, height=420)


def _render_port_calls_per_hour(frame: pd.DataFrame) -> None:
    st.subheader("Port calls per hour")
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


def _render_port_calls_per_day(frame: pd.DataFrame) -> None:
    st.subheader("Port calls per day")
    if frame.empty:
        empty_state(NO_CALLS)
        return
    base = alt.Chart(frame).encode(
        x=alt.X(
            "date:T",
            title="Date (UTC)",
            axis=alt.Axis(format="%Y-%m-%d", labelAngle=0),
        ),
        y=alt.Y(
            "port_calls:Q",
            title="Port calls",
            scale=alt.Scale(domainMax=float(frame["port_calls"].max()) * 1.15),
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
