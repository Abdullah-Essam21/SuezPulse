"""Voyages and fleet page: destinations, ETAs, draught, and vessel reference."""

from __future__ import annotations

from datetime import date

import altair as alt
import pandas as pd
import pydeck as pdk
import streamlit as st

from dashboard.data import (
    QueryError,
    load_aton,
    load_vessel_options,
    load_voyages,
)
from dashboard.theme import (
    ACCENT,
    TEXT,
    empty_state,
    finalize_chart,
    format_count,
    zoom_for_points,
)

NO_VOYAGES = "No voyage updates in the selected period."
NO_DESTINATIONS = "No destinations reported in the selected period."
NO_ETAS = "No resolved ETAs in the 7 days after the latest update."
NO_DRAUGHTS = "No draught values in the selected period."
NO_VESSELS = "No vessels match the current search."
NO_VESSEL_TYPES = "No vessel type data for the current search."
NO_VESSEL_LENGTHS = "No vessel length data for the current search."
NO_ATON = "No AtoN data in this run."
NO_ATON_COORDS = "No AtoN coordinates in this run."


def render(start_date: date, end_date: date, vessel_search: str) -> None:
    """Render the Voyages and fleet page."""
    options = load_vessel_options(vessel_search)
    if isinstance(options, QueryError):
        st.error(options.message)
        return
    if not options:
        st.caption(
            f"Date: {start_date.isoformat()} to {end_date.isoformat()} UTC"
            f" | Vessel search: {vessel_search.strip() or 'none'}"
        )
        empty_state(NO_VESSELS)
        return

    mmsis = [option["mmsi"] for option in options]
    labels = {option["mmsi"]: option["label"] for option in options}
    if st.session_state.get("voyages_vessel") not in mmsis:
        st.session_state["voyages_vessel"] = mmsis[0]

    vessel_column, destination_column = st.columns([3, 2])
    with vessel_column:
        selected_mmsi = st.selectbox(
            "Vessel",
            mmsis,
            format_func=lambda value: labels[value],
            key="voyages_vessel",
        )
    with destination_column:
        destination_search = st.text_input(
            "Destination contains",
            key="voyages_destination",
            placeholder="Destination text",
        )

    st.caption(
        f"Date: {start_date.isoformat()} to {end_date.isoformat()} UTC"
        f" | Vessel: {labels[selected_mmsi]}"
        f" | Destination: {destination_search.strip() or 'none'}"
        f" | Vessel search: {vessel_search.strip() or 'none'}"
    )

    data = load_voyages(
        start_date,
        end_date,
        vessel_search,
        selected_mmsi,
        destination_search,
    )
    if isinstance(data, QueryError):
        st.error(data.message)
        return

    _render_kpis(data.kpis)

    _render_destinations(data.destinations, data.updates.empty)

    left, right = st.columns(2)
    with left:
        _render_eta(data.eta_per_day, data.updates.empty)
    with right:
        _render_draughts(data.draughts, data.updates.empty)

    _render_timeline(data.updates)

    left, right = st.columns(2)
    with left:
        _render_vessel_types(data.vessel_types)
    with right:
        _render_vessel_lengths(data.vessel_lengths)

    _render_voyage_table(data.updates)
    _render_vessel_directory(data.vessels)
    _render_aton()


def _render_kpis(kpis: dict) -> None:
    first = st.columns(3)
    first[0].metric(
        "Voyage updates",
        format_count(kpis.get("voyage_updates")),
    )
    first[1].metric(
        "Unique vessels with updates",
        format_count(kpis.get("unique_vessels")),
    )
    first[2].metric(
        "Updates with a destination",
        format_count(kpis.get("updates_with_destination")),
    )

    second = st.columns(3)
    second[0].metric(
        "Updates with a resolved ETA",
        format_count(kpis.get("updates_with_eta")),
    )
    second[1].metric(
        "Updates with a draught",
        format_count(kpis.get("updates_with_draught")),
    )
    second[2].metric(
        "Vessels with a dimension row",
        format_count(kpis.get("vessels_with_dimension")),
    )


def _render_destinations(frame: pd.DataFrame, no_updates: bool) -> None:
    st.subheader("Top destinations")
    if frame.empty:
        empty_state(NO_VOYAGES if no_updates else NO_DESTINATIONS)
        return

    max_updates = float(frame["updates"].max())
    base = alt.Chart(frame).encode(
        y=alt.Y("destination:N", title=None, sort="-x"),
        x=alt.X(
            "updates:Q",
            title="Updates",
            scale=alt.Scale(domainMax=max_updates * 1.18),
        ),
        tooltip=[
            alt.Tooltip("destination:N", title="Destination"),
            alt.Tooltip("updates:Q", title="Updates", format=","),
        ],
    )
    bars = base.mark_bar(color=ACCENT)
    labels = base.mark_text(align="left", dx=4, color=TEXT).encode(
        text=alt.Text("updates:Q", format=",")
    )
    st.altair_chart(
        finalize_chart(bars + labels, height=340),
        width="stretch",
    )


def _render_eta(frame: pd.DataFrame, no_updates: bool) -> None:
    st.subheader("Resolved ETA")
    if frame.empty:
        empty_state(NO_VOYAGES if no_updates else NO_ETAS)
        return

    max_etas = float(frame["resolved_etas"].max())
    base = alt.Chart(frame).encode(
        x=alt.X(
            "date:T",
            title="Date (UTC)",
            axis=alt.Axis(format="%Y-%m-%d", labelAngle=0),
        ),
        y=alt.Y(
            "resolved_etas:Q",
            title="Resolved ETAs",
            scale=alt.Scale(domainMax=max_etas * 1.18),
        ),
        tooltip=[
            alt.Tooltip("date:T", title="Date", format="%Y-%m-%d"),
            alt.Tooltip("resolved_etas:Q", title="Resolved ETAs", format=","),
        ],
    )
    chart = base.mark_bar(color=ACCENT)
    if len(frame) <= 14:
        chart = chart + base.mark_text(dy=-6, color=TEXT).encode(
            text=alt.Text("resolved_etas:Q", format=",")
        )
    st.altair_chart(finalize_chart(chart), width="stretch")
    st.caption("Resolved ETA in the 7 days after the latest reported update.")


def _render_draughts(frame: pd.DataFrame, no_updates: bool) -> None:
    st.subheader("Draught distribution")
    if frame.empty:
        empty_state(NO_VOYAGES if no_updates else NO_DRAUGHTS)
        return

    chart = (
        alt.Chart(frame)
        .mark_bar(color=ACCENT)
        .encode(
            x=alt.X(
                "draught_meters:Q",
                bin=alt.Bin(maxbins=20),
                title="Draught (m)",
            ),
            y=alt.Y("count():Q", title="Updates"),
            tooltip=[
                alt.Tooltip("count():Q", title="Updates", format=","),
            ],
        )
    )
    st.altair_chart(finalize_chart(chart), width="stretch")


def _render_timeline(frame: pd.DataFrame) -> None:
    st.subheader("Voyage timeline")
    if frame.empty:
        empty_state(NO_VOYAGES)
        return

    display = frame[
        ["reported_at", "destination", "draught_meters"]
    ].rename(
        columns={
            "reported_at": "Reported (UTC)",
            "destination": "Destination",
            "draught_meters": "Draught (m)",
        }
    )
    st.dataframe(
        display,
        hide_index=True,
        width="stretch",
        column_config={
            "Reported (UTC)": st.column_config.DatetimeColumn(
                format="YYYY-MM-DD HH:mm"
            ),
            "Draught (m)": st.column_config.NumberColumn(format="%.1f"),
        },
    )
    st.caption("Destination and draught over reported time. UTC times.")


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


def _render_voyage_table(frame: pd.DataFrame) -> None:
    st.subheader("Voyage updates")
    if frame.empty:
        empty_state(NO_VOYAGES)
        return

    display = frame[
        [
            "vessel_name",
            "mmsi",
            "reported_at",
            "destination",
            "eta_resolved_at",
            "draught_meters",
        ]
    ].rename(
        columns={
            "vessel_name": "Vessel",
            "mmsi": "MMSI",
            "reported_at": "Reported (UTC)",
            "destination": "Destination",
            "eta_resolved_at": "Resolved ETA (UTC)",
            "draught_meters": "Draught (m)",
        }
    )
    st.dataframe(
        display,
        hide_index=True,
        width="stretch",
        column_config={
            "Reported (UTC)": st.column_config.DatetimeColumn(
                format="YYYY-MM-DD HH:mm"
            ),
            "Resolved ETA (UTC)": st.column_config.DatetimeColumn(
                format="YYYY-MM-DD HH:mm"
            ),
            "Draught (m)": st.column_config.NumberColumn(format="%.1f"),
        },
    )
    st.caption(
        "UTC times. Destination text is shown as received. ETA is the "
        "resolved ETA."
    )


def _render_vessel_directory(frame: pd.DataFrame) -> None:
    st.subheader("Vessel directory")
    if frame.empty:
        empty_state(NO_VESSELS)
        return

    display = frame[
        [
            "mmsi",
            "vessel_name",
            "call_sign",
            "imo",
            "type_label",
            "length_meters",
            "width_meters",
            "destination",
            "eta_resolved_at",
            "draught_meters",
            "voyage_updated_at",
        ]
    ].rename(
        columns={
            "mmsi": "MMSI",
            "vessel_name": "Name",
            "call_sign": "Call sign",
            "imo": "IMO",
            "type_label": "Type",
            "length_meters": "Length (m)",
            "width_meters": "Width (m)",
            "destination": "Latest destination",
            "eta_resolved_at": "Latest ETA (UTC)",
            "draught_meters": "Latest draught (m)",
            "voyage_updated_at": "Voyage updated (UTC)",
        }
    )
    st.dataframe(
        display,
        hide_index=True,
        width="stretch",
        column_config={
            "Length (m)": st.column_config.NumberColumn(format="%.1f"),
            "Width (m)": st.column_config.NumberColumn(format="%.1f"),
            "Latest ETA (UTC)": st.column_config.DatetimeColumn(
                format="YYYY-MM-DD HH:mm"
            ),
            "Latest draught (m)": st.column_config.NumberColumn(
                format="%.1f"
            ),
            "Voyage updated (UTC)": st.column_config.DatetimeColumn(
                format="YYYY-MM-DD HH:mm"
            ),
        },
    )
    st.caption(
        "Reference data. Follows the vessel search and ignores the date, "
        "vessel, and destination filters."
    )


def _render_aton() -> None:
    st.subheader("Aids to navigation")
    data = load_aton()
    if isinstance(data, QueryError):
        st.error(data.message)
        return
    if data.locations.empty and data.type_counts.empty:
        empty_state(NO_ATON)
        return

    left, right = st.columns(2)
    with left:
        _render_aton_map(data.locations)
    with right:
        _render_aton_types(data.type_counts)

    st.caption(
        "AtoN reference data ignores the date, vessel, and destination "
        "filters. The feed does not currently relay message type 21."
    )


def _render_aton_map(frame: pd.DataFrame) -> None:
    if frame.empty:
        empty_state(NO_ATON_COORDS)
        return

    plot = frame.copy()
    plot["label"] = plot["name"].fillna(plot["mmsi"])
    plot["type_label"] = plot["aton_type_code"].apply(
        lambda value: "Unknown" if pd.isna(value) else str(int(value))
    )

    layer = pdk.Layer(
        "ScatterplotLayer",
        data=plot,
        get_position=["longitude", "latitude"],
        get_radius=1200,
        radius_min_pixels=5,
        radius_max_pixels=20,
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
                "{label}\n"
                "MMSI: {mmsi}\n"
                "Type: {type_label}"
            )
        },
    )
    st.pydeck_chart(deck, height=360)


def _render_aton_types(frame: pd.DataFrame) -> None:
    if frame.empty:
        empty_state(NO_ATON)
        return

    max_count = float(frame["count"].max())
    base = alt.Chart(frame).encode(
        x=alt.X(
            "aton_type:N",
            title="AtoN type code",
            sort="-y",
            axis=alt.Axis(labelAngle=0),
        ),
        y=alt.Y(
            "count:Q",
            title="AtoN",
            scale=alt.Scale(domainMax=max_count * 1.18),
        ),
        tooltip=[
            alt.Tooltip("aton_type:N", title="Type code"),
            alt.Tooltip("count:Q", title="AtoN", format=","),
        ],
    )
    bars = base.mark_bar(color=ACCENT)
    labels = base.mark_text(dy=-6, color=TEXT).encode(
        text=alt.Text("count:Q", format=",")
    )
    st.altair_chart(
        finalize_chart(bars + labels, height=360),
        width="stretch",
    )
