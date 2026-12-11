"""Daily trends and coverage page: activity over time and data completeness."""

from __future__ import annotations

from datetime import date

import altair as alt
import pandas as pd
import streamlit as st

from dashboard.data import (
    QueryError,
    load_coverage,
    load_daily_trends,
    load_vessel_options,
)
from dashboard.theme import (
    ACCENT,
    SECONDARY,
    TEXT,
    empty_state,
    finalize_chart,
    format_count,
    format_decimal,
)

ALL_VESSELS = ""
NO_VESSELS = "No vessels match the current search."
NO_DAILY = "No daily activity in the selected period."
NO_CALLS = "No port calls in the selected period."
NO_DISTANCE = "No vessel distance in the selected period."
NO_TRANSPONDER = "No position data for a class comparison."

MOVEMENT_ORDER = ["Moving", "Slow movement", "Stationary", "High speed"]
MOVEMENT_COLORS = {
    "Moving": ACCENT,
    "Slow movement": "#C28E0E",
    "Stationary": SECONDARY,
    "High speed": "#B5543B",
}


def render(start_date: date, end_date: date, vessel_search: str) -> None:
    """Render the Daily trends and coverage page."""
    options = load_vessel_options(vessel_search)
    if isinstance(options, QueryError):
        st.error(options.message)
        return

    mmsis = [option["mmsi"] for option in options]
    labels = {option["mmsi"]: option["label"] for option in options}
    labels[ALL_VESSELS] = "All vessels"

    if mmsis:
        if st.session_state.get("daily_vessel") not in [ALL_VESSELS, *mmsis]:
            st.session_state["daily_vessel"] = ALL_VESSELS
        selected_mmsi = st.selectbox(
            "Vessel",
            [ALL_VESSELS, *mmsis],
            format_func=lambda value: labels[value],
            key="daily_vessel",
        )
    else:
        selected_mmsi = ALL_VESSELS
        st.caption(NO_VESSELS)

    st.caption(
        f"Date: {start_date.isoformat()} to {end_date.isoformat()} UTC"
        f" | Vessel: {labels[selected_mmsi]}"
        f" | Vessel search: {vessel_search.strip() or 'none'}"
    )

    data = load_daily_trends(
        start_date,
        end_date,
        vessel_search,
        selected_mmsi,
    )
    if isinstance(data, QueryError):
        st.error(data.message)
        return

    _render_kpis(data.kpis)

    left, right = st.columns(2)
    with left:
        _render_active_vessels_per_hour(data.active_vessels_per_hour)
        _render_active_vessels(data.active_vessels_per_day)
    with right:
        _render_distance_per_hour(data.distance_per_hour)
        _render_distance(data.distance_per_day)

    _render_activity_minutes_per_hour(data.activity_minutes_per_hour)
    _render_activity_minutes(data.activity_minutes_per_day)

    left, right = st.columns(2)
    with left:
        _render_port_calls_per_hour(data.port_calls_per_hour)
        _render_port_calls(data.port_calls_per_day)
    with right:
        _render_signal_gaps_per_hour(data.signal_gap_per_hour)
        _render_signal_gaps(data.signal_gap_per_day)

    _render_top_vessels(data.top_vessels_by_distance)
    _render_coverage()


def _render_kpis(kpis: dict) -> None:
    first = st.columns(3)
    first[0].metric(
        "Active vessel-days",
        format_count(kpis.get("active_vessel_days")),
    )
    first[1].metric(
        "Total distance (daily sum)",
        format_decimal(kpis.get("total_distance_nm"), "nm"),
    )
    first[2].metric(
        "Total activity minutes",
        format_decimal(kpis.get("total_activity_minutes"), "min"),
    )

    second = st.columns(3)
    second[0].metric(
        "Total signal gap minutes",
        format_decimal(kpis.get("total_signal_gap_minutes"), "min"),
    )
    second[1].metric(
        "Average reported speed",
        format_decimal(kpis.get("average_speed_knots"), "kn"),
    )
    second[2].metric("Port calls", format_count(kpis.get("port_calls")))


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
                alt.Tooltip(
                    "active_vessels:Q", title="Vessels", format=","
                ),
            ],
        )
    )
    st.altair_chart(finalize_chart(chart), width="stretch")


def _render_active_vessels(frame: pd.DataFrame) -> None:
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
                alt.Tooltip(
                    "active_vessels:Q", title="Vessels", format=","
                ),
            ],
        )
    )
    st.altair_chart(finalize_chart(chart), width="stretch")


def _render_distance_per_hour(frame: pd.DataFrame) -> None:
    st.subheader("Distance per hour")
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
            y=alt.Y("distance_nm:Q", title="Distance (nm)"),
            tooltip=[
                alt.Tooltip("hour_label:N", title="Hour"),
                alt.Tooltip(
                    "distance_nm:Q", title="Distance (nm)", format=",.1f"
                ),
            ],
        )
    )
    st.altair_chart(finalize_chart(chart), width="stretch")


def _render_distance(frame: pd.DataFrame) -> None:
    st.subheader("Distance per day")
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
            y=alt.Y("distance_nm:Q", title="Distance (nm)"),
            tooltip=[
                alt.Tooltip("date:T", title="Date", format="%Y-%m-%d"),
                alt.Tooltip(
                    "distance_nm:Q", title="Distance (nm)", format=",.1f"
                ),
            ],
        )
    )
    st.altair_chart(finalize_chart(chart), width="stretch")


def _render_activity_minutes_per_hour(frame: pd.DataFrame) -> None:
    st.subheader("Activity minutes per hour by movement type")
    if frame.empty:
        empty_state(NO_DAILY)
        return

    chart = (
        alt.Chart(frame)
        .mark_bar()
        .encode(
            x=alt.X(
                "hour_label:N",
                title="Hour of day (UTC)",
                axis=alt.Axis(labelAngle=0),
            ),
            y=alt.Y("minutes:Q", title="Minutes", stack="zero"),
            color=alt.Color(
                "movement_type:N",
                title=None,
                sort=MOVEMENT_ORDER,
                scale=alt.Scale(
                    domain=MOVEMENT_ORDER,
                    range=[MOVEMENT_COLORS[item] for item in MOVEMENT_ORDER],
                ),
            ),
            tooltip=[
                alt.Tooltip("hour_label:N", title="Hour"),
                alt.Tooltip("movement_type:N", title="Movement type"),
                alt.Tooltip("minutes:Q", title="Minutes", format=",.1f"),
            ],
        )
    )
    st.altair_chart(finalize_chart(chart), width="stretch")


def _render_activity_minutes(frame: pd.DataFrame) -> None:
    st.subheader("Activity minutes per day by movement type")
    if frame.empty:
        empty_state(NO_DAILY)
        return

    chart = (
        alt.Chart(frame)
        .mark_bar()
        .encode(
            x=alt.X(
                "date:T",
                title="Date (UTC)",
                axis=alt.Axis(format="%Y-%m-%d", labelAngle=0),
            ),
            y=alt.Y("minutes:Q", title="Minutes", stack="zero"),
            color=alt.Color(
                "movement_type:N",
                title=None,
                sort=MOVEMENT_ORDER,
                scale=alt.Scale(
                    domain=MOVEMENT_ORDER,
                    range=[MOVEMENT_COLORS[item] for item in MOVEMENT_ORDER],
                ),
            ),
            tooltip=[
                alt.Tooltip("date:T", title="Date", format="%Y-%m-%d"),
                alt.Tooltip("movement_type:N", title="Movement type"),
                alt.Tooltip("minutes:Q", title="Minutes", format=",.1f"),
            ],
        )
    )
    st.altair_chart(finalize_chart(chart), width="stretch")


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
            scale=alt.Scale(domainMax=max_calls * 1.18),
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


def _render_port_calls(frame: pd.DataFrame) -> None:
    st.subheader("Port calls per day")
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
            scale=alt.Scale(domainMax=max_calls * 1.18),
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


def _render_signal_gaps_per_hour(frame: pd.DataFrame) -> None:
    st.subheader("Signal gap minutes per hour")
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
            y=alt.Y("signal_gap_minutes:Q", title="Signal gap minutes"),
            tooltip=[
                alt.Tooltip("hour_label:N", title="Hour"),
                alt.Tooltip(
                    "signal_gap_minutes:Q",
                    title="Signal gap minutes",
                    format=",.1f",
                ),
            ],
        )
    )
    st.altair_chart(finalize_chart(chart), width="stretch")


def _render_signal_gaps(frame: pd.DataFrame) -> None:
    st.subheader("Signal gap minutes per day")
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
            y=alt.Y("signal_gap_minutes:Q", title="Signal gap minutes"),
            tooltip=[
                alt.Tooltip("date:T", title="Date", format="%Y-%m-%d"),
                alt.Tooltip(
                    "signal_gap_minutes:Q",
                    title="Signal gap minutes",
                    format=",.1f",
                ),
            ],
        )
    )
    st.altair_chart(finalize_chart(chart), width="stretch")


def _render_top_vessels(frame: pd.DataFrame) -> None:
    st.subheader("Top 10 vessels by distance")
    if frame.empty:
        empty_state(NO_DISTANCE)
        return

    plot = frame.copy()
    plot["vessel_label"] = (
        plot["vessel_name"] + " (" + plot["mmsi"] + ")"
    )
    max_distance = float(plot["distance_nm"].max())
    base = alt.Chart(plot).encode(
        y=alt.Y("vessel_label:N", title=None, sort="-x"),
        x=alt.X(
            "distance_nm:Q",
            title="Distance (nm)",
            scale=alt.Scale(domainMax=max_distance * 1.18),
        ),
        tooltip=[
            alt.Tooltip("vessel_label:N", title="Vessel"),
            alt.Tooltip(
                "distance_nm:Q", title="Distance (nm)", format=",.1f"
            ),
        ],
    )
    bars = base.mark_bar(color=ACCENT)
    labels = base.mark_text(align="left", dx=4, color=TEXT).encode(
        text=alt.Text("distance_nm:Q", format=",.1f")
    )
    st.altair_chart(
        finalize_chart(bars + labels, height=320),
        width="stretch",
    )


def _render_coverage() -> None:
    st.subheader("Coverage")
    data = load_coverage()
    if isinstance(data, QueryError):
        st.error(data.message)
        return

    st.caption(
        "Full serving copy. Ignores the date and vessel filters."
    )
    st.dataframe(
        data.coverage,
        hide_index=True,
        width="stretch",
    )
    _render_transponder(data.transponder_comparison)


def _render_transponder(frame: pd.DataFrame) -> None:
    st.subheader("Transponder class comparison")
    if frame.empty:
        empty_state(NO_TRANSPONDER)
        return

    display = frame.rename(
        columns={
            "transponder_class": "Class",
            "positions": "Positions",
            "vessels": "Distinct vessels",
            "average_reported_speed_knots": (
                "Average reported speed (kn)"
            ),
            "average_calculated_speed_knots": (
                "Average calculated speed (kn)"
            ),
            "signal_gaps": "Signal gaps",
            "invalid_movements": "Invalid movements",
        }
    )
    st.dataframe(
        display,
        hide_index=True,
        width="stretch",
        column_config={
            "Positions": st.column_config.NumberColumn(format="%d"),
            "Distinct vessels": st.column_config.NumberColumn(format="%d"),
            "Average reported speed (kn)": st.column_config.NumberColumn(
                format="%.1f"
            ),
            "Average calculated speed (kn)": st.column_config.NumberColumn(
                format="%.1f"
            ),
            "Signal gaps": st.column_config.NumberColumn(format="%d"),
            "Invalid movements": st.column_config.NumberColumn(format="%d"),
        },
    )
    st.caption(
        "Full serving copy. Ignores the date and vessel filters."
    )
