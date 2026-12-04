"""Vessel movement page: track, speed, activity, and movement quality."""

from __future__ import annotations

from datetime import date

import altair as alt
import pandas as pd
import pydeck as pdk
import streamlit as st

from dashboard.data import QueryError, load_movement, load_vessel_options
from dashboard.theme import (
    ACCENT,
    SECONDARY,
    TEXT,
    STATE_ORDER,
    empty_state,
    finalize_chart,
    format_count,
    format_decimal,
    state_color_scale,
    zoom_for_points,
)

TRANSPONDER_CLASSES = ["All", "A", "B", "Unknown"]

NO_VESSEL_POSITIONS = (
    "No position data for the selected vessel in the selected period."
)
NO_FLEET_POSITIONS = "No fleet position data in the selected period."
NO_SPEED = "No reported speed data for the selected vessel in the selected period."
NO_ACTIVITY = "No activity segments for the selected vessel in the selected period."
NO_FLEET_SPEED = "No fleet speed data in the selected period."
NO_SPEED_COMPARISON = (
    "Not enough fleet positions to compare calculated and reported speed."
)
NO_FLEET_ACTIVITY = "No fleet activity in the selected period."


def render(start_date: date, end_date: date, vessel_search: str) -> None:
    """Render the Vessel movement page."""
    options = load_vessel_options(vessel_search)
    if isinstance(options, QueryError):
        st.error(options.message)
        return
    if not options:
        st.caption(
            f"Date: {start_date.isoformat()} to {end_date.isoformat()} UTC"
            f" | Vessel search: {vessel_search.strip() or 'none'}"
        )
        empty_state("No vessels match the current search.")
        return

    mmsis = [option["mmsi"] for option in options]
    labels = {option["mmsi"]: option["label"] for option in options}
    if st.session_state.get("movement_vessel") not in mmsis:
        st.session_state["movement_vessel"] = mmsis[0]

    vessel_column, class_column = st.columns([3, 1])
    with vessel_column:
        selected_mmsi = st.selectbox(
            "Vessel",
            mmsis,
            format_func=lambda value: labels[value],
            key="movement_vessel",
        )
    with class_column:
        transponder_class = st.selectbox(
            "Transponder class",
            TRANSPONDER_CLASSES,
            key="movement_class",
        )

    st.caption(
        f"Date: {start_date.isoformat()} to {end_date.isoformat()} UTC"
        f" | Vessel: {labels[selected_mmsi]}"
        f" | Class: {transponder_class}"
        f" | Vessel search: {vessel_search.strip() or 'none'}"
    )

    data = load_movement(
        start_date,
        end_date,
        vessel_search,
        selected_mmsi,
        transponder_class,
    )
    if isinstance(data, QueryError):
        st.error(data.message)
        return

    _render_kpis(data.kpis)

    _render_track(data.positions, labels[selected_mmsi])

    left, right = st.columns(2)
    with left:
        _render_speed_over_time(data.positions)
    with right:
        _render_activity_timeline(data.activity_segments)

    left, right = st.columns(2)
    with left:
        _render_fleet_speed_distribution(data.fleet_speeds)
    with right:
        _render_fleet_speed_comparison(data.fleet_speed_pairs)

    _render_fleet_activity(data.fleet_activity)

    _render_position_table(data.positions)
    _render_quality_table(data.quality)


def _render_kpis(kpis: dict) -> None:
    first = st.columns(3)
    first[0].metric("Positions", format_count(kpis.get("positions")))
    first[1].metric(
        "Observed distance",
        format_decimal(kpis.get("observed_distance_nm"), "nm"),
    )
    first[2].metric(
        "Average reported speed",
        format_decimal(kpis.get("average_speed_knots"), "kn"),
    )

    second = st.columns(3)
    second[0].metric(
        "Maximum reported speed",
        format_decimal(kpis.get("maximum_speed_knots"), "kn"),
    )
    second[1].metric("Signal gaps", format_count(kpis.get("signal_gaps")))
    second[2].metric(
        "Invalid movements",
        format_count(kpis.get("invalid_movements")),
    )


def _render_track(frame: pd.DataFrame, label: str) -> None:
    st.subheader("Track")
    if frame.empty:
        empty_state(NO_VESSEL_POSITIONS)
        return

    track = frame.copy()
    track["timestamp_label"] = pd.to_datetime(
        track["timestamp_utc"]
    ).dt.strftime("%Y-%m-%d %H:%M UTC")
    track["speed_label"] = track["speed_over_ground"].apply(
        lambda value: "n/a" if pd.isna(value) else f"{float(value):.1f} kn"
    )
    track["vessel_label"] = label
    path = track[["longitude", "latitude"]].to_numpy().tolist()

    path_layer = pdk.Layer(
        "PathLayer",
        [{"path": path}],
        get_path="path",
        get_color=[31, 90, 110, 210],
        width_min_pixels=2,
        pickable=False,
    )
    point_layer = pdk.Layer(
        "ScatterplotLayer",
        data=track,
        get_position=["longitude", "latitude"],
        get_fill_color=[31, 90, 110, 190],
        get_line_color=[255, 255, 255],
        get_radius=500,
        radius_min_pixels=4,
        radius_max_pixels=12,
        line_width_min_pixels=1,
        pickable=True,
        auto_highlight=True,
    )
    view_state = pdk.ViewState(
        latitude=float(track["latitude"].mean()),
        longitude=float(track["longitude"].mean()),
        zoom=zoom_for_points(track["latitude"], track["longitude"]),
        pitch=0,
    )
    deck = pdk.Deck(
        layers=[path_layer, point_layer],
        initial_view_state=view_state,
        map_style="https://basemaps.cartocdn.com/gl/positron-gl-style/style.json",
        tooltip={
            "text": (
                "{vessel_label}\n"
                "{timestamp_label}\n"
                "{speed_label}"
            )
        },
    )
    st.pydeck_chart(deck, height=420)


def _render_speed_over_time(frame: pd.DataFrame) -> None:
    st.subheader("Speed over time")
    speed = frame.dropna(subset=["speed_over_ground"])
    if speed.empty:
        empty_state(NO_SPEED)
        return
    chart = (
        alt.Chart(speed)
        .mark_line(point=True, color=ACCENT, strokeWidth=2)
        .encode(
            x=alt.X(
                "timestamp_utc:T",
                title="Time (UTC)",
                axis=alt.Axis(format="%m-%d %H:%M", labelAngle=-30),
            ),
            y=alt.Y(
                "speed_over_ground:Q",
                title="Speed (kn)",
                scale=alt.Scale(zero=True),
            ),
            tooltip=[
                alt.Tooltip(
                    "timestamp_utc:T",
                    title="Time (UTC)",
                    format="%Y-%m-%d %H:%M",
                ),
                alt.Tooltip(
                    "speed_over_ground:Q",
                    title="Speed (kn)",
                    format=".1f",
                ),
            ],
        )
    )
    st.altair_chart(finalize_chart(chart), width="stretch")


def _render_activity_timeline(frame: pd.DataFrame) -> None:
    st.subheader("Activity timeline")
    if frame.empty:
        empty_state(NO_ACTIVITY)
        return

    segments = frame.copy()
    segments["activity_start_timestamp"] = pd.to_datetime(
        segments["activity_start_timestamp"]
    )
    end = pd.to_datetime(segments["activity_end_timestamp"]).fillna(
        segments["activity_start_timestamp"]
    )
    segments["display_end"] = [
        max(end_value, start_value + pd.Timedelta(minutes=1))
        for start_value, end_value in zip(
            segments["activity_start_timestamp"], end
        )
    ]
    segments["activity_state"] = segments["activity_state"].fillna("UNKNOWN")
    segments["duration_minutes"] = segments["duration_minutes"].fillna(0.0)
    states = list(dict.fromkeys(segments["activity_state"]))
    order = [state for state in STATE_ORDER if state in states]

    chart = (
        alt.Chart(segments)
        .mark_bar(size=18, cornerRadius=2)
        .encode(
            x=alt.X(
                "activity_start_timestamp:T",
                title="Time (UTC)",
                axis=alt.Axis(format="%m-%d %H:%M", labelAngle=-30),
            ),
            x2="display_end:T",
            y=alt.Y(
                "activity_state:N",
                title=None,
                sort=order,
            ),
            color=alt.Color(
                "activity_state:N",
                scale=state_color_scale(states),
                legend=None,
            ),
            tooltip=[
                alt.Tooltip("activity_state:N", title="State"),
                alt.Tooltip(
                    "activity_start_timestamp:T",
                    title="Start (UTC)",
                    format="%Y-%m-%d %H:%M",
                ),
                alt.Tooltip(
                    "activity_end_timestamp:T",
                    title="End (UTC)",
                    format="%Y-%m-%d %H:%M",
                ),
                alt.Tooltip(
                    "duration_minutes:Q",
                    title="Duration (min)",
                    format=".1f",
                ),
            ],
        )
    )
    st.altair_chart(finalize_chart(chart), width="stretch")


def _render_fleet_speed_distribution(frame: pd.DataFrame) -> None:
    st.subheader("Fleet speed distribution")
    if frame.empty:
        empty_state(NO_FLEET_SPEED)
        return
    chart = (
        alt.Chart(frame)
        .mark_bar(color=ACCENT)
        .encode(
            x=alt.X(
                "speed_over_ground:Q",
                bin=alt.Bin(maxbins=30),
                title="Reported speed (kn)",
            ),
            y=alt.Y("count():Q", title="Positions"),
            tooltip=[
                alt.Tooltip("count():Q", title="Positions", format=","),
            ],
        )
    )
    st.altair_chart(finalize_chart(chart), width="stretch")


def _render_fleet_speed_comparison(frame: pd.DataFrame) -> None:
    st.subheader("Calculated versus reported speed")
    if len(frame) < 2:
        empty_state(NO_SPEED_COMPARISON)
        return

    top = max(
        float(frame["speed_over_ground"].max()),
        float(frame["calculated_speed_knots"].max()),
        1.0,
    )
    limit = top * 1.05
    reference = pd.DataFrame({"speed": [0.0, limit]})

    reference_line = (
        alt.Chart(reference)
        .mark_line(color=SECONDARY, strokeDash=[4, 4])
        .encode(
            x=alt.X(
                "speed:Q",
                title="Reported speed (kn)",
                scale=alt.Scale(domain=[0, limit]),
            ),
            y=alt.Y(
                "speed:Q",
                title="Calculated speed (kn)",
                scale=alt.Scale(domain=[0, limit]),
            ),
        )
    )
    points = (
        alt.Chart(frame)
        .mark_circle(size=50, color=ACCENT, opacity=0.6)
        .encode(
            x=alt.X(
                "speed_over_ground:Q",
                title="Reported speed (kn)",
                scale=alt.Scale(domain=[0, limit]),
            ),
            y=alt.Y(
                "calculated_speed_knots:Q",
                title="Calculated speed (kn)",
                scale=alt.Scale(domain=[0, limit]),
            ),
            tooltip=[
                alt.Tooltip(
                    "speed_over_ground:Q",
                    title="Reported (kn)",
                    format=".1f",
                ),
                alt.Tooltip(
                    "calculated_speed_knots:Q",
                    title="Calculated (kn)",
                    format=".1f",
                ),
                alt.Tooltip(
                    "speed_difference_knots:Q",
                    title="Difference (kn)",
                    format="+.1f",
                ),
            ],
        )
    )
    st.altair_chart(
        finalize_chart(reference_line + points),
        width="stretch",
    )
    st.caption("The dashed line is calculated speed equal to reported speed.")


def _render_fleet_activity(frame: pd.DataFrame) -> None:
    st.subheader("Fleet activity time by state")
    if frame.empty:
        empty_state(NO_FLEET_ACTIVITY)
        return

    activity = frame.copy()
    activity["activity_state"] = activity["activity_state"].fillna("UNKNOWN")
    activity["duration_minutes"] = activity["duration_minutes"].fillna(0.0)
    states = list(dict.fromkeys(activity["activity_state"]))
    base = alt.Chart(activity).encode(
        x=alt.X(
            "activity_state:N",
            title=None,
            sort="-y",
            axis=alt.Axis(labelAngle=0),
        ),
        y=alt.Y("duration_minutes:Q", title="Minutes"),
        color=alt.Color(
            "activity_state:N",
            scale=state_color_scale(states),
            legend=None,
        ),
        tooltip=[
            alt.Tooltip("activity_state:N", title="State"),
            alt.Tooltip(
                "duration_minutes:Q",
                title="Minutes",
                format=",.1f",
            ),
        ],
    )
    bars = base.mark_bar()
    labels = base.mark_text(dy=-6, color=TEXT).encode(
        text=alt.Text("duration_minutes:Q", format=",.1f")
    )
    st.altair_chart(finalize_chart(bars + labels), width="stretch")


def _render_position_table(frame: pd.DataFrame) -> None:
    st.subheader("Selected vessel positions")
    if frame.empty:
        empty_state(NO_VESSEL_POSITIONS)
        return

    display = frame.copy()
    display["is_signal_gap"] = display["is_signal_gap"].apply(
        lambda value: "Yes" if pd.notna(value) and bool(value) else "No"
    )
    display["is_invalid_movement"] = display["is_invalid_movement"].apply(
        lambda value: "Yes" if pd.notna(value) and bool(value) else "No"
    )
    display = display.rename(
        columns={
            "timestamp_utc": "Timestamp (UTC)",
            "latitude": "Latitude",
            "longitude": "Longitude",
            "speed_over_ground": "Speed (kn)",
            "course_over_ground": "Course (deg)",
            "distance_from_previous_nm": "Distance from previous (nm)",
            "is_signal_gap": "Signal gap",
            "is_invalid_movement": "Invalid movement",
        }
    )
    st.dataframe(
        display,
        hide_index=True,
        width="stretch",
        column_config={
            "Timestamp (UTC)": st.column_config.DatetimeColumn(
                format="YYYY-MM-DD HH:mm"
            ),
            "Latitude": st.column_config.NumberColumn(format="%.5f"),
            "Longitude": st.column_config.NumberColumn(format="%.5f"),
            "Speed (kn)": st.column_config.NumberColumn(format="%.1f"),
            "Course (deg)": st.column_config.NumberColumn(format="%.1f"),
            "Distance from previous (nm)": st.column_config.NumberColumn(
                format="%.1f"
            ),
        },
    )
    st.caption(
        "UTC times. Distance from previous is blank for the first position."
    )


def _render_quality_table(quality: dict) -> None:
    st.subheader("Movement quality")
    summary = pd.DataFrame(
        [
            {
                "Positions": format_count(quality.get("positions")),
                "Median speed difference (kn)": format_decimal(
                    quality.get("median_speed_difference_knots")
                ),
                "95th percentile absolute difference (kn)": format_decimal(
                    quality.get("p95_absolute_speed_difference_knots")
                ),
                "Positions above 5 kn difference": format_count(
                    quality.get("speed_difference_over_5_knots")
                ),
                "Signal gaps": format_count(quality.get("signal_gaps")),
                "Invalid movements": format_count(
                    quality.get("invalid_movements")
                ),
            }
        ]
    )
    styled = summary.style.set_properties(**{"text-align": "right"})
    st.dataframe(styled, hide_index=True, width="stretch")
    st.caption(
        "Speed difference is calculated minus reported. Positive means the "
        "calculated speed is higher."
    )
