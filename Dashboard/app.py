import html
import os

import numpy as np
import pandas as pd
import pyarrow.dataset as ds
import pyarrow.fs as pafs
import pydeck as pdk
import streamlit as st

from exposure import estimate_event_populations


st.set_page_config(
    page_title="Myanmar Conflict Exposure",
    page_icon="🌏",
    layout="wide",
)

BUCKET = "dsan-6000-jenimu-final-bucket"
ACLED_PATH = "dsan6000-data/acled_events.parquet"
JOB3_PATH = f"{BUCKET}/derived/spark_runs/job3_exposure/source=worldpop/"
POPULATION_PATH = f"{BUCKET}/derived/spark_runs/pop_h3_res9/source=worldpop/"
YEARS = tuple(range(2020, 2026))
RADII_KM = (1, 2, 5)
MAX_GEO_PRECISION = 2
MARKER_COLOR_LOW = (43, 109, 178)
MARKER_COLOR_HIGH = (224, 89, 61)
EVENT_COLUMNS = [
    "event_id_cnty",
    "event_date",
    "year",
    "event_type",
    "sub_event_type",
    "location",
    "admin1",
    "latitude",
    "longitude",
    "geo_precision",
    "fatalities",
]


@st.cache_resource
def get_s3_filesystem():
    region = os.environ.get("AWS_DEFAULT_REGION")
    if region:
        return pafs.S3FileSystem(region=region)
    return pafs.S3FileSystem()


@st.cache_data(show_spinner=False)
def load_events(year: int) -> pd.DataFrame:
    dataset = ds.dataset(
        ACLED_PATH,
        filesystem=get_s3_filesystem(),
        format="parquet",
    )
    filters = (
        (ds.field("country") == "Myanmar")
        & (ds.field("fatalities") >= 1)
        & (ds.field("year") == year)
        & (ds.field("geo_precision") <= MAX_GEO_PRECISION)
    )
    events = dataset.to_table(columns=EVENT_COLUMNS, filter=filters).to_pandas()
    events = events.dropna(subset=["latitude", "longitude"]).copy()
    valid_coordinates = (
        events["latitude"].between(-90, 90)
        & events["longitude"].between(-180, 180)
    )
    return events.loc[valid_coordinates].reset_index(drop=True)


@st.cache_data(show_spinner=False)
def load_population(year: int) -> dict[str, float]:
    dataset = ds.dataset(
        POPULATION_PATH,
        filesystem=get_s3_filesystem(),
        format="parquet",
        partitioning="hive",
    )
    filters = (ds.field("iso3") == "MMR") & (ds.field("year") == year)
    table = dataset.to_table(columns=["cell", "pop"], filter=filters)
    population = table.to_pandas()
    return dict(zip(population["cell"].astype(str), population["pop"].astype(float)))


@st.cache_data(show_spinner="Loading the selected year's exposure estimate...")
def load_annual_exposure(year: int, buffer_km: int) -> dict:
    dataset = ds.dataset(
        JOB3_PATH,
        filesystem=get_s3_filesystem(),
        format="parquet",
    )
    filters = (
        (ds.field("source") == "worldpop")
        & (ds.field("iso3") == "MMR")
        & (ds.field("year") == year)
        & (ds.field("buffer_km") == buffer_km)
        & (ds.field("max_geo_precision") == MAX_GEO_PRECISION)
    )
    rows = dataset.to_table(
        columns=["exposed_pop_t", "exposed_h3_cells"],
        filter=filters,
    ).to_pylist()
    if len(rows) != 1:
        raise ValueError(
            "Expected exactly one Job 3 estimate for the selected year, radius, "
            f"and precision; found {len(rows)}."
        )
    if rows[0]["exposed_pop_t"] is None:
        raise ValueError("The Job 3 output has no population estimate for this selection.")
    return {
        "population": round(rows[0]["exposed_pop_t"]),
        "cells": rows[0]["exposed_h3_cells"],
    }


@st.cache_data(show_spinner="Estimating population around each event for map shading...")
def load_event_map_data(year: int, buffer_km: int) -> pd.DataFrame:
    events = load_events(year)
    population_by_cell = load_population(year)
    events["local_exposed_population"] = estimate_event_populations(
        events,
        population_by_cell,
        buffer_km,
    )
    max_value = float(events["local_exposed_population"].max()) if not events.empty else 0
    scale = np.log1p(events["local_exposed_population"].to_numpy())
    scale = scale / np.log1p(max_value) if max_value > 0 else np.zeros(len(events))

    low = np.array(MARKER_COLOR_LOW)
    high = np.array(MARKER_COLOR_HIGH)
    colors = low + (high - low) * scale[:, None]
    events["marker_color"] = [
        [int(red), int(green), int(blue), 235]
        for red, green, blue in colors
    ]
    events["tooltip_html"] = events.apply(
        lambda row: (
            f"<b>{html.escape(str(row['event_type']))}</b><br>"
            f"{html.escape(str(row['event_date']))} · "
            f"{html.escape(str(row['location']))}<br>"
            f"Fatalities: {int(row['fatalities'])}<br>"
            f"Population in this event buffer: "
            f"{row['local_exposed_population']:,.0f}"
        ),
        axis=1,
    )
    return events


def format_population(value: int) -> str:
    return f"{value:,}"


def main() -> None:
    st.title("Myanmar Conflict Exposure")
    st.caption(
        "Estimated population living in H3 cells within the selected distance "
        "of fatal conflict events, using WorldPop Global 2."
    )

    with st.sidebar:
        st.header("Filters")
        year = st.selectbox("Year", YEARS, index=len(YEARS) - 1)
        buffer_km = st.selectbox(
            "Buffer radius",
            RADII_KM,
            index=0,
            format_func=lambda value: f"{value} km",
        )
        show_buffer_circles = st.checkbox(
            "Show event buffer circles",
            value=False,
            help="Turn on to draw the selected radius around every event. Dense areas may look crowded.",
        )

    exposure = load_annual_exposure(year, buffer_km)
    events = load_event_map_data(year, buffer_km)

    metrics = st.columns(3)
    metrics[0].metric(
        "Estimated population exposed",
        format_population(exposure["population"]),
    )
    metrics[1].metric("Fatal conflict events", f"{len(events):,}")
    metrics[2].metric("Unique exposed H3 cells", f"{exposure['cells']:,}")

    if events.empty:
        st.warning("No fatal conflict events with valid coordinates match these filters.")
        return

    layers = []
    if show_buffer_circles:
        layers.append(
            pdk.Layer(
                "ScatterplotLayer",
                data=events,
                get_position="[longitude, latitude]",
                get_radius=buffer_km * 1000,
                radius_units="meters",
                radius_max_pixels=50,
                get_fill_color=[69, 134, 194, 10],
                get_line_color=[51, 112, 165, 35],
                line_width_min_pixels=1,
                stroked=True,
                filled=True,
                pickable=False,
            )
        )
    event_layer = pdk.Layer(
        "ScatterplotLayer",
        data=events,
        get_position="[longitude, latitude]",
        get_radius=3,
        radius_units="pixels",
        radius_min_pixels=2,
        radius_max_pixels=6,
        get_fill_color="marker_color",
        get_line_color=[255, 255, 255, 160],
        line_width_min_pixels=1,
        stroked=True,
        filled=True,
        pickable=True,
        auto_highlight=True,
    )
    layers.append(event_layer)
    deck = pdk.Deck(
        layers=layers,
        initial_view_state=pdk.ViewState(
            latitude=19.5,
            longitude=96.0,
            zoom=5.5,
            pitch=0,
        ),
        map_style="https://basemaps.cartocdn.com/gl/positron-gl-style/style.json",
        tooltip={
            "html": "{tooltip_html}",
            "style": {
                "backgroundColor": "#1f2937",
                "color": "#f9fafb",
            },
        },
    )
    st.pydeck_chart(deck, width="stretch", height=680)
    max_event_population = float(events["local_exposed_population"].max())
    low_color = f"rgb{MARKER_COLOR_LOW}"
    high_color = f"rgb{MARKER_COLOR_HIGH}"
    st.markdown(
        f"""
        <div style="max-width: 520px; margin: 0.25rem 0 0.75rem;">
          <div style="font-size: 0.9rem; margin-bottom: 0.35rem;">
            Population within each event buffer (log-scaled)
          </div>
          <div style="display: flex; align-items: center; gap: 0.6rem;">
            <span>0</span>
            <div role="img" aria-label="Gradient from lower to higher population"
                 style="height: 12px; flex: 1; border-radius: 6px;
                        background: linear-gradient(90deg, {low_color}, {high_color});">
            </div>
            <span>{max_event_population:,.0f}</span>
          </div>
        </div>
        """,
        unsafe_allow_html=True,
    )
    st.caption(
        "Buffer circles are optional and hidden by default. Circles near the border "
        "may extend into neighboring countries; the annual population estimate "
        "counts Myanmar cells only."
    )
    st.caption(
        "Location precision is fixed at ≤2 for all results. "
        "The annual estimate counts each exposed H3 cell once, even when event "
        "buffers overlap. Marker colors show population within each individual "
        "event buffer, so marker values can overlap and are not summed for the "
        "headline total."
    )


if __name__ == "__main__":
    main()
