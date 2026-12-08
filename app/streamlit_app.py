from datetime import date, datetime, timedelta
from html import escape
import os
from pathlib import Path
import sys
from zoneinfo import ZoneInfo

import pandas as pd
import pydeck as pdk
import snowflake.connector
import streamlit as st
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.data_access import (
    build_low_tide_window,
    connection_options,
    fetch_dataframe,
    has_adequate_hourly_forecast_coverage,
    local_current_date,
    qualified_table,
)


load_dotenv(ROOT / ".env")

st.set_page_config(
    page_title="Coastal Explorer",
    page_icon="🌊",
    layout="wide",
)


@st.cache_resource
def get_connection() -> snowflake.connector.SnowflakeConnection:
    return snowflake.connector.connect(**connection_options(os.environ))


@st.cache_data(ttl=300, show_spinner=False)
def query_dataframe(
    query: str, parameters: tuple[object, ...] = ()
) -> pd.DataFrame:
    return fetch_dataframe(get_connection(), query, parameters)


def table(database: str, schema: str, name: str) -> str:
    return qualified_table(database, schema, name)


def load_beaches(database: str, intermediate_schema: str) -> pd.DataFrame:
    dim_beaches = table(database, intermediate_schema, "DIM_BEACHES")
    return query_dataframe(
        f"""
        SELECT beach_id, name, city, state, timezone, latitude, longitude,
               habitat, noaa_station, tide_threshold
        FROM {dim_beaches}
        ORDER BY state, name
        """
    )


def load_tide_series(
    database: str,
    intermediate_schema: str,
    beach_id: str,
    visit_date: date,
    forecast: bool,
) -> pd.DataFrame:
    if forecast:
        source_table = table(
            database, intermediate_schema, "INT_BEACH_TIDE_PREDICTIONS"
        )
        value_column = "tide_height_ft"
    else:
        source_table = table(
            database, intermediate_schema, "INT_BEACH_WATER_LEVELS"
        )
        value_column = "water_level_ft"

    beach_table = table(database, intermediate_schema, "DIM_BEACHES")
    return query_dataframe(
        f"""
        SELECT
            CONVERT_TIMEZONE(beaches.timezone, tides.timestamp_utc)
                ::TIMESTAMP_NTZ AS local_timestamp,
            tides.{value_column} AS water_level_ft,
            tides.units,
            tides.datum,
            tides.retrieved_at
        FROM {source_table} AS tides
        INNER JOIN {beach_table} AS beaches
            ON beaches.beach_id = tides.beach_id
        WHERE tides.beach_id = %s
          AND CONVERT_TIMEZONE(beaches.timezone, tides.timestamp_utc)::DATE = %s
          AND tides.datum = 'MLLW'
          AND tides.{value_column} IS NOT NULL
        ORDER BY tides.timestamp_utc
        LIMIT 2000
        """,
        (beach_id, visit_date),
    )


def load_species(
    database: str, marts_schema: str, beach_id: str, days: int
) -> pd.DataFrame:
    metric_columns = {
        7: "observations_7d",
        14: "observations_14d",
        30: "observations_30d",
    }
    metric = metric_columns[days]
    species_table = table(database, marts_schema, "FCT_SPECIES_ROLLING")
    return query_dataframe(
        f"""
        SELECT species_name, taxon_id, {metric} AS observation_count,
               observers_7d, observers_365d, rank_30d, as_of_date,
               last_ingested_at
        FROM {species_table}
        WHERE beach_id = %s
          AND {metric} > 0
        QUALIFY as_of_date = MAX(as_of_date) OVER (PARTITION BY beach_id)
        ORDER BY observation_count DESC, species_name
        LIMIT 20
        """,
        (beach_id,),
    )


def load_uncommon_sightings(
    database: str,
    marts_schema: str,
    intermediate_schema: str,
    beach_id: str,
    start_date: date,
    end_date: date,
) -> pd.DataFrame:
    sightings_table = table(
        database, marts_schema, "FCT_RARE_SPECIES_SIGHTINGS"
    )
    beaches_table = table(database, intermediate_schema, "DIM_BEACHES")
    return query_dataframe(
        f"""
        SELECT
            sightings.observation_id,
            sightings.taxon_id,
            COALESCE(
                sightings.common_name,
                sightings.scientific_name,
                sightings.taxon_id
            ) AS species_name,
            sightings.scientific_name,
            COALESCE(
                CONVERT_TIMEZONE(
                    beaches.timezone,
                    sightings.time_observed_at
                )::DATE,
                sightings.observed_on
            ) AS local_observation_date,
            CONVERT_TIMEZONE(
                beaches.timezone,
                sightings.time_observed_at
            )::TIMESTAMP_NTZ AS local_observation_time,
            sightings.latitude,
            sightings.longitude,
            sightings.positional_accuracy_m,
            sightings.photo_url,
            sightings.photo_license,
            sightings.photo_attribution,
            sightings.source_url,
            sightings.local_observations_365d,
            sightings.last_ingested_at
        FROM {sightings_table} AS sightings
        INNER JOIN {beaches_table} AS beaches
            ON beaches.beach_id = sightings.beach_id
        WHERE sightings.beach_id = %s
          AND COALESCE(
                CONVERT_TIMEZONE(
                    beaches.timezone,
                    sightings.time_observed_at
                )::DATE,
                sightings.observed_on
              ) BETWEEN %s AND %s
        ORDER BY local_observation_date DESC, local_observation_time DESC
        LIMIT 100
        """,
        (beach_id, start_date, end_date),
    )


def show_tide_section(
    database: str,
    intermediate_schema: str,
    beach: pd.Series,
    visit_date: date,
    local_today: date,
    local_now: datetime,
) -> None:
    forecast = visit_date >= local_today
    source_name = "Forecast" if forecast else "Measured"
    st.subheader(f"Tide conditions · {source_name}")
    st.caption(
        f"Times are local to {beach['timezone']}. "
        "Measured levels and predictions are displayed separately."
    )

    tide = load_tide_series(
        database,
        intermediate_schema,
        str(beach["beach_id"]),
        visit_date,
        forecast,
    )
    if tide.empty:
        if forecast:
            st.info(
                "NOAA forecast data is not available for this date yet. "
                "The connector currently refreshes a rolling 7-day forecast."
            )
        else:
            st.info("No measured NOAA water-level data is available for this date.")
        return

    value_column = "water_level_ft"
    lowest = tide.loc[tide[value_column].idxmin()]
    highest = tide.loc[tide[value_column].idxmax()]
    low_time = (
        pd.Timestamp(lowest["local_timestamp"])
        .strftime("%I:%M %p")
        .lstrip("0")
    )
    units = str(tide["units"].dropna().iloc[0]) if tide["units"].notna().any() else "ft"

    first, second, third = st.columns(3)
    first.metric(f"Lowest {source_name.lower()} level", f"{lowest[value_column]:.2f} ft")
    second.metric(f"Time of lowest {source_name.lower()} level", low_time)
    third.metric(
        f"Highest {source_name.lower()} level",
        f"{highest[value_column]:.2f} ft",
    )
    st.caption(
        f"{len(tide):,} NOAA readings · datum {tide['datum'].iloc[0]} · "
        f"source units: {units}"
    )

    chart = tide.set_index("local_timestamp")[[value_column]]
    st.line_chart(chart, y_label="Water level (ft)")
    refresh_times = tide["retrieved_at"].dropna()
    if not refresh_times.empty:
        st.caption(f"Latest source retrieval: {refresh_times.max()}")

    if forecast:
        recommendation_cutoff = (
            local_now.replace(tzinfo=None) if visit_date == local_today else None
        )
        coverage_points = 3 if recommendation_cutoff else 18
        coverage_span = (
            timedelta(hours=2)
            if recommendation_cutoff
            else timedelta(hours=17)
        )
        low_window = build_low_tide_window(
            tide,
            visit_date,
            not_before=recommendation_cutoff,
        )
        if not has_adequate_hourly_forecast_coverage(
            tide,
            minimum_points=coverage_points,
            minimum_span=coverage_span,
            not_before=recommendation_cutoff,
        ):
            st.warning(
                "There is not enough upcoming NOAA forecast coverage to suggest "
                "a low-tide window. Check back after the next forecast sync."
            )
        elif low_window is not None:
            window_text = (
                f"{low_window.starts_at.strftime('%I:%M %p').lstrip('0')}–"
                f"{low_window.ends_at.strftime('%I:%M %p').lstrip('0')}"
            )
            message = (
                f"Best low-tide window to consider: **{window_text} local time**, "
                f"centered on the predicted low at "
                f"{low_window.low_tide_at.strftime('%I:%M %p').lstrip('0')} "
                f"({low_window.low_tide_height_ft:.2f} ft)."
            )
            if visit_date == local_today and local_now.replace(
                tzinfo=None
            ) > low_window.ends_at:
                st.warning(f"{message} This window has passed for today.")
            else:
                st.success(message)
            st.caption(
                "This is a simple tidepool-planning heuristic: lower tides can "
                "expose more intertidal habitat. It is not a safety assessment "
                "or guarantee. Check local access, surf, swell, weather, and "
                "official advisories before visiting."
            )
    elif low_window is not None:
        window_text = (
            f"{low_window.starts_at.strftime('%I:%M %p').lstrip('0')}–"
            f"{low_window.ends_at.strftime('%I:%M %p').lstrip('0')}"
        )
        st.info(
            f"Historical reference only — not a recommendation: the low-water "
            f"window was "
            f"**{window_text} local time**, centered on "
            f"{low_window.low_tide_at.strftime('%I:%M %p').lstrip('0')} "
            f"({low_window.low_tide_height_ft:.2f} ft)."
        )
    st.caption(
        "No suitability percentage is calculated; beach-specific tide "
        "thresholds have not been validated."
    )


def show_species_section(
    database: str, marts_schema: str, beach_id: str
) -> None:
    st.subheader("Species activity")
    period = st.radio(
        "Observation window",
        options=(7, 14, 30),
        format_func=lambda days: f"Last {days} days",
        horizontal=True,
        key="species_period",
    )
    species = load_species(database, marts_schema, beach_id, period)
    if species.empty:
        st.info("No species observations are available for this window.")
        return
    st.caption(
        "Counts are based on public, beach-matched observations. "
        "Observer metrics are distinct observers across their respective windows."
    )
    st.dataframe(
        species[
            [
                "species_name",
                "observation_count",
                "observers_7d",
                "observers_365d",
            ]
        ].rename(
            columns={
                "species_name": "Species",
                "observation_count": f"Observations ({period}d)",
                "observers_7d": "Observers (7d)",
                "observers_365d": "Observers (365d)",
            }
        ),
        hide_index=True,
        width="stretch",
    )
    st.caption(
        f"Metrics last built for local date {species['as_of_date'].max()}. "
        f"Latest ingestion among these species: {species['last_ingested_at'].max()}."
    )


def show_sightings_section(
    database: str,
    marts_schema: str,
    intermediate_schema: str,
    beach: pd.Series,
    local_today: date,
) -> None:
    st.subheader("Locally uncommon recent sightings")
    period = st.selectbox(
        "Sightings lookback",
        options=(7, 14, 30),
        format_func=lambda days: f"Last {days} days",
        key="sighting_period",
    )
    sightings = load_uncommon_sightings(
        database,
        marts_schema,
        intermediate_schema,
        str(beach["beach_id"]),
        local_today - timedelta(days=period - 1),
        local_today,
    )
    st.caption(
        "“Locally uncommon” is a frequency heuristic, not an endangered-species "
        "classification. The map uses only public coordinates from eligible "
        "observations."
    )
    if sightings.empty:
        st.info("No locally uncommon sightings were found for this beach and period.")
        return

    map_data = sightings.dropna(subset=["latitude", "longitude"]).copy()
    if not map_data.empty:
        map_data["tooltip"] = map_data.apply(
            lambda row: (
                f"{escape(str(row['species_name']))} · "
                f"{escape(str(row['local_observation_date']))}"
                + (
                    " · "
                    + escape(
                        pd.Timestamp(row["local_observation_time"]).strftime(
                            "%I:%M %p"
                        ).lstrip("0")
                    )
                    if pd.notna(row["local_observation_time"])
                    else ""
                )
            ),
            axis=1,
        )
        map_layer = pdk.Layer(
            "ScatterplotLayer",
            data=map_data,
            get_position="[longitude, latitude]",
            get_radius=55,
            get_fill_color=[0, 112, 128, 190],
            pickable=True,
            auto_highlight=True,
            id="uncommon_sightings",
        )
        map_view = pdk.ViewState(
            latitude=float(beach["latitude"]),
            longitude=float(beach["longitude"]),
            zoom=12,
            pitch=0,
        )
        map_state = st.pydeck_chart(
            pdk.Deck(
                layers=[map_layer],
                initial_view_state=map_view,
                tooltip={"text": "{tooltip}"},
            ),
            width="stretch",
            on_select="rerun",
            selection_mode="single-object",
            key="rare_sighting_map",
        )
        selected_features = (
            map_state.selection.get("objects", {}).get(
                "uncommon_sightings", []
            )
        )
        if selected_features:
            selected_id = selected_features[0].get("observation_id")
            selected = sightings.loc[
                sightings["observation_id"] == selected_id
            ]
            if not selected.empty:
                sighting = selected.iloc[0]
                st.markdown(f"**Selected sighting: {sighting['species_name']}**")
                st.caption(
                    f"Observed {sighting['local_observation_date']}"
                    + (
                        " · "
                        + pd.Timestamp(
                            sighting["local_observation_time"]
                        ).strftime("%I:%M %p").lstrip("0")
                        if pd.notna(sighting["local_observation_time"])
                        else ""
                    )
                )
                if (
                    pd.notna(sighting["source_url"])
                    and sighting["source_url"]
                ):
                    st.link_button(
                        "Open selected iNaturalist observation",
                        sighting["source_url"],
                    )
    else:
        st.info("These sightings have no mappable public coordinates.")

    st.caption(
        "Photos and observation links are supplied by iNaturalist. "
        "Photo license and attribution are shown where provided."
    )
    for start in range(0, len(sightings), 3):
        columns = st.columns(3)
        for column, (_, sighting) in zip(
            columns, sightings.iloc[start : start + 3].iterrows()
        ):
            with column:
                with st.container(border=True):
                    if pd.notna(sighting["photo_url"]) and sighting["photo_url"]:
                        st.image(sighting["photo_url"], width="stretch")
                    st.markdown(f"**{sighting['species_name']}**")
                    st.caption(
                        f"Observed {sighting['local_observation_date']}"
                        + (
                            " · "
                            + pd.Timestamp(
                                sighting["local_observation_time"]
                            ).strftime("%I:%M %p").lstrip("0")
                            if pd.notna(sighting["local_observation_time"])
                            else ""
                        )
                    )
                    st.caption(
                        f"{int(sighting['local_observations_365d'])} observations "
                        "in the local 365-day baseline"
                    )
                    attribution = (
                        sighting["photo_attribution"]
                        if pd.notna(sighting["photo_attribution"])
                        else "Attribution not supplied"
                    )
                    license_name = (
                        sighting["photo_license"]
                        if pd.notna(sighting["photo_license"])
                        else "License not supplied"
                    )
                    st.caption(f"Photo: {attribution} · License: {license_name}")
                    if (
                        pd.notna(sighting["source_url"])
                        and sighting["source_url"]
                    ):
                        st.link_button(
                            "Open iNaturalist observation",
                            sighting["source_url"],
                            width="stretch",
                        )


def main() -> None:
    st.title("Coastal Explorer")
    st.write(
        "Explore NOAA tide conditions and public iNaturalist observations "
        "near selected beaches."
    )

    try:
        options = connection_options(os.environ)
        database = options["database"]
        marts_schema = os.environ.get(
            "APP_SNOWFLAKE_MARTS_SCHEMA", options["schema"]
        )
        intermediate_schema = os.environ.get(
            "APP_SNOWFLAKE_INTERMEDIATE_SCHEMA", "INTERMEDIATE"
        )
        beaches = load_beaches(database, intermediate_schema)
    except (ValueError, snowflake.connector.Error) as exc:
        st.error(f"Could not load Coastal Explorer data from Snowflake: {exc}")
        st.info(
            "Check the Snowflake settings in your local .env file and confirm "
            "that the app role can read the dbt INTERMEDIATE and MARTS schemas."
        )
        st.stop()

    if beaches.empty:
        st.warning("The dbt beach dimension is empty. Run `dbt build` first.")
        st.stop()

    beach_rows = {
        row["beach_id"]: row
        for row in beaches.to_dict(orient="records")
    }
    labels = {
        row["beach_id"]: (
            f"{row['name']} · {row['city']}, {row['state']}"
        )
        for row in beaches.to_dict(orient="records")
    }
    beach_id = st.sidebar.selectbox(
        "Beach",
        options=list(beach_rows),
        format_func=lambda selected: labels[selected],
    )
    beach = pd.Series(beach_rows[beach_id])
    local_today = local_current_date(str(beach["timezone"]))
    visit_date = st.sidebar.date_input(
        "Visit date",
        value=local_today,
        min_value=local_today - timedelta(days=364),
        max_value=local_today + timedelta(days=7),
        help="Past dates use NOAA measurements; today and upcoming dates use NOAA predictions.",
    )
    st.sidebar.caption(f"Local time zone: {beach['timezone']}")

    st.caption(
        f"Selected: {labels[beach_id]} · {beach['habitat']} · "
        f"NOAA station {beach['noaa_station']}"
    )
    show_tide_section(
        database,
        intermediate_schema,
        beach,
        visit_date,
        local_today,
        datetime.now(ZoneInfo(str(beach["timezone"]))),
    )
    st.divider()
    show_species_section(database, marts_schema, beach_id)
    st.divider()
    show_sightings_section(
        database,
        marts_schema,
        intermediate_schema,
        beach,
        local_today,
    )
    st.caption(
        "Data sources: NOAA Tides & Currents and iNaturalist. "
        "This app is for exploration and trip planning, not a safety rating."
    )


if __name__ == "__main__":
    main()
