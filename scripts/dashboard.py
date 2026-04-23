"""
Streamlit Real-Time Air Quality Dashboard
Reads output/processed_data.csv and auto-refreshes every 5 seconds.
Run with:  streamlit run scripts/dashboard.py
"""

import os
import time
import pandas as pd
import streamlit as st
import plotly.express as px
import plotly.graph_objects as go

# ---------------------------------------------------------------------------
# Page config
# ---------------------------------------------------------------------------
st.set_page_config(
    page_title="Air Quality Monitor",
    page_icon="🌿",
    layout="wide",
    initial_sidebar_state="expanded",
)

CSV_PATH = "output/processed_data.csv"
REFRESH_INTERVAL = 5  # seconds


# ---------------------------------------------------------------------------
# Helper functions
# ---------------------------------------------------------------------------

def load_data() -> pd.DataFrame | None:
    if not os.path.exists(CSV_PATH):
        return None
    try:
        df = pd.read_csv(CSV_PATH)
        if df.empty:
            return None
        df.columns = [c.strip() for c in df.columns]
        df["processed_at"] = pd.to_datetime(df["processed_at"], errors="coerce")
        for col in ["avg_pm25", "max_pm25", "avg_pm10",
                    "avg_temperature", "avg_humidity", "avg_co", "avg_no2"]:
            df[col] = pd.to_numeric(df[col], errors="coerce")
        return df.dropna(subset=["avg_pm25"])
    except Exception:
        return None


def aqi_color(pm25: float) -> str:
    if pm25 <= 12:
        return "#00e400"   # Good
    if pm25 <= 35.4:
        return "#ffff00"   # Moderate
    if pm25 <= 55.4:
        return "#ff7e00"   # Unhealthy for Sensitive
    if pm25 <= 150.4:
        return "#ff0000"   # Unhealthy
    return "#7e0023"       # Hazardous


def pm25_to_aqi_label(pm25: float) -> str:
    if pm25 <= 12:
        return "Good"
    if pm25 <= 35.4:
        return "Moderate"
    if pm25 <= 55.4:
        return "Unhealthy (Sensitive)"
    if pm25 <= 150.4:
        return "Unhealthy"
    return "Hazardous"


# ---------------------------------------------------------------------------
# Sidebar
# ---------------------------------------------------------------------------
with st.sidebar:
    st.title("🌿 Air Quality Monitor")
    st.markdown("**Real-Time Kafka + Spark Pipeline**")
    st.divider()
    st.markdown(f"**Data source:** `{CSV_PATH}`")
    st.markdown(f"**Auto-refresh:** every {REFRESH_INTERVAL} s")
    st.divider()
    st.markdown("### AQI Legend")
    for label, color in [
        ("Good (≤12)",               "#00e400"),
        ("Moderate (≤35.4)",         "#ffff00"),
        ("Unhealthy Sensitive (≤55)", "#ff7e00"),
        ("Unhealthy (≤150)",          "#ff0000"),
        ("Hazardous (>150)",          "#7e0023"),
    ]:
        st.markdown(
            f'<span style="background:{color};padding:2px 8px;border-radius:4px;'
            f'color:black;font-size:12px">{label}</span>',
            unsafe_allow_html=True,
        )


# ---------------------------------------------------------------------------
# Main dashboard — auto-refresh loop
# ---------------------------------------------------------------------------
placeholder = st.empty()

while True:
    df = load_data()

    with placeholder.container():
        st.title("🌫️ Real-Time Air Quality Monitoring System")
        st.caption(f"Last refreshed: {time.strftime('%Y-%m-%d %H:%M:%S')}")

        if df is None:
            st.warning(
                "⏳ Waiting for data…  \n"
                "Make sure `start_project.bat` is running and Spark has processed "
                "at least one micro-batch."
            )
            time.sleep(REFRESH_INTERVAL)
            continue

        # ------------------------------------------------------------------
        # Latest snapshot per sensor
        # ------------------------------------------------------------------
        latest = df.sort_values("processed_at").groupby("sensor_id").last().reset_index()

        # ------------------------------------------------------------------
        # KPI row
        # ------------------------------------------------------------------
        col1, col2, col3, col4 = st.columns(4)

        overall_avg_pm25 = latest["avg_pm25"].mean()
        overall_max_pm25 = latest["max_pm25"].max()
        hazardous_count  = (latest["status"] == "Hazardous").sum()
        avg_temp         = latest["avg_temperature"].mean()

        col1.metric(
            "🌡️ Avg PM2.5 (all sensors)",
            f"{overall_avg_pm25:.1f} µg/m³",
            help="Mean PM2.5 across all active sensors",
        )
        col2.metric(
            "📈 Peak PM2.5",
            f"{overall_max_pm25:.1f} µg/m³",
            help="Highest PM2.5 recorded in latest batch",
        )
        col3.metric(
            "⚠️ Hazardous Sensors",
            f"{hazardous_count} / {len(latest)}",
            help="Sensors with avg PM2.5 > 100 µg/m³",
        )
        col4.metric(
            "🌡️ Avg Temperature",
            f"{avg_temp:.1f} °C",
        )

        st.divider()

        # ------------------------------------------------------------------
        # Sensor status cards
        # ------------------------------------------------------------------
        st.subheader("📍 Sensor Status")
        cols = st.columns(min(len(latest), 3))
        for i, (_, row) in enumerate(latest.iterrows()):
            c = cols[i % 3]
            color = aqi_color(row["avg_pm25"])
            label = pm25_to_aqi_label(row["avg_pm25"])
            icon  = "⚠️" if row["status"] == "Hazardous" else "✅"
            c.markdown(
                f"""
                <div style="background:{color}22;border-left:5px solid {color};
                            padding:10px;border-radius:6px;margin-bottom:8px">
                  <b>{icon} {row['sensor_id']}</b><br>
                  📍 {row['location']}<br>
                  PM2.5: <b>{row['avg_pm25']:.1f}</b> µg/m³<br>
                  PM10:  <b>{row['avg_pm10']:.1f}</b> µg/m³<br>
                  AQI:   <b>{label}</b>
                </div>
                """,
                unsafe_allow_html=True,
            )

        st.divider()

        # ------------------------------------------------------------------
        # Charts row 1
        # ------------------------------------------------------------------
        c_left, c_right = st.columns(2)

        with c_left:
            st.subheader("📊 PM2.5 by Location")
            fig_bar = px.bar(
                latest.sort_values("avg_pm25", ascending=False),
                x="location",
                y="avg_pm25",
                color="avg_pm25",
                color_continuous_scale="RdYlGn_r",
                labels={"avg_pm25": "Avg PM2.5 (µg/m³)", "location": "Location"},
                text_auto=".1f",
            )
            fig_bar.add_hline(y=100, line_dash="dash", line_color="red",
                              annotation_text="Hazardous threshold (100)")
            fig_bar.update_layout(showlegend=False, height=350)
            st.plotly_chart(fig_bar, use_container_width=True)

        with c_right:
            st.subheader("🌡️ Temperature vs Humidity")
            fig_scatter = px.scatter(
                latest,
                x="avg_temperature",
                y="avg_humidity",
                color="avg_pm25",
                size="avg_pm25",
                hover_name="location",
                color_continuous_scale="YlOrRd",
                labels={
                    "avg_temperature": "Temperature (°C)",
                    "avg_humidity":    "Humidity (%)",
                    "avg_pm25":        "PM2.5",
                },
                text="sensor_id",
            )
            fig_scatter.update_layout(height=350)
            st.plotly_chart(fig_scatter, use_container_width=True)

        # ------------------------------------------------------------------
        # Charts row 2 — time-series (use all historical data)
        # ------------------------------------------------------------------
        st.subheader("📈 PM2.5 Trend Over Time")
        if len(df) > 1:
            fig_line = px.line(
                df.sort_values("processed_at"),
                x="processed_at",
                y="avg_pm25",
                color="sensor_id",
                labels={"processed_at": "Time", "avg_pm25": "Avg PM2.5 (µg/m³)"},
                markers=True,
            )
            fig_line.add_hline(y=100, line_dash="dot", line_color="red",
                               annotation_text="Hazardous (100)")
            fig_line.update_layout(height=350)
            st.plotly_chart(fig_line, use_container_width=True)
        else:
            st.info("Collecting more data points for the trend chart…")

        # ------------------------------------------------------------------
        # Pollutants radar
        # ------------------------------------------------------------------
        st.subheader("🕸️ Average Pollutant Levels (all sensors)")
        categories = ["avg_pm25", "avg_pm10", "avg_co", "avg_no2"]
        display    = ["PM2.5", "PM10", "CO (×10)", "NO2 (÷10)"]
        scaled = [
            latest["avg_pm25"].mean(),
            latest["avg_pm10"].mean(),
            latest["avg_co"].mean() * 10,
            latest["avg_no2"].mean() / 10,
        ]
        fig_radar = go.Figure(
            go.Scatterpolar(
                r=scaled + [scaled[0]],
                theta=display + [display[0]],
                fill="toself",
                fillcolor="rgba(255,100,0,0.2)",
                line_color="orange",
            )
        )
        fig_radar.update_layout(
            polar=dict(radialaxis=dict(visible=True)),
            showlegend=False,
            height=380,
        )
        st.plotly_chart(fig_radar, use_container_width=True)

        # ------------------------------------------------------------------
        # Raw data table
        # ------------------------------------------------------------------
        st.subheader("📋 Processed Data (latest 50 records)")
        display_cols = [
            "sensor_id", "location", "avg_pm25", "max_pm25",
            "avg_temperature", "avg_humidity", "status", "processed_at",
        ]
        st.dataframe(
            df[display_cols].tail(50).sort_values("processed_at", ascending=False),
            use_container_width=True,
        )

        # ------------------------------------------------------------------
        # Footer
        # ------------------------------------------------------------------
        st.divider()
        st.markdown(
            "<center>Real-Time Air Quality Monitoring System | "
            "Apache Kafka + Spark Streaming + Streamlit</center>",
            unsafe_allow_html=True,
        )

    time.sleep(REFRESH_INTERVAL)
