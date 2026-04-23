# Real-Time Air Quality Monitoring System
### Apache Kafka + Spark Streaming + Streamlit

---

## Project Overview

This project simulates a real-time air quality monitoring pipeline.  
Six virtual sensors continuously produce readings that flow through Kafka, get analysed by Spark, and are visualised on a live Streamlit dashboard.

```
[Sensor Simulator] → Kafka Topic → Spark Structured Streaming → CSV → Streamlit Dashboard
```

### Technologies Used
| Component | Technology |
|-----------|-----------|
| Data streaming | Apache Kafka 3.x |
| Stream processing | PySpark 3.5 Structured Streaming |
| Dashboard | Streamlit + Plotly |
| Language | Python 3.9+ |

---

## Project Structure

```
air-quality-kafka-project/
│
├── scripts/
│   ├── producer.py          ← Kafka producer (sensor simulator)
│   ├── spark_streaming.py   ← PySpark streaming job
│   └── dashboard.py         ← Streamlit real-time dashboard
│
├── data/                    ← (reserved for raw data files)
├── logs/                    ← producer.log, spark_streaming.log
├── output/
│   └── processed_data.csv   ← written by Spark, read by dashboard
│
├── setup_check.bat          ← verifies environment
├── start_kafka.bat          ← starts Zookeeper + Kafka + creates topic
├── start_project.bat        ← starts all three pipeline components
│
├── requirements.txt
└── README.md
```

---

## Step 1 — Install Prerequisites

### Java 11 (required by Kafka and Spark)
1. Download from https://adoptium.net/ (Temurin JDK 11)
2. Run the installer
3. Set `JAVA_HOME`:
   - Open **Start → Edit the system environment variables**
   - Under **System variables** → New:
     - Variable name: `JAVA_HOME`
     - Variable value: `C:\Program Files\Eclipse Adoptium\jdk-11.x.x`
   - Find `Path` → Edit → New → `%JAVA_HOME%\bin`
4. Verify: open a new terminal and run `java -version`

### Python packages
```bash
pip install -r requirements.txt
```

---

## Step 2 — Place Kafka

### Where to put Kafka

> **Recommended location:**  `C:\kafka`

1. Download the **binary release** from https://kafka.apache.org/downloads  
   (e.g. `kafka_2.12-3.7.0.tgz`)
2. Extract the archive (use 7-Zip or similar)
3. Rename/move the extracted folder so the final path is:

```
C:\kafka\
  bin\
    windows\
      kafka-server-start.bat   ← this file must exist
      zookeeper-server-start.bat
  config\
    server.properties
    zookeeper.properties
```

### Using a different Kafka path?

Open **both** `setup_check.bat` and `start_kafka.bat` in VS Code and change:
```bat
set KAFKA_HOME=C:\kafka
```
to your actual path, for example:
```bat
set KAFKA_HOME=C:\tools\kafka_2.12-3.7.0
```

### Verify Kafka is installed correctly
```bat
C:\kafka\bin\windows\kafka-server-start.bat --version
```
Should print a version number without errors.

---

## Step 3 — Open Project in VS Code

1. Open VS Code
2. **File → Open Folder** → select the `air-quality-kafka-project` folder
3. Open the integrated terminal: **Terminal → New Terminal** (`Ctrl+` ` `)

---

## Step 4 — Run the Project

### 4a. Check environment
Double-click or run in terminal:
```
setup_check.bat
```
All 5 checks must pass before continuing.

---

### 4b. Start Kafka
```
start_kafka.bat
```
This will:
- Open a **Zookeeper** window (wait ~10 seconds)
- Open a **Kafka Broker** window (wait ~15 seconds)
- Create the topic `air_quality_data`

**Leave both windows open.**

---

### 4c. Start the full pipeline
```
start_project.bat
```
This will open **three new windows**:

| Window | What it does |
|--------|-------------|
| Air Quality Producer | Sends sensor readings every 2 s |
| Spark Streaming | Processes data in 10-second batches |
| Air Quality Dashboard | Serves the Streamlit UI |

The dashboard will automatically open in your browser at:
```
http://localhost:8501
```

---

## Dashboard Features

| Panel | Description |
|-------|-------------|
| KPI cards | Live avg PM2.5, peak PM2.5, hazardous sensor count, avg temperature |
| Sensor status cards | Per-sensor PM2.5, PM10, AQI label, colour-coded by severity |
| Bar chart | PM2.5 by location with hazardous threshold line |
| Scatter plot | Temperature vs Humidity, bubble size = PM2.5 |
| Line chart | PM2.5 trend over time per sensor |
| Radar chart | Relative pollutant levels (PM2.5, PM10, CO, NO2) |
| Data table | Latest 50 processed records |

---

## Data Schema

Each sensor record:

| Field | Type | Example |
|-------|------|---------|
| sensor_id | string | SENSOR_001 |
| location | string | Downtown |
| pm25 | float | 34.5 |
| pm10 | float | 58.2 |
| co | float | 1.23 |
| no2 | float | 45.6 |
| temperature | float | 28.3 |
| humidity | float | 65.0 |
| timestamp | string (ISO) | 2024-01-15T10:30:00 |

### Hazard Classification
| PM2.5 value | Status |
|-------------|--------|
| ≤ 12 | Good |
| 13 – 35.4 | Moderate |
| 35.5 – 55.4 | Unhealthy for Sensitive Groups |
| 55.5 – 150.4 | Unhealthy |
| > 100 (our threshold) | **Hazardous** |

---

## Stopping the Project

1. Close the **Air Quality Producer** window
2. Close the **Spark Streaming** window (`Ctrl+C` then close)
3. Close the **Dashboard** window (`Ctrl+C` then close)
4. Close **Kafka Broker** window
5. Close **Zookeeper** window

---

## Troubleshooting

### "Kafka not found" in setup_check.bat
- Make sure Kafka is at `C:\kafka`
- Or edit `KAFKA_HOME` in both batch files

### "NoBrokersAvailable" in Producer
- Kafka broker is not running — re-run `start_kafka.bat`
- Wait the full 15 seconds for broker to initialise

### Dashboard shows "Waiting for data…"
- Spark takes 30–60 seconds on first run to download the Kafka connector JAR
- Check the Spark window for errors
- Make sure Kafka producer window shows records being sent

### Spark fails with Java error
- Confirm `JAVA_HOME` is set correctly
- Run `java -version` in a fresh terminal

### Port 9092 / 2181 / 8501 already in use
- Another process is using that port
- Open Task Manager → find and end `java.exe` or `python.exe` processes

### "WinError 2" or winutils error in Spark
- Download `winutils.exe` for Hadoop from:
  https://github.com/steveloughran/winutils
- Place it at `C:\hadoop\bin\winutils.exe`
- The script already sets `HADOOP_HOME=C:\hadoop`

---

## Architecture Diagram

```
┌─────────────────────────────────────────────────────────────┐
│                   Air Quality Pipeline                       │
│                                                             │
│  ┌──────────────┐    ┌─────────────┐    ┌──────────────┐   │
│  │   Producer   │───▶│    Kafka    │───▶│    Spark     │   │
│  │  (6 sensors) │    │   Broker   │    │  Streaming   │   │
│  │  every 2 s   │    │ port 9092  │    │  10-s batch  │   │
│  └──────────────┘    └─────────────┘    └──────┬───────┘   │
│                                                │            │
│                                    output/processed_data.csv │
│                                                │            │
│                                         ┌──────▼───────┐   │
│                                         │  Streamlit   │   │
│                                         │  Dashboard   │   │
│                                         │ :8501        │   │
│                                         └──────────────┘   │
└─────────────────────────────────────────────────────────────┘
```
