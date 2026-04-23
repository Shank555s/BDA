"""
Kafka Producer — simulates real-time air quality sensor data.
Sends one JSON record every 2 seconds to topic: air_quality_data
"""

import io
import sys
import json
import time
import random
import logging
from datetime import datetime, timezone
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [PRODUCER] %(message)s",
    handlers=[
        logging.StreamHandler(io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")),
        logging.FileHandler("logs/producer.log", mode="a", encoding="utf-8"),
    ],
)
log = logging.getLogger(__name__)

KAFKA_BROKER = "localhost:9092"
TOPIC = "air_quality_data"

LOCATIONS = [
    "Downtown",
    "Industrial Zone",
    "Residential Area",
    "Airport",
    "City Park",
    "Highway Junction",
]

SENSOR_IDS = [f"SENSOR_{i:03d}" for i in range(1, 7)]


def generate_reading(sensor_id: str, location: str) -> dict:
    """Return a simulated sensor reading with realistic value ranges."""
    # Occasionally spike PM2.5 to simulate a pollution event
    pollution_event = random.random() < 0.10

    pm25 = random.uniform(120, 250) if pollution_event else random.uniform(5, 95)
    pm10 = pm25 * random.uniform(1.2, 1.8)

    return {
        "sensor_id": sensor_id,
        "location": location,
        "pm25": round(pm25, 2),
        "pm10": round(pm10, 2),
        "co": round(random.uniform(0.1, 9.0), 3),
        "no2": round(random.uniform(10, 200), 2),
        "temperature": round(random.uniform(15, 42), 1),
        "humidity": round(random.uniform(20, 95), 1),
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def create_producer(retries: int = 5) -> KafkaProducer:
    """Connect to Kafka, retrying on failure."""
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                retries=3,
                # Allow broker to auto-create the topic on first message
                api_version_auto_timeout_ms=10000,
            )
            log.info("Connected to Kafka broker at %s", KAFKA_BROKER)
            return producer
        except NoBrokersAvailable:
            log.warning(
                "Broker not available (attempt %d/%d). Retrying in 5 s…",
                attempt,
                retries,
            )
            time.sleep(5)
    raise RuntimeError(
        "Could not connect to Kafka. Make sure start_kafka.bat is running."
    )


def main():
    producer = create_producer()
    log.info("Starting air quality data stream → topic: %s", TOPIC)

    sent = 0
    try:
        while True:
            idx = sent % len(SENSOR_IDS)
            sensor_id = SENSOR_IDS[idx]
            location = LOCATIONS[idx]

            record = generate_reading(sensor_id, location)
            producer.send(TOPIC, value=record)

            status = "HAZARDOUS ⚠" if record["pm25"] > 100 else "Safe ✓"
            log.info(
                "[%s] %s | PM2.5=%.1f | %s",
                sensor_id,
                location,
                record["pm25"],
                status,
            )

            sent += 1
            time.sleep(2)

    except KeyboardInterrupt:
        log.info("Producer stopped. Total records sent: %d", sent)
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
