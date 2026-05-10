import json
import time
import random
from datetime import datetime
from kafka import KafkaProducer

# ── Configuration ──────────────────────────────────────────────
KAFKA_BROKER = "localhost:9092"   # change to "kafka:9092" when running inside Docker
TOPIC        = "traffic-sensors"
INTERVAL_SEC = 1                  # emit every second

JUNCTIONS = [
    {"sensor_id": "SENSOR_001", "junction_name": "Galle Face Junction"},
    {"sensor_id": "SENSOR_002", "junction_name": "Maradana Junction"},
    {"sensor_id": "SENSOR_003", "junction_name": "Borella Junction"},
    {"sensor_id": "SENSOR_004", "junction_name": "Rajagiriya Junction"},
]

def generate_reading(sensor: dict, force_critical: bool = False) -> dict:
    if force_critical:
        avg_speed     = round(random.uniform(2.0, 9.9), 2)   # below 10 km/h
        vehicle_count = random.randint(80, 120)
    else:
        avg_speed     = round(random.uniform(15.0, 80.0), 2)
        vehicle_count = random.randint(5, 60)

    return {
        "sensor_id":     sensor["sensor_id"],
        "junction_name": sensor["junction_name"],
        "timestamp":     datetime.utcnow().isoformat() + "Z",
        "vehicle_count": vehicle_count,
        "avg_speed":     avg_speed,
    }

def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    print(f"[Producer] Connected to Kafka at {KAFKA_BROKER}")
    print(f"[Producer] Publishing to topic: {TOPIC}\n")

    tick = 0
    while True:
        for sensor in JUNCTIONS:
            # Inject critical traffic ~10% of the time for realism
            force_critical = (random.random() < 0.10)
            reading = generate_reading(sensor, force_critical)

            producer.send(TOPIC, value=reading)

            flag = " !! CRITICAL" if reading["avg_speed"] < 10 else ""
            print(
                f"[{reading['timestamp']}] {sensor['junction_name']} | "
                f"Vehicles: {reading['vehicle_count']:>3} | "
                f"Speed: {reading['avg_speed']:>5} km/h{flag}"
            )

        producer.flush()
        tick += 1
        time.sleep(INTERVAL_SEC)

if __name__ == "__main__":
    main()
