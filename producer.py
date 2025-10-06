# producer.py
import json
import time
import uuid
import random
from datetime import datetime
from kafka import KafkaProducer

from config import KAFKA_BROKER, KAFKA_TOPIC

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    linger_ms=10
)

def simulate_event(reactor_id):
    now = datetime.utcnow()
    lot_id = f"LOT-{reactor_id}-{now.strftime('%Y%m%d')}"
    event = {
        "timestamp": now.isoformat() + "Z",
        "reactor_id": reactor_id,
        "lot_id": lot_id,
        "temperature": round(random.uniform(19.0, 28.0) + random.choice([0,0,0.5, -0.5]), 3),
        "pH": round(random.uniform(6.7, 7.6), 3),
        "pressure": round(random.uniform(1.0, 2.5), 3),  # bar ou autre unité
        "rendement": round(random.uniform(0.7, 0.99), 3),  # fraction rendement 0..1
        "volume": round(random.uniform(50.0, 200.0), 3),  # litres
        "contamination": round(random.uniform(0.0, 0.08), 4), # fraction 0..1
        "produced_units": random.randint(1, 20),
        "status": "running"
    }
    return event

if __name__ == "__main__":
    reactors = ["R1", "R2", "R3"]
    interval_seconds = 5  # fréquence d'envoi (ajuste selon besoin)
    print(f"Starting producer -> broker {KAFKA_BROKER}, topic {KAFKA_TOPIC}")
    try:
        while True:
            for r in reactors:
                ev = simulate_event(r)
                producer.send(KAFKA_TOPIC, value=ev)
                print(f"Sent: {ev['lot_id']} reactor={r} temp={ev['temperature']} pH={ev['pH']} cont={ev['contamination']}")
            producer.flush()
            time.sleep(interval_seconds)
    except KeyboardInterrupt:
        print("Stopping producer")
        producer.close()