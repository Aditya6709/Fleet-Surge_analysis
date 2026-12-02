
import json
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer

zones = ["CP_DELHI", "SAKET", "NOIDA_18", "GURUGRAM_CYBER"]

producer = KafkaProducer(
    bootstrap_servers=[
        "kafka-1:19092",
        "kafka-2:19092"
    ],
    value_serializer=lambda event: json.dumps(event).encode("utf-8")
)

spike_zone = None
spike_until = 0

while True:
    now = time.time()

    # Every 25 seconds, randomly create a demand spike
    if now > spike_until:
        spike_zone = random.choice(zones) if random.random() < 0.35 else None
        spike_until = now + 25

    # Generate 15 events per second
    for _ in range(500):
        zone = random.choice(zones)

        # More ride requests in the spike zone
        if zone == spike_zone:
            event_type = random.choices(
                ["REQUEST", "PING"], weights=[75, 25]
            )[0]
        else:
            event_type = random.choices(
                ["REQUEST", "PING"], weights=[35, 65]
            )[0]

        event = {
            "zone_id": zone,
            "driver_id": f"DRV_{random.randint(1, 80):03d}",
            "event_type": event_type,
            "event_time": datetime.now(timezone.utc).strftime(
                "%Y-%m-%d %H:%M:%S"
            )
        }

        producer.send("fleet.events", value=event)

    producer.flush()
    print(f"Sent 15 events | Spike zone: {spike_zone}")
    time.sleep(1)
