import json
import time
import random
import os
from datetime import datetime, timezone, timedelta
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

# Configuration
KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
USER_EVENTS_TOPIC = "user-events"
CONTENT_METADATA_TOPIC = "content-metadata"

# Simulation configuration
REAL_SECONDS_PER_SIMULATED_HOUR = 60  # 1 real sec = 60 sim sec
SIMULATED_SPEEDUP = 3600 / REAL_SECONDS_PER_SIMULATED_HOUR

USERS = [f"user_{i}" for i in range(1, 11)]
CONTENTS = [f"content_{i}" for i in range(1, 21)]
CATEGORIES = ["sci-fi", "comedy", "drama", "documentary", "action"]

def get_producer():
    retries = 10
    while retries > 0:
        try:
            producer = KafkaProducer(
                bootstrap_servers=[KAFKA_BROKER],
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None
            )
            print("Connected to Kafka")
            return producer
        except NoBrokersAvailable:
            print("Kafka not available, retrying...")
            retries -= 1
            time.sleep(5)
    raise Exception("Could not connect to Kafka")

def publish_metadata(producer):
    print("Publishing content metadata...")
    for content_id in CONTENTS:
        metadata = {
            "content_id": content_id,
            "category": random.choice(CATEGORIES),
            "creator_id": f"creator_{random.randint(1, 5)}",
            "publish_timestamp": datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
        }
        producer.send(CONTENT_METADATA_TOPIC, key=content_id, value=metadata)
    producer.flush()
    print("Metadata published.")

def simulate_events(producer):
    print("Starting event simulation...")
    # Base simulation time starts now
    base_real_time = time.time()
    base_sim_time = datetime.now(timezone.utc)
    
    while True:
        current_real_time = time.time()
        elapsed_real_seconds = current_real_time - base_real_time
        current_sim_time = base_sim_time + timedelta(seconds=elapsed_real_seconds * SIMULATED_SPEEDUP)
        
        # Decide if event is late
        is_late = random.random() < 0.05
        
        if is_late:
            late_seconds = random.randint(35, 90)
            event_time = current_sim_time - timedelta(seconds=late_seconds)
        else:
            event_time = current_sim_time
            
        event_type = random.choice(["view", "click", "like", "share"])
        dwell_time = random.randint(1000, 120000) if event_type in ["view", "click"] else 0
        
        event = {
            "user_id": random.choice(USERS),
            "content_id": random.choice(CONTENTS),
            "event_type": event_type,
            "dwell_time_ms": dwell_time,
            "timestamp": event_time.strftime('%Y-%m-%dT%H:%M:%SZ')
        }
        
        # Send without key for round-robin partitioning so no partition is ever fully empty (fixes Flink idle watermark issue)
        producer.send(USER_EVENTS_TOPIC, value=event)
        
        # Sleep a bit to not overwhelm but keep a steady flow (e.g. 10 events per real second)
        time.sleep(0.1)

if __name__ == "__main__":
    producer = get_producer()
    publish_metadata(producer)
    simulate_events(producer)
