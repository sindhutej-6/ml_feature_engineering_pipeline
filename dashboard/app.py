import os
import json
import threading
import time
import requests
from datetime import datetime
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
from kafka import KafkaConsumer

app = FastAPI()
templates = Jinja2Templates(directory="templates")

KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

# Global state
state = {
    "features": {}, # entity_id -> {feature_name: value}
    "max_event_time": None,
    "last_update_time": {} # feature_name -> timestamp
}

def consume_feature_store():
    while True:
        try:
            consumer = KafkaConsumer(
                'feature-store',
                bootstrap_servers=[KAFKA_BROKER],
                value_deserializer=lambda m: json.loads(m.decode('utf-8')) if m else None,
                key_deserializer=lambda m: m.decode('utf-8') if m else None,
                auto_offset_reset='earliest',
                enable_auto_commit=True,
                group_id='dashboard_group'
            )
            print("Connected feature-store consumer")
            for message in consumer:
                val = message.value
                if val:
                    entity_id = val.get("entity_id")
                    feature_name = val.get("feature_name")
                    if entity_id not in state["features"]:
                        state["features"][entity_id] = {}
                    state["features"][entity_id][feature_name] = val.get("feature_value")
                    state["last_update_time"][feature_name] = time.time()
        except Exception as e:
            print(f"Feature store consumer error: {e}")
            time.sleep(5)

def consume_user_events():
    while True:
        try:
            consumer = KafkaConsumer(
                'user-events',
                bootstrap_servers=[KAFKA_BROKER],
                value_deserializer=lambda m: json.loads(m.decode('utf-8')) if m else None,
                auto_offset_reset='latest',
                enable_auto_commit=True,
                group_id='dashboard_events_group'
            )
            print("Connected user-events consumer")
            for message in consumer:
                val = message.value
                if val and "timestamp" in val:
                    try:
                        ts = datetime.strptime(val["timestamp"], '%Y-%m-%dT%H:%M:%SZ').timestamp()
                        if state["max_event_time"] is None or ts > state["max_event_time"]:
                            state["max_event_time"] = ts
                    except Exception:
                        pass
        except Exception as e:
            print(f"User events consumer error: {e}")
            time.sleep(5)

def start_background_threads():
    threading.Thread(target=consume_feature_store, daemon=True).start()
    threading.Thread(target=consume_user_events, daemon=True).start()

@app.on_event("startup")
async def startup_event():
    start_background_threads()

@app.get("/health")
def health():
    return {"status": "ok"}

def get_flink_metrics():
    metrics = {
        "late_events_dropped": 0,
        "watermark": 0
    }
    try:
        jobs = requests.get("http://jobmanager:8081/jobs", timeout=2).json()
        if not jobs.get('jobs'): return metrics
        job_id = next((j['id'] for j in jobs['jobs'] if j['status'] == 'RUNNING'), None)
        if not job_id: return metrics
        
        vertices = requests.get(f"http://jobmanager:8081/jobs/{job_id}", timeout=2).json()['vertices']
        for v in vertices:
            vid = v['id']
            m_list = requests.get(f"http://jobmanager:8081/jobs/{job_id}/vertices/{vid}/metrics", timeout=2).json()
            m_names = [m['id'] for m in m_list]
            
            if "numLateRecordsDropped" in m_names:
                val = requests.get(f"http://jobmanager:8081/jobs/{job_id}/vertices/{vid}/metrics?get=numLateRecordsDropped", timeout=2).json()
                if val: metrics["late_events_dropped"] += int(val[0]['value'])
                
            watermark_keys = [m for m in m_names if "Watermark" in m]
            if watermark_keys:
                query = ",".join(watermark_keys)
                vals = requests.get(f"http://jobmanager:8081/jobs/{job_id}/vertices/{vid}/metrics?get={query}", timeout=2).json()
                for v_metric in vals:
                    w = int(v_metric['value'])
                    if w > metrics["watermark"] and w > 0:
                        metrics["watermark"] = w
    except Exception as e:
        pass
    return metrics

@app.get("/api/state")
def get_state(entity_id: str = ""):
    flink_metrics = get_flink_metrics()
    
    freshness = {}
    now = time.time()
    for fname, ts in state["last_update_time"].items():
        freshness[fname] = round(now - ts, 2)
        
    watermark_lag = 0
    if state["max_event_time"] and flink_metrics["watermark"] > 0:
        watermark_sec = flink_metrics["watermark"] / 1000.0
        lag = state["max_event_time"] - watermark_sec
        watermark_lag = round(max(0, lag), 2)

    return {
        "features": state["features"].get(entity_id, {}) if entity_id else {},
        "metrics": {
            "freshness_seconds": freshness,
            "late_events_dropped": flink_metrics["late_events_dropped"],
            "watermark_lag_seconds": watermark_lag,
            "max_event_time": state["max_event_time"],
            "watermark_ms": flink_metrics["watermark"]
        }
    }

@app.get("/", response_class=HTMLResponse)
def index(request: Request):
    return templates.TemplateResponse("index.html", {"request": request})
