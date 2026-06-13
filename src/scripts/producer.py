import os
import time
import json
import pandas as pd
from kafka import KafkaProducer
from pathlib import Path
import uuid

PROJECT_ROOT = Path(os.environ.get("PROJECT_ROOT", Path(__file__).resolve().parents[1])).resolve()
DATA_FINAL = Path(os.environ.get("DATA_FINAL", PROJECT_ROOT / "data" / "final")).resolve()

TOPIC_NAME = "stock_trades"

def main():
    df = pd.read_csv(DATA_FINAL / "stream.csv")

    # Use Airflow run_id if provided, else generate one
    run_id = os.getenv("RUN_ID") or str(uuid.uuid4())
    print(f"RUN_ID = {run_id}")

    producer = KafkaProducer(
        bootstrap_servers=["kafka:9092"],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
    )

    print("Sending stream records...")

    for _, row in df.iterrows():
        msg = row.to_dict()
        msg["_run_id"] = run_id
        producer.send(TOPIC_NAME, msg)
        time.sleep(0.3)

    # EOS tagged with same run_id
    producer.send(TOPIC_NAME, {"EOS": True, "_run_id": run_id})
    producer.flush()
    producer.close()

    print("EOS sent. Producer finished.")

if __name__ == "__main__":
    main()
