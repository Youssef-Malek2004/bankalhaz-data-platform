# To run -> docker compose exec python-app python src/producer.py

import os
import time
import json
import pandas as pd
from kafka import KafkaProducer
from pathlib import Path

PROJECT_ROOT = Path(os.environ.get("PROJECT_ROOT", Path(__file__).resolve().parents[1])).resolve()
DATA_FINAL = Path(os.environ.get("DATA_FINAL", PROJECT_ROOT / "data" / "final")).resolve()

TOPIC_NAME = "stock_trades"

def main():
    df = pd.read_csv(DATA_FINAL / "stream.csv")

    producer = KafkaProducer(
        bootstrap_servers=["kafka:9092"],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    print("Sending stream records...")

    for _, row in df.iterrows():
        producer.send(TOPIC_NAME, row.to_dict())
        time.sleep(0.3)

    # EOS
    producer.send(TOPIC_NAME, {"EOS": True})
    producer.flush()

    print("EOS sent. Producer finished.")

if __name__ == "__main__":
    main()
