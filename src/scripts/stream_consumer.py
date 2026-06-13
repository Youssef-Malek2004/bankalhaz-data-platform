import os
import json
import pandas as pd
from pathlib import Path
from kafka import KafkaConsumer

PROJECT_ROOT = Path(os.environ.get("PROJECT_ROOT", Path(__file__).resolve().parents[1])).resolve()
DATA_FINAL = Path(os.environ.get("DATA_FINAL", PROJECT_ROOT / "data" / "final")).resolve()

TOPIC_NAME = "stock_trades"

def load_lookup_table():
    path = DATA_FINAL / "encoding_lookup.csv"
    lookup = pd.read_csv(path)
    print(f"✓ Loaded lookup table from {path}")
    return lookup

def encode_row_using_lookup(row_dict: dict, lookup_df: pd.DataFrame, final_cols: list[str]):
    row = pd.Series(row_dict)
    encoded = {}

    for _, r in lookup_df.iterrows():
        col = r["Column Name"]
        original = str(r["Original Value"])
        encoded_col = str(r["Encoded Value"])

        if encoded_col.isdigit():
            col_encoded_name = f"{col}_encoded"
            if col in row:
                encoded_value = int(encoded_col) if str(row[col]) == original else None
                if encoded_value is not None:
                    encoded[col_encoded_name] = encoded_value
        else:
            if col in row:
                encoded[encoded_col] = 1 if str(row[col]) == original else 0

    for k, v in row.items():
        if k not in encoded:
            encoded[k] = v

    df_row = pd.DataFrame([encoded])
    df_row = df_row.reindex(columns=final_cols, fill_value=0)
    return df_row

def consume_and_build_full(run_id: str, **_):
    if not run_id:
        raise RuntimeError("RUN_ID env var is required for the consumer to match messages correctly.")

    base_path = DATA_FINAL / "final_95_encoded.csv"
    df_full = pd.read_csv(base_path)
    final_cols = df_full.columns.tolist()
    print(f"✓ Loaded base encoded with {len(df_full)} rows")
    print(f"RUN_ID = {run_id}")

    lookup_df = load_lookup_table()

    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=["kafka:9092"],
        auto_offset_reset="earliest",
        enable_auto_commit=False,   # important: we control when we commit
        group_id=f"stocks_consumer_group_{run_id}",  # unique per run so retries are safe
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    print("📥 Consumer started, waiting for messages...")

    appended = 0

    try:
        for msg in consumer:
            data = msg.value

            # Ignore messages from other runs
            if not isinstance(data, dict) or data.get("_run_id") != run_id:
                continue

            # Stop only on EOS of *this* run
            if data.get("EOS") is True:
                print(f"EOS Received for run_id={run_id} — stopping consumer.")
                break

            # Remove internal tag before encoding
            data.pop("_run_id", None)

            df_row = encode_row_using_lookup(data, lookup_df, final_cols)
            df_full = pd.concat([df_full, df_row], ignore_index=True)
            appended += 1

            if appended % 50 == 0:
                print(f"✓ Appended {appended} rows so far... total={len(df_full)}")

        # commit offsets only after successful completion
        consumer.commit()

    finally:
        consumer.close()

    output_path = DATA_FINAL / "FINAL_STOCKS.csv"
    df_full.to_csv(output_path, index=False)
    print(f"✅ Appended {appended} rows for run_id={run_id}")
    print(f"✅ Saved FINAL_STOCKS.csv to {output_path}")
