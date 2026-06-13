import os
import pandas as pd
from pathlib import Path

PROJECT_ROOT = Path(os.environ.get("PROJECT_ROOT", Path(__file__).resolve().parents[1])).resolve()
DATA_FINAL = Path(os.environ.get("DATA_FINAL", PROJECT_ROOT / "data" / "final")).resolve()


def prepare_stream_and_historical(random_state: int = 42):
    """
    1) Load final.csv (integrated data)
    2) Take a random 5% -> stream.csv
    3) Keep remaining 95% as base -> final_95.csv
    4) Compute monthly avg stock price per stock_ticker -> stock_price_monthly_avg.csv
    """
    final_path = DATA_FINAL / "final.csv"
    df = pd.read_csv(final_path)

    # 1. Take 5% random
    df_stream = df.sample(frac=0.05, random_state=random_state)
    df_base = df.drop(df_stream.index).reset_index(drop=True)

    # 2. Save stream.csv
    stream_path = DATA_FINAL / "stream.csv"
    df_stream.to_csv(stream_path, index=False)

    # 3. Save base 95%
    base_path = DATA_FINAL / "final_95.csv"
    df_base.to_csv(base_path, index=False)

    # 4. Compute monthly averages for Spark
    df_base["timestamp"] = pd.to_datetime(df_base["timestamp"])
    df_base["year_month"] = df_base["timestamp"].dt.to_period("M")

    monthly_avg = (
        df_base
        .groupby(["stock_ticker", "year_month"])["stock_price"]
        .mean()
        .reset_index()
    )
    monthly_avg["year_month"] = monthly_avg["year_month"].astype(str)

    monthly_avg_path = DATA_FINAL / "stock_price_monthly_avg.csv"
    monthly_avg.to_csv(monthly_avg_path, index=False)

    print("✓ Stream prep: 5% -> stream.csv, 95% -> final_95.csv, monthly avg -> stock_price_monthly_avg.csv")

    return df_base, df_stream, monthly_avg


def encode_data(df: pd.DataFrame, lookup_path: Path | None = None):
    """
    Encodes categorical columns IN-PLACE and builds a lookup table.

    - Binary categorical columns are encoded IN-PLACE (same column name)
    - Multi-category columns are one-hot encoded
    - Returns (encoded_df, lookup_df)
    """

    if lookup_path is None:
        lookup_path = DATA_FINAL / "encoding_lookup.csv"

    df_encoded = df.copy()
    lookup_rows = []

    # ---------- 1. Binary columns (IN-PLACE encoding) ----------
    binary_mappings = {
        "transaction_type": {"BUY": 0, "SELL": 1},
        "customer_account_type": {"Retail": 0, "Institutional": 1},
        "is_holiday": {False: 0, True: 1},
        "is_weekend": {False: 0, True: 1},
    }

    for col, mapping in binary_mappings.items():
        if col not in df_encoded.columns:
            continue

        # Save lookup
        for orig_val, enc_val in mapping.items():
            lookup_rows.append({
                "Column Name": col,
                "Original Value": orig_val,
                "Encoded Value": enc_val,
            })

        # Encode IN PLACE
        df_encoded[col] = df_encoded[col].map(mapping)

    # ---------- 2. One-hot columns ----------
    one_hot_cols = ["day_name", "stock_sector", "stock_industry", "stock_ticker"]

    for col in one_hot_cols:
        if col not in df.columns:
            continue

        unique_vals = df[col].dropna().unique()
        for val in unique_vals:
            lookup_rows.append({
                "Column Name": col,
                "Original Value": val,
                "Encoded Value": f"{col}_{val}",
            })

    df_encoded = pd.get_dummies(
        df_encoded,
        columns=one_hot_cols,
        prefix=one_hot_cols,
        prefix_sep="_"
    )

    lookup_df = pd.DataFrame(lookup_rows)
    lookup_df.to_csv(lookup_path, index=False)

    print(f"✓ Saved encoding lookup table to {lookup_path}")
    return df_encoded, lookup_df



def encode_base_95():
    base_path = DATA_FINAL / "final_95.csv"
    df_base = pd.read_csv(base_path)

    lookup_path = DATA_FINAL / "encoding_lookup.csv"
    df_encoded, lookup_df = encode_data(df_base, lookup_path=lookup_path)

    encoded_path = DATA_FINAL / "final_95_encoded.csv"
    df_encoded.to_csv(encoded_path, index=False)

    print(f"✓ Saved encoded 95% base data to {encoded_path}")

