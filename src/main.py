# src/main.py
import os
import sys
import argparse

# How to run ->  "python src/main.py" in the Terminal

from scripts.clean_missing import clean_trades, clean_daily_trade_prices, clean_dim_customer
from scripts.handle_outliers import handle_outliers_in_trades_df, handle_outliers_in_daily_trade_prices_df
from scripts.integrate_data import integrate_data
from scripts.encoding import prepare_stream_and_historical
from scripts.encoding import encode_base_95
from scripts.stream_consumer import consume_and_build_full

# Make project root (parent of src/) importable
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

def main():
    daily_trade_prices_df = clean_daily_trade_prices()
    dim_customer_df = clean_dim_customer()
    cleaned_trades_df = clean_trades()

    no_outliers_cleaned_trades_df = handle_outliers_in_trades_df(trades_df=cleaned_trades_df)

    # We Shouldn't be capping outliers in Stock Prices (money data) as outliers here are interesting events in the stock market. 
    # handle_outliers_in_daily_trade_prices_df() 

    integrate_data(
        daily_trade_prices_df=daily_trade_prices_df,
        dim_customer_df=dim_customer_df,
        trades_df=no_outliers_cleaned_trades_df
    )

    prepare_stream_and_historical(random_state=42)

    # 3) Encode base 95% and build global lookup table
    encode_base_95()

    # 4) Run Kafka consumer (producer runs in separate terminal)
    print("⚠️ Make sure your producer is running in another terminal.")
    consume_and_build_full()

    print("✅ All processing complete.")


if __name__ == "__main__":
    main()