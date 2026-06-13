import os
import pandas as pd
from pathlib import Path

PROJECT_ROOT = Path(os.environ.get("PROJECT_ROOT", Path(__file__).resolve().parents[2])).resolve()

DATA_RAW = Path(os.environ.get("DATA_RAW", PROJECT_ROOT / "data" / "raw")).resolve()
DATA_INTERIM = Path(os.environ.get("DATA_INTERIM", PROJECT_ROOT / "data" / "interim")).resolve()
DATA_FINAL = Path(os.environ.get("DATA_FINAL", PROJECT_ROOT / "data" / "final")).resolve()


def handle_outliers_in_trades_df(input_path=None, output_path=None, trades_df=None):

    # Use default paths if not provided
    if input_path is None and trades_df is None:
        input_path = DATA_RAW / 'trades.csv'
        trades_df = pd.read_csv(input_path)
    if output_path is None:
        output_path = DATA_INTERIM / 'trades_no_outliers.csv'


    cols_to_handle = ['average_trade_size', 'cumulative_portfolio_value']

    capped_trades_df = trades_df.copy()
    for col in cols_to_handle:
        Q1 = trades_df[col].quantile(0.25)
        Q3 = trades_df[col].quantile(0.75)

        IQR = Q3 - Q1

        max_iqr = Q3 + 1.5 * IQR
        min_iqr = Q1 - 1.5 * IQR

        capped_trades_df[col] = trades_df[col].clip(lower=min_iqr, upper=max_iqr)

    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    
    capped_trades_df.to_csv(output_path, index=False)

    print(f"✓ Handled outliers in trades: {cols_to_handle}")

    return capped_trades_df

def handle_outliers_in_daily_trade_prices_df(input_path=None, output_path=None, daily_trade_prices_df=None):
    # Use default paths if not provided
    if input_path is None and daily_trade_prices_df is None:
        input_path = DATA_RAW / 'daily_trade_prices.csv'
        daily_trade_prices_df = pd.read_csv(input_path)
    if output_path is None:
        output_path = DATA_INTERIM / 'daily_trade_prices_no_outliers.csv'

    cols_to_handle = ['STK001']
    capped_daily_trade_prices_df = daily_trade_prices_df.copy()
    for col in cols_to_handle:
        Q1 = daily_trade_prices_df[col].quantile(0.25)
        Q3 = daily_trade_prices_df[col].quantile(0.75)

        IQR = Q3 - Q1

        max_iqr = Q3 + 1.5 * IQR
        min_iqr = Q1 - 1.5 * IQR

        capped_daily_trade_prices_df[col] = daily_trade_prices_df[col].clip(lower=min_iqr, upper=max_iqr)

    capped_daily_trade_prices_df.to_csv(output_path, index=False)

    print(f"✓ Handled outliers in daily_trade_prices: {cols_to_handle}")
    
    return capped_daily_trade_prices_df

