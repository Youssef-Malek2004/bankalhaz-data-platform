import pandas as pd
from pathlib import Path
import os


PROJECT_ROOT = Path(os.environ.get("PROJECT_ROOT", Path(__file__).resolve().parents[2])).resolve()

DATA_RAW = Path(os.environ.get("DATA_RAW", PROJECT_ROOT / "data" / "raw")).resolve()
DATA_INTERIM = Path(os.environ.get("DATA_INTERIM", PROJECT_ROOT / "data" / "interim")).resolve()
DATA_FINAL = Path(os.environ.get("DATA_FINAL", PROJECT_ROOT / "data" / "final")).resolve()


def integrate_data(daily_trade_prices_df= None, dim_customer_df= None, dim_date_df= None, dim_stock_df= None, trades_df= None):

    if daily_trade_prices_df is None:
        daily_trade_prices_df = pd.read_csv(DATA_RAW / 'daily_trade_prices.csv')

    if dim_customer_df is None:
        dim_customer_df = pd.read_csv(DATA_RAW / 'dim_customer.csv')
    
    if dim_date_df is None:
        dim_date_df = pd.read_csv(DATA_RAW / 'dim_date.csv')

    if dim_stock_df is None:
        dim_stock_df = pd.read_csv(DATA_RAW / 'dim_stock.csv')

    if trades_df is None:
        trades_df = pd.read_csv(DATA_RAW / 'trades.csv')


    base_df = trades_df.copy()
    base_df.drop(columns=['cumulative_portfolio_value'], inplace=True)

    base_df['customer_account_type'] = base_df['customer_id'].map(
    dim_customer_df.set_index('customer_id')['account_type']
    )

    base_df = base_df.merge(
    dim_date_df[['date', 'day_name', 'is_weekend', 'is_holiday']],
    left_on='timestamp',
    right_on='date',
    how='left'
    ).drop(columns=['date'])

    base_df = base_df.merge(
    dim_stock_df[['stock_ticker', 'liquidity_tier', 'sector', 'industry']],
    on= 'stock_ticker',
    how='left'
    ).rename(columns={
        'liquidity_tier': 'stock_liquidity_tier',
        'sector': 'stock_sector',
        'industry': 'stock_industry'
    })

    intermediate_df = daily_trade_prices_df.melt(
    id_vars=['date'],
    var_name='stock_ticker',
    value_name='stock_price'
    ).rename(columns={
        'date': 'timestamp'
    })

    base_df = base_df.merge(
    intermediate_df[['timestamp', 'stock_ticker', 'stock_price']],
    on=['timestamp', 'stock_ticker'],
    how='left'
    )

    base_df['total_trade_amount'] = base_df['quantity'] * base_df['stock_price']

    base_df['timestamp'] = pd.to_datetime(base_df['timestamp'])

    DATA_FINAL.mkdir(parents=True, exist_ok=True)

    base_df.to_csv(DATA_FINAL / 'final.csv', index=False)

    print("✓ Integrated data successfully.")

    return base_df