import os
import pandas as pd
import numpy as np
from pathlib import Path

PROJECT_ROOT = Path(os.environ.get("PROJECT_ROOT", Path(__file__).resolve().parents[2])).resolve()

DATA_RAW = Path(os.environ.get("DATA_RAW", PROJECT_ROOT / "data" / "raw")).resolve()
DATA_INTERIM = Path(os.environ.get("DATA_INTERIM", PROJECT_ROOT / "data" / "interim")).resolve()
DATA_FINAL = Path(os.environ.get("DATA_FINAL", PROJECT_ROOT / "data" / "final")).resolve()


def clean_daily_trade_prices(input_path=None, output_path=None):
    """
    Clean daily_trade_prices.csv by interpolating missing values.

    Args:
        input_path: Path to raw daily_trade_prices.csv (defaults to project structure)
        output_path: Path to save cleaned data (defaults to project structure)

    Returns:
        pd.DataFrame: Cleaned dataframe
    """
    # Use default paths if not provided
    if input_path is None:
        input_path = DATA_RAW / 'daily_trade_prices.csv'
    if output_path is None:
        output_path = DATA_INTERIM / 'daily_trade_prices_missing_cleaned.csv'

    df = pd.read_csv(input_path)

    # Interpolate missing values for all columns except 'date' (first column)
    df.iloc[:, 1:] = df.iloc[:, 1:].interpolate(method='linear', limit_direction='both')

    # Create output directory if it doesn't exist
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)

    # Save cleaned data
    df.to_csv(output_path, index=False)

    print(f"✓ Cleaned daily_trade_prices: {df.shape[0]} rows, {df.isna().sum().sum()} missing values remaining")
    return df


def clean_dim_customer(input_path=None, output_path=None):
    """
    Clean dim_customer.csv by removing redundant customer_key column.

    Args:
        input_path: Path to raw dim_customer.csv (defaults to project structure)
        output_path: Path to save cleaned data (defaults to project structure)

    Returns:
        pd.DataFrame: Cleaned dataframe
    """
    # Use default paths if not provided
    if input_path is None:
        input_path = DATA_RAW / 'dim_customer.csv'
    if output_path is None:
        output_path = DATA_INTERIM / 'dim_customer_missing_cleaned.csv'

    df = pd.read_csv(input_path)

    # Drop redundant customer_key column (identical to customer_id)
    if 'customer_key' in df.columns:
        df = df.drop(columns=['customer_key'])

    # Create output directory if it doesn't exist
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)

    # Save cleaned data
    df.to_csv(output_path, index=False)

    print(f"✓ Cleaned dim_customer: {df.shape[0]} rows, {df.shape[1]} columns")
    return df


def clean_trades(input_path=None, output_path=None, dim_customer_path=None, dim_stock_path=None):
    """
    Clean trades.csv by validating data integrity.

    Args:
        input_path: Path to raw trades.csv (defaults to project structure)
        output_path: Path to save cleaned data (defaults to project structure)
        dim_customer_path: Optional path to dim_customer.csv for validation (defaults to project structure)
        dim_stock_path: Optional path to dim_stock.csv for validation (defaults to project structure)

    Returns:
        pd.DataFrame: Cleaned dataframe
    """
    # Use default paths if not provided
    if input_path is None:
        input_path = DATA_RAW / 'trades.csv'
    if output_path is None:
        output_path = DATA_INTERIM / 'trades_missing_cleaned.csv'
    if dim_customer_path is None:
        dim_customer_path = DATA_RAW / 'dim_customer.csv'
    if dim_stock_path is None:
        dim_stock_path = DATA_RAW / 'dim_stock.csv'

    df = pd.read_csv(input_path)

    # Validate no negative values in numerical columns
    numerical = df.select_dtypes(include='number')
    negative_count = (numerical < 0).any(axis=1).sum()

    # Optional: Validate foreign keys if dimension tables provided
    if dim_customer_path:
        customers_dim = pd.read_csv(dim_customer_path)
        customers_valid = np.all(np.isin(df['customer_id'].unique(),
                                         customers_dim['customer_id'].unique()))
        print(f"  All customer_ids valid: {customers_valid}")

    if dim_stock_path:
        stocks_dim = pd.read_csv(dim_stock_path)
        stocks_valid = np.all(np.isin(df['stock_ticker'].unique(),
                                      stocks_dim['stock_ticker'].unique()))
        print(f"  All stock_tickers valid: {stocks_valid}")

    # Create output directory if it doesn't exist
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)

    # Save cleaned data (no transformations needed based on notebook)
    df.to_csv(output_path, index=False)

    print(f"✓ Cleaned trades: {df.shape[0]} rows, {negative_count} rows with negative values")
    return df