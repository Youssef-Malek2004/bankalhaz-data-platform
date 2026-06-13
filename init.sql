-- Create trades table
DROP TABLE IF EXISTS trades;

CREATE TABLE trades (
    transaction_id INTEGER PRIMARY KEY,
    timestamp DATE,
    customer_id INTEGER,
    stock_ticker VARCHAR(10),
    transaction_type VARCHAR(10),
    quantity INTEGER,
    average_trade_size DECIMAL(10,5),
    customer_account_type VARCHAR(20),
    day_name VARCHAR(15),
    is_weekend BOOLEAN,
    is_holiday BOOLEAN,
    stock_liquidity_tier VARCHAR(10),
    stock_sector VARCHAR(20),
    stock_industry VARCHAR(30),
    stock_price DECIMAL(12,6),
    total_trade_amount DECIMAL(15,6)
);

-- Import CSV
COPY trades FROM '/data/final/final.csv' WITH (FORMAT csv, HEADER true);

-- Verify import
SELECT COUNT(*) as total_rows FROM trades;
SELECT * FROM trades LIMIT 5;