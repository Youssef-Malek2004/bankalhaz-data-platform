"""
Spark analytics script
Run using spark-submit
Saves outputs to Postgres tables:
- spark_analytics_{1..5}
- spark_sql_{1..4}

NOTE:
All fields are assumed already encoded / standardized, so there are NO *_encoded columns.
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, sum as spark_sum, avg


# -----------------------------
# Postgres JDBC config (ETL Postgres)
# -----------------------------
PG_HOST = os.getenv("ETL_PG_HOST", "etl-postgres")
PG_PORT = os.getenv("ETL_PG_PORT", "5432")
PG_DB = os.getenv("ETL_PG_DB", "mydb")
PG_USER = os.getenv("ETL_PG_USER", "user")
PG_PASSWORD = os.getenv("ETL_PG_PASSWORD", "password")

JDBC_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"


def write_df_to_postgres(df, table_name: str):
    """
    Overwrites a Postgres table with df content.
    """
    (
        df.write.format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", table_name)
        .option("user", PG_USER)
        .option("password", PG_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .mode("overwrite")
        .save()
    )
    print(f"✅ Saved to Postgres table: {table_name}")


def run_spark_analytics():
    # --------------------------------------------------
    # Spark session (connects to existing cluster)
    # --------------------------------------------------
    spark = (
        SparkSession.builder
        .appName("StocksAnalysis")
        .master("spark://spark-master:7077")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    # --------------------------------------------------
    # Load data
    # --------------------------------------------------
    df = spark.read.csv(
        "/opt/airflow/data/final/FINAL_STOCKS.csv",
        header=True,
        inferSchema=True,
    )

    print(f"✅ Loaded {df.count()} rows from FINAL_STOCKS.csv")

    # ==================================================
    # Spark DataFrame API (save as spark_analytics_#)
    # ==================================================

    # 1) Total trading volume per ticker -> spark_analytics_1
    print("\n" + "=" * 60)
    print("1. TOTAL TRADING VOLUME BY STOCK TICKER")
    print("=" * 60)

    ticker_columns = [c for c in df.columns if c.startswith("stock_ticker_")]
    ticker_exprs = []
    ticker_names = []

    for c in ticker_columns:
        ticker_name = c.replace("stock_ticker_", "")
        ticker_names.append(ticker_name)
        ticker_exprs.append(
            spark_sum(when(col(c) == 1, col("quantity")).otherwise(0)).alias(ticker_name)
        )

    agg_one_row = df.agg(*ticker_exprs)

    # Long format: (ticker, total_trading_volume)
    stack_pairs = ", ".join([f"'{t}', `{t}`" for t in ticker_names])
    long_ticker_df = (
        agg_one_row.selectExpr(
            f"stack({len(ticker_names)}, {stack_pairs}) as (ticker, total_trading_volume)"
        )
        .filter(col("total_trading_volume") > 0)
        .orderBy(col("total_trading_volume").desc())
    )

    long_ticker_df.show(10, truncate=False)
    write_df_to_postgres(long_ticker_df, "spark_analytics_1")

    # 2) Average stock price by sector -> spark_analytics_2
    print("\n" + "=" * 60)
    print("2. AVERAGE STOCK PRICE BY SECTOR")
    print("=" * 60)

    sector_columns = [c for c in df.columns if c.startswith("stock_sector_")]
    sector_rows = []

    for c in sector_columns:
        sector = c.replace("stock_sector_", "")
        avg_price = (
            df.filter(col(c) == 1)
            .agg(avg("stock_price").alias("avg_price"))
            .collect()[0]["avg_price"]
        )
        if avg_price is not None:
            sector_rows.append((sector, float(avg_price)))

    sector_df = (
        spark.createDataFrame(sector_rows, ["sector", "average_stock_price"])
        .orderBy(col("average_stock_price").desc())
    )

    sector_df.show(truncate=False)
    write_df_to_postgres(sector_df, "spark_analytics_2")

    # 3) Buy vs sell on weekends -> spark_analytics_3
    print("\n" + "=" * 60)
    print("3. BUY VS SELL TRANSACTIONS ON WEEKENDS")
    print("=" * 60)

    # is_weekend is assumed encoded already (1/0). We also tolerate boolean True/False.
    weekend_df = df.filter((col("is_weekend") == 1) | (col("is_weekend") == True))

    # transaction_type is assumed encoded already as string categories ("BUY"/"SELL")
    weekend_buy = weekend_df.filter(col("transaction_type") == "BUY").count()
    weekend_sell = weekend_df.filter(col("transaction_type") == "SELL").count()

    print("Weekend Buy:", weekend_buy)
    print("Weekend Sell:", weekend_sell)

    weekend_counts_df = spark.createDataFrame(
        [(int(weekend_buy), int(weekend_sell))],
        ["weekend_buy_count", "weekend_sell_count"],
    )

    weekend_counts_df.show(truncate=False)
    write_df_to_postgres(weekend_counts_df, "spark_analytics_3")

    # 4) Customers with > 10 transactions -> spark_analytics_4
    print("\n" + "=" * 60)
    print("4. CUSTOMERS WITH MORE THAN 10 TRANSACTIONS")
    print("=" * 60)

    heavy_customers_df = (
        df.groupBy("customer_id")
        .count()
        .filter(col("count") > 10)
        .orderBy(col("count").desc())
    )

    heavy_customers_df.show(20, truncate=False)
    write_df_to_postgres(heavy_customers_df, "spark_analytics_4")

    # 5) Total trade amount per weekday -> spark_analytics_5
    print("\n" + "=" * 60)
    print("5. TOTAL TRADE AMOUNT PER DAY OF WEEK")
    print("=" * 60)

    weekday_amounts_df = df.agg(
        spark_sum(
            when(col("day_name_Friday") == 1, col("total_trade_amount")).otherwise(0)
        ).alias("Friday"),
        spark_sum(
            when(col("day_name_Monday") == 1, col("total_trade_amount")).otherwise(0)
        ).alias("Monday"),
        spark_sum(
            when(col("day_name_Thursday") == 1, col("total_trade_amount")).otherwise(0)
        ).alias("Thursday"),
        spark_sum(
            when(col("day_name_Tuesday") == 1, col("total_trade_amount")).otherwise(0)
        ).alias("Tuesday"),
        spark_sum(
            when(col("day_name_Wednesday") == 1, col("total_trade_amount")).otherwise(0)
        ).alias("Wednesday"),
    )

    weekday_amounts_df.show(truncate=False)
    write_df_to_postgres(weekday_amounts_df, "spark_analytics_5")

    # ==================================================
    # Spark SQL (save as spark_sql_#)
    # ==================================================
    df.createOrReplaceTempView("stocks")

    print("\n" + "=" * 60)
    print("SQL 1. TOP 5 MOST TRADED STOCK TICKERS")
    print("=" * 60)

    sql_1_df = spark.sql("""
        SELECT
            CASE
                WHEN stock_ticker_STK001 = 1 THEN 'STK001'
                WHEN stock_ticker_STK002 = 1 THEN 'STK002'
                WHEN stock_ticker_STK003 = 1 THEN 'STK003'
                WHEN stock_ticker_STK004 = 1 THEN 'STK004'
                WHEN stock_ticker_STK005 = 1 THEN 'STK005'
                WHEN stock_ticker_STK006 = 1 THEN 'STK006'
                WHEN stock_ticker_STK007 = 1 THEN 'STK007'
                WHEN stock_ticker_STK008 = 1 THEN 'STK008'
                WHEN stock_ticker_STK009 = 1 THEN 'STK009'
                WHEN stock_ticker_STK010 = 1 THEN 'STK010'
            END AS ticker,
            SUM(quantity) AS total_quantity
        FROM stocks
        WHERE
            stock_ticker_STK001 = 1 OR stock_ticker_STK002 = 1 OR stock_ticker_STK003 = 1 OR
            stock_ticker_STK004 = 1 OR stock_ticker_STK005 = 1 OR stock_ticker_STK006 = 1 OR
            stock_ticker_STK007 = 1 OR stock_ticker_STK008 = 1 OR stock_ticker_STK009 = 1 OR
            stock_ticker_STK010 = 1
        GROUP BY ticker
        ORDER BY total_quantity DESC
        LIMIT 5
    """)

    sql_1_df.show(truncate=False)
    write_df_to_postgres(sql_1_df, "spark_sql_1")

    print("\n" + "=" * 60)
    print("SQL 2. AVERAGE TRADE AMOUNT BY ACCOUNT TYPE")
    print("=" * 60)

    sql_2_df = spark.sql("""
        SELECT
            customer_account_type,
            AVG(total_trade_amount) AS avg_trade_amount
        FROM stocks
        GROUP BY customer_account_type
    """)

    sql_2_df.show(truncate=False)
    write_df_to_postgres(sql_2_df, "spark_sql_2")

    print("\n" + "=" * 60)
    print("SQL 3. HOLIDAY VS NON-HOLIDAY TRANSACTIONS")
    print("=" * 60)

    sql_3_df = spark.sql("""
        SELECT is_holiday, COUNT(*) AS total_transactions
        FROM stocks
        GROUP BY is_holiday
        ORDER BY is_holiday
    """)

    sql_3_df.show(truncate=False)
    write_df_to_postgres(sql_3_df, "spark_sql_3")

    print("\n" + "=" * 60)
    print("SQL 4. WEEKEND TRADING VOLUME BY SECTOR")
    print("=" * 60)

    sql_4_df = spark.sql("""
        SELECT
            CASE
                WHEN stock_sector_Consumer = 1 THEN 'Consumer'
                WHEN stock_sector_Energy = 1 THEN 'Energy'
                WHEN stock_sector_Finance = 1 THEN 'Finance'
                WHEN stock_sector_Healthcare = 1 THEN 'Healthcare'
                WHEN stock_sector_Technology = 1 THEN 'Technology'
            END AS sector,
            SUM(quantity) AS total_volume
        FROM stocks
        WHERE is_weekend = 1 OR is_weekend = true
        GROUP BY sector
        ORDER BY total_volume DESC
    """)

    sql_4_df.show(truncate=False)
    write_df_to_postgres(sql_4_df, "spark_sql_4")

    print("\n" + "=" * 60)
    print("✅ ALL SPARK ANALYTICS COMPLETED + SAVED TO POSTGRES")
    print("=" * 60)

    spark.stop()


if __name__ == "__main__":
    run_spark_analytics()
