from datetime import datetime
import os

import logging
import subprocess
from airflow.exceptions import AirflowException
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup

# Your existing imports
from clean_missing import clean_trades, clean_daily_trade_prices, clean_dim_customer
from handle_outliers import handle_outliers_in_trades_df
from integrate_data import integrate_data
from encoding import prepare_stream_and_historical, encode_base_95
from stream_consumer import consume_and_build_full

# ----------------------------
# Paths (use your env if set)
# ----------------------------
PROJECT_ROOT = os.getenv("PROJECT_ROOT", "/opt/airflow")
DATA_FINAL = os.getenv("DATA_FINAL", f"{PROJECT_ROOT}/data/final")
DATA_INTERIM = os.getenv("DATA_INTERIM", f"{PROJECT_ROOT}/data/interim")

FINAL_STOCKS_CSV = f"{DATA_FINAL}/FINAL_STOCKS.csv"

# ----------------------------
# Postgres config (ETL Postgres)
# ----------------------------
ETL_PG_HOST = os.getenv("ETL_PG_HOST", "etl-postgres")
ETL_PG_PORT = int(os.getenv("ETL_PG_PORT", "5432"))
ETL_PG_DB = os.getenv("ETL_PG_DB", "mydb")
ETL_PG_USER = os.getenv("ETL_PG_USER", "user")
ETL_PG_PASSWORD = os.getenv("ETL_PG_PASSWORD", "password")

SQLALCHEMY_URL = (
    f"postgresql+psycopg2://{ETL_PG_USER}:{ETL_PG_PASSWORD}"
    f"@{ETL_PG_HOST}:{ETL_PG_PORT}/{ETL_PG_DB}"
)

# ----------------------------
# Stage 1 tasks
# ----------------------------
def task_clean_missing(**_):
    daily_trade_prices_df = clean_daily_trade_prices()
    dim_customer_df = clean_dim_customer()
    trades_df = clean_trades()

    return {
        "daily_trade_prices_rows": len(daily_trade_prices_df),
        "dim_customer_rows": len(dim_customer_df),
        "trades_rows": len(trades_df),
    }

def task_detect_outliers(**_):
    cleaned_trades_df = clean_trades()
    _ = handle_outliers_in_trades_df(trades_df=cleaned_trades_df)

def task_integrate(**_):
    daily_trade_prices_df = clean_daily_trade_prices()
    dim_customer_df = clean_dim_customer()
    cleaned_trades_df = clean_trades()
    no_outliers = handle_outliers_in_trades_df(trades_df=cleaned_trades_df)

    integrate_data(
        daily_trade_prices_df=daily_trade_prices_df,
        dim_customer_df=dim_customer_df,
        trades_df=no_outliers,
    )


def load_to_postgres():
    import os
    import pandas as pd
    import psycopg2
    from psycopg2.extras import execute_values

    # Read the CSV
    df = pd.read_csv("/opt/airflow/data/final/final.csv")

    # Get connection details
    host = os.environ["WAREHOUSE_HOST"]
    port = os.environ.get("WAREHOUSE_PORT", "5432")
    db = os.environ["WAREHOUSE_DB"]
    user = os.environ["WAREHOUSE_USER"]
    pw = os.environ["WAREHOUSE_PASSWORD"]

    # Connect using psycopg2
    conn = psycopg2.connect(
        host=host,
        port=port,
        database=db,
        user=user,
        password=pw
    )

    try:
        cursor = conn.cursor()

        # Drop table if exists and create new one
        cursor.execute("DROP TABLE IF EXISTS warehouse_integrated CASCADE")

        # Build CREATE TABLE statement dynamically
        columns = []
        for col in df.columns:
            # Simple type mapping
            dtype = df[col].dtype
            if dtype == 'int64':
                sql_type = 'BIGINT'
            elif dtype == 'float64':
                sql_type = 'DOUBLE PRECISION'
            elif dtype == 'bool':
                sql_type = 'BOOLEAN'
            else:
                sql_type = 'TEXT'
            columns.append(f'"{col}" {sql_type}')

        create_table_sql = f"""
            CREATE TABLE warehouse_integrated (
                {', '.join(columns)}
            )
        """
        cursor.execute(create_table_sql)

        # Insert data using execute_values (fast bulk insert)
        cols = ','.join([f'"{col}"' for col in df.columns])
        insert_sql = f"INSERT INTO warehouse_integrated ({cols}) VALUES %s"

        # Convert DataFrame to list of tuples
        data = [tuple(row) for row in df.to_numpy()]

        # Bulk insert
        execute_values(cursor, insert_sql, data, page_size=1000)

        conn.commit()
        print(f"✅ Successfully loaded {len(df)} rows to warehouse_integrated")

    except Exception as e:
        conn.rollback()
        print(f"❌ Error loading data: {e}")
        raise
    finally:
        cursor.close()
        conn.close()


# ----------------------------
# Stage 3 final load task
# ----------------------------
def save_final_to_postgres(**_):
    """
    Loads FINAL_STOCKS.csv into Postgres (data warehouse).
    """
    import psycopg2
    from psycopg2.extras import execute_values

    df = pd.read_csv(FINAL_STOCKS_CSV)

    # Connect using psycopg2
    conn = psycopg2.connect(
        host=ETL_PG_HOST,
        port=ETL_PG_PORT,
        database=ETL_PG_DB,
        user=ETL_PG_USER,
        password=ETL_PG_PASSWORD
    )

    try:
        cursor = conn.cursor()

        # Drop table if exists and create new one
        cursor.execute("DROP TABLE IF EXISTS final_stocks CASCADE")

        # Build CREATE TABLE statement dynamically
        columns = []
        for col in df.columns:
            # Simple type mapping
            dtype = df[col].dtype
            if dtype == 'int64':
                sql_type = 'BIGINT'
            elif dtype == 'float64':
                sql_type = 'DOUBLE PRECISION'
            elif dtype == 'bool':
                sql_type = 'BOOLEAN'
            else:
                sql_type = 'TEXT'
            columns.append(f'"{col}" {sql_type}')

        create_table_sql = f"""
            CREATE TABLE final_stocks (
                {', '.join(columns)}
            )
        """
        cursor.execute(create_table_sql)

        # Insert data using execute_values (fast bulk insert)
        cols = ','.join([f'"{col}"' for col in df.columns])
        insert_sql = f"INSERT INTO final_stocks ({cols}) VALUES %s"

        # Convert DataFrame to list of tuples
        data = [tuple(row) for row in df.to_numpy()]

        # Bulk insert
        execute_values(cursor, insert_sql, data, page_size=1000)

        conn.commit()
        print(f"✅ Successfully loaded {len(df)} rows to final_stocks")

    except Exception as e:
        conn.rollback()
        print(f"❌ Error loading data: {e}")
        raise
    finally:
        cursor.close()
        conn.close()

def initialize_spark_session(**_):
    # just validates Spark is reachable + names the app as required
    cmd = """
    docker exec spark-master /usr/local/spark/bin/spark-submit \
      --master spark://spark-master:7077 \
      --name M3_SPARK_APP_BANKALHAZ \
      --class org.apache.spark.examples.SparkPi \
      /usr/local/spark/examples/jars/spark-examples_2.12-3.5.3.jar 1
    """
    subprocess.run(cmd, shell=True, check=True)


def run_spark_analytics_job(**_):
    log = logging.getLogger("airflow.task")

    cmd = """
    docker exec spark-master /usr/local/spark/bin/spark-submit \
      --master spark://spark-master:7077 \
      --name M3_SPARK_APP_BANKALHAZ \
      --packages org.postgresql:postgresql:42.7.3 \
      /opt/spark-apps/run_spark_analytics.py
    """

    proc = subprocess.Popen(
        cmd,
        shell=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )

    # Stream every line into Airflow logs
    for line in proc.stdout:
        log.info(line.rstrip())

    rc = proc.wait()
    if rc != 0:
        raise AirflowException(f"Spark job failed with exit code {rc}")


def prepare_visualization(**_):
    """
    Prepare data for visualization by reversing encodings and adding decoded columns.
    Creates final_stocks_decoded table with human-readable categorical values.
    """
    import psycopg2
    from psycopg2.extras import execute_values
    
    log = logging.getLogger("airflow.task")
    log.info("Preparing visualization data...")
    
    # Connect to Postgres and read final_stocks
    conn = psycopg2.connect(
        host=ETL_PG_HOST,
        port=ETL_PG_PORT,
        database=ETL_PG_DB,
        user=ETL_PG_USER,
        password=ETL_PG_PASSWORD
    )
    
    try:
        # Read data from final_stocks table
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM final_stocks")
        columns = [desc[0] for desc in cursor.description]
        rows = cursor.fetchall()
        df = pd.DataFrame(rows, columns=columns)
        log.info(f"✅ Loaded {len(df)} rows from final_stocks")
        
        # ----------------------------
        # Reverse One-Hot Encodings
        # ----------------------------
        
        # 1. Decode stock_ticker (one-hot encoded columns: stock_ticker_STK001, etc.)
        ticker_cols = [c for c in df.columns if c.startswith('stock_ticker_')]
        if ticker_cols:
            df['stock_ticker'] = ''
            for col in ticker_cols:
                ticker_name = col.replace('stock_ticker_', '')
                df.loc[df[col] == 1, 'stock_ticker'] = ticker_name
            log.info(f"✅ Decoded stock_ticker from {len(ticker_cols)} one-hot columns")
        
        # 2. Decode stock_sector (one-hot encoded: stock_sector_Consumer, etc.)
        sector_cols = [c for c in df.columns if c.startswith('stock_sector_')]
        if sector_cols:
            df['stock_sector'] = ''
            for col in sector_cols:
                sector_name = col.replace('stock_sector_', '')
                df.loc[df[col] == 1, 'stock_sector'] = sector_name
            log.info(f"✅ Decoded stock_sector from {len(sector_cols)} one-hot columns")
        
        # 3. Decode stock_industry (one-hot encoded)
        industry_cols = [c for c in df.columns if c.startswith('stock_industry_')]
        if industry_cols:
            df['stock_industry'] = ''
            for col in industry_cols:
                industry_name = col.replace('stock_industry_', '')
                df.loc[df[col] == 1, 'stock_industry'] = industry_name
            log.info(f"✅ Decoded stock_industry from {len(industry_cols)} one-hot columns")
        
        # 4. Decode day_name (one-hot encoded: day_name_Monday, etc.)
        day_cols = [c for c in df.columns if c.startswith('day_name_')]
        if day_cols:
            df['day_name'] = ''
            for col in day_cols:
                day = col.replace('day_name_', '')
                df.loc[df[col] == 1, 'day_name'] = day
            log.info(f"✅ Decoded day_name from {len(day_cols)} one-hot columns")
        
        # 5. Decode transaction_type (handle 0/1, '0'/'1', and 'BUY'/'SELL'/'Buy'/'Sell')
        # Encoding: BUY = 0, SELL = 1
        if 'transaction_type' in df.columns:
            # Log unique values before decoding
            unique_vals = df['transaction_type'].unique()
            log.info(f"📊 Unique transaction_type values before decoding: {unique_vals}")
            
            def decode_transaction_type(val):
                if pd.isna(val):
                    return None
                # Convert to string and strip whitespace
                val_str = str(val).strip().upper()
                # Map all variations to standard format (BUY=0, SELL=1)
                if val_str in ['0', '0.0', 'BUY']:
                    return 'BUY'
                elif val_str in ['1', '1.0', 'SELL']:
                    return 'SELL'
                else:
                    log.warning(f"⚠️ Unrecognized transaction_type value: {val_str}")
                    return val_str  # Keep original if unrecognized
            
            df['transaction_type_label'] = df['transaction_type'].apply(decode_transaction_type)
            
            # Log unique values after decoding
            unique_decoded = df['transaction_type_label'].unique()
            log.info(f"✅ Decoded transaction_type (unified to BUY/SELL)")
            log.info(f"📊 Unique transaction_type_label values after decoding: {unique_decoded}")
        
        # 6. Decode customer_account_type (assuming 0/1 encoding)
        if 'customer_account_type' in df.columns:
            if df['customer_account_type'].dtype in ['int64', 'float64']:
                df['account_type_label'] = df['customer_account_type'].map({0: 'Standard', 1: 'Premium'})
                log.info("✅ Decoded customer_account_type (0/1 to Standard/Premium)")
            else:
                df['account_type_label'] = df['customer_account_type']
        
        # 7. Add readable boolean columns
        if 'is_weekend' in df.columns:
            df['is_weekend_label'] = df['is_weekend'].map({0: 'Weekday', 1: 'Weekend'})
        
        if 'is_holiday' in df.columns:
            df['is_holiday_label'] = df['is_holiday'].map({0: 'Regular Day', 1: 'Holiday'})
        
        log.info("✅ All encodings reversed successfully")
        
        # ----------------------------
        # Save to Postgres as final_stocks_decoded
        # ----------------------------
        
        # Drop and recreate table
        cursor.execute("DROP TABLE IF EXISTS final_stocks_decoded CASCADE")
        
        # Build CREATE TABLE statement dynamically
        columns_def = []
        for col in df.columns:
            dtype = df[col].dtype
            if dtype == 'int64':
                sql_type = 'BIGINT'
            elif dtype == 'float64':
                sql_type = 'DOUBLE PRECISION'
            elif dtype == 'bool':
                sql_type = 'BOOLEAN'
            else:
                sql_type = 'TEXT'
            columns_def.append(f'"{col}" {sql_type}')
        
        create_table_sql = f"""
            CREATE TABLE final_stocks_decoded (
                {', '.join(columns_def)}
            )
        """
        cursor.execute(create_table_sql)
        
        # Insert data using execute_values (fast bulk insert)
        cols = ','.join([f'"{col}"' for col in df.columns])
        insert_sql = f"INSERT INTO final_stocks_decoded ({cols}) VALUES %s"
        data = [tuple(row) for row in df.to_numpy()]
        execute_values(cursor, insert_sql, data, page_size=1000)
        
        conn.commit()
        log.info(f"✅ Successfully saved {len(df)} rows to final_stocks_decoded table")
        log.info("✅ Visualization data preparation complete!")
        
    except Exception as e:
        conn.rollback()
        log.error(f"❌ Error in prepare_visualization: {e}")
        raise
    finally:
        cursor.close()
        conn.close()


def start_visualization_service(**_):
    """
    Placeholder for starting visualization service.
    This could start a dashboard server, generate reports, etc.
    """
    log = logging.getLogger("airflow.task")
    log.info("Starting visualization service...")
    # Add your visualization service startup logic here
    log.info("Visualization service started!")

default_args = {"owner": "team", "retries": 1}

with DAG(
    dag_id="stock_portfolio_pipeline_bankalhaz",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["m3"],
) as dag:

    with TaskGroup("stage1_cleaning_integration") as stage1:
        clean_missing = PythonOperator(
            task_id="clean_missing_values",
            python_callable=task_clean_missing,
        )

        detect_outliers = PythonOperator(
            task_id="detect_outliers",
            python_callable=task_detect_outliers,
        )

        integrate = PythonOperator(
            task_id="integrate_datasets",
            python_callable=task_integrate,
        )

        load_pg = PythonOperator(
            task_id="load_to_postgres",
            python_callable=load_to_postgres,
        )

        clean_missing >> detect_outliers >> integrate >> load_pg

    with TaskGroup("stage2_encoding") as stage2:
        prep_stream = PythonOperator(
            task_id="prepare_streaming_data",
            python_callable=lambda: prepare_stream_and_historical(random_state=42),
        )

        encode_95 = PythonOperator(
            task_id="encode_categorical_data",
            python_callable=encode_base_95,
        )

        prep_stream >> encode_95

    with TaskGroup("stage3_kafka_streaming") as stage3:
        start_producer = BashOperator(
            task_id="start_kafka_producer",
            bash_command="RUN_ID='{{ run_id }}' python /opt/airflow/scripts/producer.py",
        )

        consume_stream = PythonOperator(
            task_id="consume_and_process_stream",
            python_callable=consume_and_build_full,
            op_kwargs={"run_id": "{{ run_id }}"},
        )

        save_final_pg = PythonOperator(
            task_id="save_final_to_postgres",
            python_callable=save_final_to_postgres,
        )

        start_producer >> consume_stream >> save_final_pg


    with TaskGroup("stage4_spark_analytics") as stage4:
        init_spark = PythonOperator(
            task_id="initialize_spark_session",
            python_callable=initialize_spark_session,
        )

        run_spark = PythonOperator(
            task_id="run_spark_analytics",
            python_callable=run_spark_analytics_job,
        )

        init_spark >> run_spark

    # Parallel stages after spark analytics
    with TaskGroup("stage5_visualization") as stage5:
        prep_viz = PythonOperator(
            task_id="prepare_visualization",
            python_callable=prepare_visualization,
        )
        
        start_viz = BashOperator(
            task_id="start_visualization_service",
            bash_command="""
                fuser -k 8502/tcp 2>/dev/null || true
                sleep 2
                cd /opt/airflow/src && nohup streamlit run streamlit_dashboard.py \
                  --server.port=8502 \
                  --server.address=0.0.0.0 \
                  --server.headless=true \
                  --browser.gatherUsageStats=false \
                  > /opt/airflow/logs/streamlit_dashboard.log 2>&1 &
                sleep 3
                exit 0
            """,
        )
        
        prep_viz >> start_viz

    with TaskGroup("stage6_ai_agent") as stage6:
        start_chatbot = BashOperator(
            task_id="process_with_ai_agent",
            bash_command="""
                fuser -k 8501/tcp 2>/dev/null || true
                sleep 2
                cd /opt/airflow/src && nohup streamlit run streamlit_chatbot.py \
                  --server.port=8501 \
                  --server.address=0.0.0.0 \
                  --server.headless=true \
                  --browser.gatherUsageStats=false \
                  > /opt/airflow/logs/streamlit_chatbot.log 2>&1 &
                sleep 3
                exit 0
            """,
        )

    # Sequential stages, then parallel stages 5 and 6
    stage1 >> stage2 >> stage3 >> stage4 >> [stage5, stage6]