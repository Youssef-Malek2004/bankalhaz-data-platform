"""
Streamlit Analytics Dashboard for Stock Portfolio
Visualizes Spark analytics results and final_stocks data
Runs on port 8502 (separate from AI chatbot on 8501)
"""

import os
import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from datetime import datetime

# ----------------------------
# Database Configuration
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
# Page Configuration
# ----------------------------
st.set_page_config(
    page_title="Stock Portfolio Analytics",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded"
)

# ----------------------------
# Database Connection Helper
# ----------------------------
@st.cache_resource
def get_db_connection():
    """Create cached database connection using psycopg2"""
    import psycopg2
    return psycopg2.connect(
        host=ETL_PG_HOST,
        port=ETL_PG_PORT,
        database=ETL_PG_DB,
        user=ETL_PG_USER,
        password=ETL_PG_PASSWORD
    )

# ----------------------------
# Data Query Functions (Cached)
# ----------------------------
@st.cache_data(ttl=600)  # Cache for 10 minutes
def query_table(table_name: str) -> pd.DataFrame:
    """Query a table from Postgres with caching"""
    import psycopg2
    try:
        conn = psycopg2.connect(
            host=ETL_PG_HOST,
            port=ETL_PG_PORT,
            database=ETL_PG_DB,
            user=ETL_PG_USER,
            password=ETL_PG_PASSWORD
        )
        cursor = conn.cursor()
        cursor.execute(f'SELECT * FROM {table_name}')
        columns = [desc[0] for desc in cursor.description]
        rows = cursor.fetchall()
        df = pd.DataFrame(rows, columns=columns)
        cursor.close()
        conn.close()
        return df
    except Exception as e:
        st.error(f"Error querying {table_name}: {e}")
        return pd.DataFrame()

@st.cache_data(ttl=600)
def query_sql(sql: str) -> pd.DataFrame:
    """Execute custom SQL query with caching"""
    import psycopg2
    try:
        conn = psycopg2.connect(
            host=ETL_PG_HOST,
            port=ETL_PG_PORT,
            database=ETL_PG_DB,
            user=ETL_PG_USER,
            password=ETL_PG_PASSWORD
        )
        cursor = conn.cursor()
        cursor.execute(sql)
        columns = [desc[0] for desc in cursor.description]
        rows = cursor.fetchall()
        df = pd.DataFrame(rows, columns=columns)
        cursor.close()
        conn.close()
        return df
    except Exception as e:
        st.error(f"Error executing query: {e}")
        return pd.DataFrame()

# ----------------------------
# Main Dashboard
# ----------------------------
def main():
    # Initialize session state for filters and drill-down
    if 'selected_ticker' not in st.session_state:
        st.session_state.selected_ticker = None
    if 'selected_sector' not in st.session_state:
        st.session_state.selected_sector = None
    if 'drill_down_data' not in st.session_state:
        st.session_state.drill_down_data = None
    
    # Header
    st.title("📊 Stock Portfolio Analytics Dashboard")
    st.markdown("Real-time analytics from Spark processing pipeline")
    
    # Sidebar with Filters and Controls
    with st.sidebar:
        st.header("🎛️ Dashboard Controls")
        
        # Refresh button
        if st.button("🔄 Refresh Data"):
            st.cache_data.clear()
            st.rerun()
        
        st.markdown("---")
        
        # FILTERS SECTION
        st.header("🔍 Filters")
        
        # Get available options for filters
        filter_options_sql = """
        SELECT DISTINCT 
            stock_ticker,
            stock_sector
        FROM final_stocks_decoded
        WHERE stock_ticker IS NOT NULL AND stock_ticker != ''
            AND stock_sector IS NOT NULL AND stock_sector != ''
        """
        df_filter_options = query_sql(filter_options_sql)
        
        # Date range filter
        st.subheader("📅 Date Range")
        date_sql = "SELECT MIN(DATE(timestamp)) as min_date, MAX(DATE(timestamp)) as max_date FROM final_stocks_decoded"
        df_dates = query_sql(date_sql)
        
        if not df_dates.empty:
            min_date = pd.to_datetime(df_dates['min_date'].iloc[0]).date()
            max_date = pd.to_datetime(df_dates['max_date'].iloc[0]).date()
            
            col1, col2 = st.columns(2)
            with col1:
                start_date = st.date_input("From", min_date, min_value=min_date, max_value=max_date)
            with col2:
                end_date = st.date_input("To", max_date, min_value=min_date, max_value=max_date)
        else:
            start_date = None
            end_date = None
        
        # Stock ticker filter
        st.subheader("📈 Stock Tickers")
        if not df_filter_options.empty:
            all_tickers = sorted(df_filter_options['stock_ticker'].unique().tolist())
            selected_tickers = st.multiselect(
                "Select tickers (leave empty for all)",
                options=all_tickers,
                default=[]
            )
        else:
            selected_tickers = []
        
        # Sector filter
        st.subheader("🏢 Sectors")
        if not df_filter_options.empty:
            all_sectors = sorted(df_filter_options['stock_sector'].unique().tolist())
            selected_sectors = st.multiselect(
                "Select sectors (leave empty for all)",
                options=all_sectors,
                default=[]
            )
        else:
            selected_sectors = []
        
        # Build WHERE clause based on filters
        filter_conditions = []
        
        if start_date and end_date:
            filter_conditions.append(f"DATE(timestamp) BETWEEN '{start_date}' AND '{end_date}'")
        
        if selected_tickers:
            tickers_str = "', '".join(selected_tickers)
            filter_conditions.append(f"stock_ticker IN ('{tickers_str}')")
        
        if selected_sectors:
            sectors_str = "', '".join(selected_sectors)
            filter_conditions.append(f"stock_sector IN ('{sectors_str}')")
        
        # Create filter clause
        filter_clause = " AND " + " AND ".join(filter_conditions) if filter_conditions else ""
        
        # Show active filters
        if filter_conditions:
            st.success(f"✅ {len(filter_conditions)} filter(s) active")
        else:
            st.info("ℹ️ No filters applied")
        
        if st.button("🗑️ Clear All Filters"):
            st.rerun()
        
        st.markdown("---")
    
    # ----------------------------
    # OVERVIEW SECTION
    # ----------------------------
    st.header("📈 Portfolio Overview")
    
    # Quick stats from decoded table with filters
    overview_sql = f"""
    SELECT *
    FROM final_stocks_decoded
    WHERE 1=1 {filter_clause}
    """
    final_stocks = query_sql(overview_sql) if filter_conditions else query_table('final_stocks_decoded')
    
    if not final_stocks.empty:
            col1, col2, col3, col4 = st.columns(4)
            
            with col1:
                total_transactions = len(final_stocks)
                st.metric("Total Transactions", f"{total_transactions:,}")
            
            with col2:
                unique_customers = final_stocks['customer_id'].nunique()
                st.metric("Unique Customers", f"{unique_customers:,}")
            
            with col3:
                total_volume = final_stocks['quantity'].sum()
                st.metric("Total Volume Traded", f"{total_volume:,.0f}")
            
            with col4:
                total_amount = final_stocks['total_trade_amount'].sum()
                st.metric("Total Trade Amount", f"${total_amount:,.2f}")
    else:
        st.warning("No data available in final_stocks_decoded table")
    
    st.markdown("---")
    
    # Visualization 1: Trading Volume by Stock Ticker
    st.subheader("1. Trading Volume by Stock Ticker")
    
    volume_sql = f"""
    SELECT 
        stock_ticker as ticker,
        SUM(quantity) as total_trading_volume
    FROM final_stocks_decoded
    WHERE stock_ticker IS NOT NULL AND stock_ticker != '' {filter_clause}
    GROUP BY stock_ticker
    ORDER BY total_trading_volume DESC
    """
    df_vol = query_sql(volume_sql)
        
    if not df_vol.empty:
        fig = px.bar(
            df_vol,
            x='ticker',
            y='total_trading_volume',
            title='Total Trading Volume by Stock Ticker (Click bar for details)',
            labels={'ticker': 'Stock Ticker', 'total_trading_volume': 'Total Volume'},
            color='total_trading_volume',
            color_continuous_scale='Blues'
        )
        fig.update_layout(height=500, clickmode='event+select')
        
        selected_points = st.plotly_chart(fig, use_container_width=True, on_select="rerun", key="vol_chart")
        
        # Drill-down on click
        if selected_points and 'selection' in selected_points and selected_points['selection']['points']:
            selected_idx = selected_points['selection']['points'][0]['point_index']
            selected_ticker = df_vol.iloc[selected_idx]['ticker']
            
            st.info(f"📊 Detailed view for: **{selected_ticker}**")
            
            detail_sql = f"""
            SELECT 
                DATE(timestamp) as trade_date,
                transaction_type_label,
                COUNT(*) as transactions,
                SUM(quantity) as volume,
                AVG(stock_price) as avg_price
            FROM final_stocks_decoded
            WHERE stock_ticker = '{selected_ticker}' {filter_clause}
            GROUP BY DATE(timestamp), transaction_type_label
            ORDER BY trade_date
            """
            df_detail = query_sql(detail_sql)
            
            if not df_detail.empty:
                df_detail['trade_date'] = pd.to_datetime(df_detail['trade_date'])
                fig_detail = px.line(
                    df_detail,
                    x='trade_date',
                    y='volume',
                    color='transaction_type_label',
                    title=f'Daily Volume for {selected_ticker}',
                    markers=True
                )
                st.plotly_chart(fig_detail, use_container_width=True)
        
        # Show data table
        with st.expander("📊 View Data Table"):
            st.dataframe(df_vol, use_container_width=True)
    else:
        st.warning("No data available")

    st.markdown("---")
    
    # ----------------------------
    # SECTOR ANALYSIS SECTION
    # ----------------------------
    st.header("🏢 Sector Analysis")
    
    # Visualization 2: Average Stock Price by Sector
    st.subheader("2. Average Stock Price by Sector")
    
    sector_price_sql = f"""
    SELECT 
        stock_sector as sector,
        AVG(stock_price) as average_stock_price,
        COUNT(*) as transaction_count
    FROM final_stocks_decoded
    WHERE stock_sector IS NOT NULL AND stock_sector != '' {filter_clause}
    GROUP BY stock_sector
    ORDER BY average_stock_price DESC
    """
    df_sector = query_sql(sector_price_sql)
        
    if not df_sector.empty:
        fig = px.bar(
            df_sector,
            x='sector',
            y='average_stock_price',
            title='Average Stock Price by Sector (Click for details)',
            labels={'sector': 'Sector', 'average_stock_price': 'Average Price ($)'},
            color='average_stock_price',
            color_continuous_scale='Viridis'
        )
        fig.update_layout(height=500, clickmode='event+select')
        
        selected_points = st.plotly_chart(fig, use_container_width=True, on_select="rerun", key="sector_chart")
        
        # Drill-down on sector click
        if selected_points and 'selection' in selected_points and selected_points['selection']['points']:
            selected_idx = selected_points['selection']['points'][0]['point_index']
            selected_sector = df_sector.iloc[selected_idx]['sector']
            
            st.info(f"📊 Top stocks in **{selected_sector}** sector")
            
            sector_detail_sql = f"""
            SELECT 
                stock_ticker,
                AVG(stock_price) as avg_price,
                SUM(quantity) as total_volume,
                COUNT(*) as transactions
            FROM final_stocks_decoded
            WHERE stock_sector = '{selected_sector}' {filter_clause}
            GROUP BY stock_ticker
            ORDER BY total_volume DESC
            LIMIT 10
            """
            df_sector_detail = query_sql(sector_detail_sql)
            
            if not df_sector_detail.empty:
                fig_detail = px.bar(
                    df_sector_detail,
                    x='stock_ticker',
                    y='total_volume',
                    title=f'Top 10 Stocks by Volume in {selected_sector}',
                    color='avg_price',
                    color_continuous_scale='Viridis'
                )
                st.plotly_chart(fig_detail, use_container_width=True)
        
        # Show data table
        with st.expander("📊 View Data Table"):
            st.dataframe(df_sector, use_container_width=True)
    else:
        st.warning("No data available")
    
    st.markdown("---")
    
    # Time series analysis: Sector price trends over time
    st.subheader("Sector Price Trends Over Time")
    
    # Time period selector
    time_period = st.selectbox(
        "Select Time Aggregation:",
        options=["Daily", "Weekly", "Monthly"],
        index=0,
        key="sector_time_period"
    )
    
    # Build SQL query based on selected period
    if time_period == "Daily":
        date_group = "DATE(timestamp)"
        date_label = "Daily"
    elif time_period == "Weekly":
        date_group = "DATE_TRUNC('week', timestamp::timestamp)"
        date_label = "Weekly"
    else:  # Monthly
        date_group = "DATE_TRUNC('month', timestamp::timestamp)"
        date_label = "Monthly"
    
    sector_time_sql = f"""
    SELECT 
        {date_group} as trade_date,
        stock_sector,
        AVG(stock_price) as avg_price
    FROM final_stocks_decoded
    WHERE stock_sector != '' AND stock_sector IS NOT NULL {filter_clause}
    GROUP BY {date_group}, stock_sector
    ORDER BY trade_date, stock_sector
    """
    df_sector_time = query_sql(sector_time_sql)
    
    if not df_sector_time.empty:
        # Convert trade_date to datetime
        df_sector_time['trade_date'] = pd.to_datetime(df_sector_time['trade_date'])
        
        fig = px.line(
            df_sector_time,
            x='trade_date',
            y='avg_price',
            color='stock_sector',
            title=f'{date_label} Average Stock Price by Sector',
            labels={
                'trade_date': 'Date',
                'avg_price': 'Average Price ($)',
                'stock_sector': 'Sector'
            },
            markers=True
        )
        fig.update_layout(
            height=500,
            hovermode='x unified',
            legend=dict(
                orientation="v",
                yanchor="top",
                y=1,
                xanchor="left",
                x=1.01
            )
        )
        fig.update_traces(line=dict(width=2.5))
        
        st.plotly_chart(fig, use_container_width=True)
        
        # Show data summary
        with st.expander("📊 View Time Series Data"):
            st.dataframe(df_sector_time, use_container_width=True)
    else:
        st.warning("No sector price time series data available")
    
    st.markdown("---")
    
    # Visualization 3: Buy vs Sell Transactions (from decoded table)
    st.subheader("3. Buy vs Sell Transactions")
    
    buysell_sql = f"""
    SELECT 
        transaction_type_label,
        COUNT(*) as transaction_count,
        SUM(total_trade_amount) as total_amount,
        AVG(total_trade_amount) as avg_amount
    FROM final_stocks_decoded
    WHERE transaction_type_label IS NOT NULL AND transaction_type_label != '' {filter_clause}
    GROUP BY transaction_type_label
    ORDER BY transaction_type_label
    """
    df_buysell = query_sql(buysell_sql)
    
    if not df_buysell.empty:
        col1, col2 = st.columns(2)
        
        with col1:
            # Pie chart for transaction counts
            fig = px.pie(
                df_buysell,
                values='transaction_count',
                names='transaction_type_label',
                title='Transaction Count: Buy vs Sell',
                color_discrete_sequence=['#00CC96', '#EF553B']
            )
            fig.update_traces(textposition='inside', textinfo='percent+label')
            st.plotly_chart(fig, use_container_width=True)
        
        with col2:
            # Bar chart for total amounts
            fig = px.bar(
                df_buysell,
                x='transaction_type_label',
                y='total_amount',
                title='Total Trade Amount: Buy vs Sell',
                labels={'transaction_type_label': 'Transaction Type', 'total_amount': 'Total Amount ($)'},
                color='transaction_type_label',
                color_discrete_sequence=['#00CC96', '#EF553B']
            )
            st.plotly_chart(fig, use_container_width=True)
        
        # Metrics
        metric_cols = st.columns(len(df_buysell))
        for idx, row in df_buysell.iterrows():
            with metric_cols[idx]:
                st.metric(
                    f"{row['transaction_type_label']} Transactions",
                    f"{row['transaction_count']:,}",
                    delta=f"Avg: ${row['avg_amount']:,.2f}"
                )
        
        # Show data table
        with st.expander("📊 View Transaction Details"):
            st.dataframe(df_buysell, use_container_width=True)
        
        # Time series: Buy vs Sell over time
        st.subheader("Buy vs Sell Trends Over Time")
        
        # Time period selector
        buysell_time_period = st.selectbox(
            "Select Time Aggregation:",
            options=["Daily", "Weekly", "Monthly"],
            index=0,
            key="buysell_time_period"
        )
        
        # Build SQL query based on selected period
        if buysell_time_period == "Daily":
            date_group_buysell = "DATE(timestamp)"
            date_label_buysell = "Daily"
        elif buysell_time_period == "Weekly":
            date_group_buysell = "DATE_TRUNC('week', timestamp::timestamp)"
            date_label_buysell = "Weekly"
        else:  # Monthly
            date_group_buysell = "DATE_TRUNC('month', timestamp::timestamp)"
            date_label_buysell = "Monthly"
        
        buysell_time_sql = f"""
        SELECT 
            {date_group_buysell} as trade_date,
            transaction_type_label,
            COUNT(*) as transaction_count,
            SUM(total_trade_amount) as total_amount
        FROM final_stocks_decoded
        WHERE transaction_type_label IS NOT NULL AND transaction_type_label != '' {filter_clause}
        GROUP BY {date_group_buysell}, transaction_type_label
        ORDER BY trade_date, transaction_type_label
        """
        df_buysell_time = query_sql(buysell_time_sql)
        
        if not df_buysell_time.empty:
            # Convert trade_date to datetime
            df_buysell_time['trade_date'] = pd.to_datetime(df_buysell_time['trade_date'])
            
            col1, col2 = st.columns(2)
            
            with col1:
                # Line chart for transaction counts
                fig = px.line(
                    df_buysell_time,
                    x='trade_date',
                    y='transaction_count',
                    color='transaction_type_label',
                    title=f'{date_label_buysell} Transaction Count: Buy vs Sell',
                    labels={
                        'trade_date': 'Date',
                        'transaction_count': 'Transaction Count',
                        'transaction_type_label': 'Type'
                    },
                    markers=True,
                    color_discrete_sequence=['#00CC96', '#EF553B']
                )
                fig.update_layout(
                    height=400,
                    hovermode='x unified',
                    legend=dict(title="Transaction Type")
                )
                fig.update_traces(line=dict(width=2.5))
                st.plotly_chart(fig, use_container_width=True)
            
            with col2:
                # Line chart for total amounts
                fig = px.line(
                    df_buysell_time,
                    x='trade_date',
                    y='total_amount',
                    color='transaction_type_label',
                    title=f'{date_label_buysell} Trade Amount: Buy vs Sell',
                    labels={
                        'trade_date': 'Date',
                        'total_amount': 'Total Amount ($)',
                        'transaction_type_label': 'Type'
                    },
                    markers=True,
                    color_discrete_sequence=['#00CC96', '#EF553B']
                )
                fig.update_layout(
                    height=400,
                    hovermode='x unified',
                    legend=dict(title="Transaction Type")
                )
                fig.update_traces(line=dict(width=2.5))
                st.plotly_chart(fig, use_container_width=True)
            
            # Show data summary
            with st.expander("📊 View Time Series Data"):
                st.dataframe(df_buysell_time, use_container_width=True)
        else:
            st.warning("No buy/sell time series data available")
        
        st.markdown("---")
        # Trading Activity by Day of Week
        st.subheader("4. Trading Activity by Day of Week")
        df_weekday = query_table('spark_analytics_5')
        
        if not df_weekday.empty:
            # Transform from wide to long format
            weekdays = ['Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday']
            amounts = [df_weekday[day].iloc[0] for day in weekdays]
            
            df_weekday_long = pd.DataFrame({
                'Day': weekdays,
                'Total Trade Amount': amounts
            })
            
            fig = px.bar(
                df_weekday_long,
                x='Day',
                y='Total Trade Amount',
                title='Total Trade Amount by Day of Week',
                labels={'Total Trade Amount': 'Total Amount ($)'},
                color='Total Trade Amount',
                color_continuous_scale='Teal'
            )
            fig.update_layout(height=400)
            st.plotly_chart(fig, use_container_width=True)
            
            # Show totals
            with st.expander("📊 View Weekday Totals"):
                st.dataframe(df_weekday_long, use_container_width=True)
        else:
            st.warning("No weekday activity data available")
    else:
        st.warning("No buy/sell transaction data available")
    
    st.markdown("---")
    
    # ----------------------------
    # CUSTOMER INSIGHTS SECTION
    # ----------------------------
    st.header("👥 Customer Insights")
    
    # Visualization 5: Customer Transaction Distribution
    st.subheader("5. Customer Transaction Distribution")
    
    customer_dist_sql = f"""
    SELECT customer_id, COUNT(*) as transaction_count
    FROM final_stocks_decoded
    WHERE 1=1 {filter_clause}
    GROUP BY customer_id
    ORDER BY transaction_count DESC
    """
    df_cust_dist = query_sql(customer_dist_sql)
    
    if not df_cust_dist.empty:
        # Create bins for transaction counts
        bins = [0, 1, 5, 10, 20, 50, 100, float('inf')]
        labels = ['1', '2-5', '6-10', '11-20', '21-50', '51-100', '100+']
        
        df_cust_dist['transaction_range'] = pd.cut(
            df_cust_dist['transaction_count'], 
            bins=bins, 
            labels=labels,
            right=True
        )
        
        # Count customers in each bin
        bin_counts = df_cust_dist['transaction_range'].value_counts().sort_index()
        
        fig = px.bar(
            x=bin_counts.index,
            y=bin_counts.values,
            title='Distribution of Transactions per Customer',
            labels={'x': 'Transaction Range', 'y': 'Number of Customers'},
            color=bin_counts.values,
            color_continuous_scale='Reds'
        )
        fig.update_layout(
            height=400,
            xaxis_title="Transaction Range",
            yaxis_title="Number of Customers",
            showlegend=False
        )
        
        st.plotly_chart(fig, use_container_width=True)
        
        # Show statistics
        col1, col2, col3, col4 = st.columns(4)
        with col1:
            st.metric("Total Customers", f"{len(df_cust_dist):,}")
        with col2:
            st.metric("Median Transactions", f"{df_cust_dist['transaction_count'].median():.0f}")
        with col3:
            st.metric("Average Transactions", f"{df_cust_dist['transaction_count'].mean():.1f}")
        with col4:
            st.metric("Max Transactions", f"{df_cust_dist['transaction_count'].max():.0f}")
    else:
        st.warning("No customer distribution data available")
    
    st.markdown("---")
    
    # Visualization 6: Top 10 Customers by Trade Amount
    st.subheader("6. Top 10 Customers by Trade Amount")
    
    top_customers_sql = f"""
    SELECT customer_id, SUM(total_trade_amount) as total_amount
    FROM final_stocks_decoded
    WHERE 1=1 {filter_clause}
    GROUP BY customer_id
    ORDER BY total_amount DESC
    LIMIT 10
    """
    df_top_cust = query_sql(top_customers_sql)
    
    if not df_top_cust.empty:
        # Convert customer_id to string for discrete x-axis
        df_top_cust['customer_id'] = df_top_cust['customer_id'].astype(str)
        
        fig = px.bar(
            df_top_cust,
            x='customer_id',
            y='total_amount',
            title='Top 10 Customers by Total Trade Amount (Click for details)',
            labels={'customer_id': 'Customer ID', 'total_amount': 'Total Trade Amount ($)'},
            color='total_amount',
            color_continuous_scale='Oranges'
        )
        fig.update_layout(height=400, clickmode='event+select')
        fig.update_xaxes(type='category')
        
        selected_points = st.plotly_chart(fig, use_container_width=True, on_select="rerun", key="customer_chart")
        
        # Drill-down on customer click
        if selected_points and 'selection' in selected_points and selected_points['selection']['points']:
            selected_idx = selected_points['selection']['points'][0]['point_index']
            selected_customer = df_top_cust.iloc[selected_idx]['customer_id']
            
            st.info(f"📊 Transaction history for Customer **{selected_customer}**")
            
            customer_detail_sql = f"""
            SELECT 
                DATE(timestamp) as trade_date,
                stock_ticker,
                transaction_type_label,
                quantity,
                stock_price,
                total_trade_amount
            FROM final_stocks_decoded
            WHERE customer_id = {selected_customer} {filter_clause}
            ORDER BY timestamp DESC
            LIMIT 50
            """
            df_customer_detail = query_sql(customer_detail_sql)
            
            if not df_customer_detail.empty:
                st.dataframe(df_customer_detail, use_container_width=True, height=300)
    else:
        st.warning("No top customers data available")
    
    st.markdown("---")
    
    # ----------------------------
    # ADVANCED VISUALIZATIONS SECTION
    # ----------------------------
    st.header("🔬 Advanced Visualizations")
    
    # Visualization 3: Sector Comparison Dashboard
    st.subheader("3. Sector Comparison Dashboard")
    
    sector_comparison_sql = f"""
    SELECT 
        stock_sector,
        COUNT(*) as transaction_count,
        SUM(quantity) as total_volume,
        AVG(stock_price) as avg_price,
        SUM(total_trade_amount) as total_amount
    FROM final_stocks_decoded
    WHERE stock_sector != '' AND stock_sector IS NOT NULL {filter_clause}
    GROUP BY stock_sector
    ORDER BY total_amount DESC
    """
    df_sector_comp = query_sql(sector_comparison_sql)
    
    if not df_sector_comp.empty:
        # Normalize data for better comparison
        df_sector_comp['norm_transactions'] = df_sector_comp['transaction_count'] / df_sector_comp['transaction_count'].max()
        df_sector_comp['norm_volume'] = df_sector_comp['total_volume'] / df_sector_comp['total_volume'].max()
        df_sector_comp['norm_amount'] = df_sector_comp['total_amount'] / df_sector_comp['total_amount'].max()
        
        # Create grouped bar chart
        fig = go.Figure()
        
        fig.add_trace(go.Bar(
            name='Transactions',
            x=df_sector_comp['stock_sector'],
            y=df_sector_comp['norm_transactions'],
            marker_color='#636EFA'
        ))
        
        fig.add_trace(go.Bar(
            name='Volume',
            x=df_sector_comp['stock_sector'],
            y=df_sector_comp['norm_volume'],
            marker_color='#EF553B'
        ))
        
        fig.add_trace(go.Bar(
            name='Trade Amount',
            x=df_sector_comp['stock_sector'],
            y=df_sector_comp['norm_amount'],
            marker_color='#00CC96'
        ))
        
        fig.update_layout(
            title='Normalized Sector Comparison: Transactions, Volume & Trade Amount',
            xaxis_title='Sector',
            yaxis_title='Normalized Value (0-1)',
            barmode='group',
            height=450,
            legend=dict(
                orientation="h",
                yanchor="bottom",
                y=1.02,
                xanchor="right",
                x=1
            )
        )
        
        st.plotly_chart(fig, use_container_width=True)
        
        # Show raw data
        with st.expander("📊 View Detailed Sector Metrics"):
            st.dataframe(df_sector_comp[['stock_sector', 'transaction_count', 'total_volume', 'avg_price', 'total_amount']], use_container_width=True)
    else:
        st.warning("No sector comparison data available")
    
    st.markdown("---")
    
    # Visualization 4: Holiday vs Non-Holiday Trading Patterns
    st.subheader("4. Holiday vs Non-Holiday Trading Patterns")
    
    holiday_sql = f"""
    SELECT 
        is_holiday_label,
        transaction_type_label,
        COUNT(*) as transaction_count,
        AVG(total_trade_amount) as avg_trade_amount,
        SUM(quantity) as total_volume
    FROM final_stocks_decoded
    WHERE is_holiday_label IS NOT NULL AND is_holiday_label != ''
        AND transaction_type_label IS NOT NULL AND transaction_type_label != '' {filter_clause}
    GROUP BY is_holiday_label, transaction_type_label
    ORDER BY is_holiday_label, transaction_type_label
    """
    df_holiday = query_sql(holiday_sql)
    
    if not df_holiday.empty:
        col1, col2 = st.columns(2)
        
        with col1:
            # Transaction count comparison
            fig = px.bar(
                df_holiday,
                x='is_holiday_label',
                y='transaction_count',
                color='transaction_type_label',
                title='Transaction Count: Holiday vs Non-Holiday',
                labels={'is_holiday_label': 'Day Type', 'transaction_count': 'Transaction Count'},
                barmode='group',
                color_discrete_sequence=['#00CC96', '#EF553B']
            )
            fig.update_layout(height=400)
            st.plotly_chart(fig, use_container_width=True)
        
        with col2:
            # Average trade amount comparison
            fig = px.bar(
                df_holiday,
                x='is_holiday_label',
                y='avg_trade_amount',
                color='transaction_type_label',
                title='Average Trade Amount: Holiday vs Non-Holiday',
                labels={'is_holiday_label': 'Day Type', 'avg_trade_amount': 'Avg Trade Amount ($)'},
                barmode='group',
                color_discrete_sequence=['#00CC96', '#EF553B']
            )
            fig.update_layout(height=400)
            st.plotly_chart(fig, use_container_width=True)
        
        # Summary metrics
        st.subheader("Key Insights")
        holiday_data = df_holiday[df_holiday['is_holiday_label'] == 'Holiday']
        regular_data = df_holiday[df_holiday['is_holiday_label'] == 'Regular Day']
        
        col1, col2, col3 = st.columns(3)
        with col1:
            holiday_total = holiday_data['transaction_count'].sum()
            regular_total = regular_data['transaction_count'].sum()
            st.metric("Holiday Transactions", f"{holiday_total:,}", 
                     delta=f"{((holiday_total/regular_total - 1) * 100):.1f}% vs Regular" if regular_total > 0 else None)
        
        with col2:
            holiday_avg = holiday_data['avg_trade_amount'].mean()
            regular_avg = regular_data['avg_trade_amount'].mean()
            st.metric("Avg Holiday Trade", f"${holiday_avg:,.2f}",
                     delta=f"{((holiday_avg/regular_avg - 1) * 100):.1f}% vs Regular" if regular_avg > 0 else None)
        
        with col3:
            holiday_vol = holiday_data['total_volume'].sum()
            regular_vol = regular_data['total_volume'].sum()
            st.metric("Holiday Volume", f"{holiday_vol:,.0f}",
                     delta=f"{((holiday_vol/regular_vol - 1) * 100):.1f}% vs Regular" if regular_vol > 0 else None)
    else:
        st.warning("No holiday trading pattern data available")
    
    st.markdown("---")
    
    # Visualization 5: Stock Liquidity Tier Analysis
    st.subheader("5. Stock Liquidity Tier Analysis")
    
    # Time period selector
    liquidity_time_period = st.selectbox(
        "Select Time Aggregation:",
        options=["Daily", "Weekly", "Monthly"],
        index=0,
        key="liquidity_time_period"
    )
    
    # Build SQL query based on selected period
    if liquidity_time_period == "Daily":
        date_group_liq = "DATE(timestamp)"
        date_label_liq = "Daily"
    elif liquidity_time_period == "Weekly":
        date_group_liq = "DATE_TRUNC('week', timestamp::timestamp)"
        date_label_liq = "Weekly"
    else:  # Monthly
        date_group_liq = "DATE_TRUNC('month', timestamp::timestamp)"
        date_label_liq = "Monthly"
    
    liquidity_sql = f"""
    SELECT 
        {date_group_liq} as trade_date,
        stock_ticker,
        SUM(quantity) as daily_volume
    FROM final_stocks_decoded
    WHERE stock_ticker != '' AND stock_ticker IS NOT NULL {filter_clause}
    GROUP BY {date_group_liq}, stock_ticker
    ORDER BY trade_date
    """
    df_liquidity = query_sql(liquidity_sql)
    
    if not df_liquidity.empty:
        # Calculate average volume per stock to determine tiers
        avg_volumes = df_liquidity.groupby('stock_ticker')['daily_volume'].mean()
        
        # Define liquidity tiers based on volume quartiles
        q33 = avg_volumes.quantile(0.33)
        q66 = avg_volumes.quantile(0.66)
        
        def assign_tier(ticker):
            avg_vol = avg_volumes.get(ticker, 0)
            if avg_vol >= q66:
                return 'High Liquidity'
            elif avg_vol >= q33:
                return 'Medium Liquidity'
            else:
                return 'Low Liquidity'
        
        df_liquidity['liquidity_tier'] = df_liquidity['stock_ticker'].apply(assign_tier)
        df_liquidity['trade_date'] = pd.to_datetime(df_liquidity['trade_date'])
        
        # Aggregate by date and tier
        df_tier_agg = df_liquidity.groupby(['trade_date', 'liquidity_tier'])['daily_volume'].sum().reset_index()
        
        # Create stacked area chart
        fig = px.area(
            df_tier_agg,
            x='trade_date',
            y='daily_volume',
            color='liquidity_tier',
            title=f'{date_label_liq} Stock Trading Volume by Liquidity Tier',
            labels={'trade_date': 'Date', 'daily_volume': 'Trading Volume', 'liquidity_tier': 'Liquidity Tier'},
            color_discrete_map={
                'High Liquidity': '#00CC96',
                'Medium Liquidity': '#FFA15A',
                'Low Liquidity': '#EF553B'
            }
        )
        
        fig.update_layout(
            height=450,
            hovermode='x unified',
            legend=dict(
                orientation="h",
                yanchor="bottom",
                y=1.02,
                xanchor="right",
                x=1
            )
        )
        
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.warning("No liquidity tier data available")

# ----------------------------
# Run Dashboard
# ----------------------------
if __name__ == "__main__":
    main()
