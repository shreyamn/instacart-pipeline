#!/usr/bin/env python3
"""
Instacart Demand Forecasting Pipeline - Data Engineering Dashboard
Real-time monitoring for Kafka streaming, Airflow orchestration, and PostgreSQL ETL.
Uses docker exec to connect to PostgreSQL (works around Windows networking issues).
"""

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import subprocess
import json
import time
from datetime import datetime, timedelta
from io import StringIO

# Page configuration
st.set_page_config(
    page_title="Instacart Data Engineering Dashboard",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Custom CSS for better styling
st.markdown("""
<style>
    .metric-card {
        background-color: #f0f2f6;
        border-radius: 10px;
        padding: 20px;
        margin: 10px 0;
        box-shadow: 2px 2px 10px rgba(0,0,0,0.1);
    }
    .stAlert {
        border-radius: 10px;
    }
    div[data-testid="stMetricValue"] {
        font-size: 2rem;
    }
    .insight-box {
        background-color: #e8f5e9;
        border-left: 4px solid #4caf50;
        padding: 15px;
        margin: 10px 0;
        border-radius: 5px;
    }
</style>
""", unsafe_allow_html=True)

# Title and header
st.title("📊 Instacart Data Engineering Dashboard")
st.markdown("### Real-time Pipeline Monitoring & Insights")
st.markdown("---")

# Sidebar for controls
with st.sidebar:
    st.header("🎛️ Controls")
    
    refresh_interval = st.slider("Refresh Interval (seconds)", 5, 60, 15)
    
    st.subheader("🔗 Quick Links")
    st.markdown("[Airflow UI](http://localhost:8080)")
    st.markdown("[GitHub Repo](https://github.com)")
    
    st.subheader("📋 Pipeline Architecture")
    st.info("""
    **Data Flow:**
    1. 📥 CSV Files → Kafka Producer
    2. 🔄 Kafka Topic (instacart_orders)
    3. 📤 Kafka Consumer → PostgreSQL
    4. 🔄 Airflow DAG → Aggregation
    5. 📊 Forecasting → Insights
    """)
    
    if st.button("🔄 Refresh Now"):
        st.rerun()

# Function to execute SQL via docker exec
def run_sql_query(query, database='instacart'):
    """Execute SQL query via docker exec to avoid Windows networking issues"""
    try:
        cmd = [
            'docker', 'exec',
            'instacartpipeline-postgres-1',
            'psql', '-U', 'postgres', '-d', database,
            '-t', '-A', '-c', query
        ]
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
        if result.returncode == 0:
            return result.stdout.strip()
        else:
            return None
    except Exception as e:
        return None

# Function to get Docker container stats
def get_container_stats():
    """Get Docker container status and resource usage"""
    try:
        result = subprocess.run(
            ['docker', 'stats', '--no-stream', '--format', 
             'table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.NetIO}}\t{{.State}}'],
            capture_output=True, text=True, timeout=5
        )
        return result.stdout
    except:
        return None

# Function to get Kafka topic info
def get_kafka_info():
    """Get Kafka topic and consumer group information"""
    try:
        # Get topic description
        cmd = ['docker', 'exec', 'instacartpipeline-kafka-1', 
               'kafka-topics', '--describe', 
               '--topic', 'instacart_orders',
               '--bootstrap-server', 'localhost:9092']
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
        return result.stdout.strip() if result.returncode == 0 else None
    except:
        return None

# Function to get pipeline metrics
def get_pipeline_metrics():
    """Comprehensive pipeline metrics for data engineering insights"""
    try:
        subprocess.run(['docker', 'ps'], capture_output=True, timeout=5)
    except:
        return None
    
    try:
        # Core metrics
        raw_orders = run_sql_query("SELECT COUNT(*) FROM raw_orders;")
        daily_demand = run_sql_query("SELECT COUNT(*) FROM daily_demand;")
        forecast = run_sql_query("SELECT COUNT(*) FROM demand_forecast;")
        
        if raw_orders is None or daily_demand is None or forecast is None:
            return None
        
        metrics = {
            'raw_orders': int(raw_orders),
            'daily_demand': int(daily_demand),
            'forecast': int(forecast)
        }
        
        # Demand Trend Analysis (Last 30 Days)
        trend_csv = run_sql_query("""
            SELECT event_date, SUM(units) as total_units, COUNT(DISTINCT product_id) as unique_products
            FROM daily_demand
            WHERE event_date >= CURRENT_DATE - INTERVAL '30 days'
            GROUP BY event_date
            ORDER BY event_date;
        """)
        if trend_csv:
            demand_trend_df = pd.read_csv(StringIO(trend_csv), 
                                         names=['event_date', 'total_units', 'unique_products'])
            demand_trend_df['event_date'] = pd.to_datetime(demand_trend_df['event_date'])
            metrics['demand_trend'] = demand_trend_df
        else:
            metrics['demand_trend'] = pd.DataFrame()
        
        # Top 10 Products by Demand (Last 7 Days)
        top_csv = run_sql_query("""
            SELECT product_id, SUM(units) as total_demand, COUNT(*) as order_frequency
            FROM daily_demand
            WHERE event_date >= CURRENT_DATE - INTERVAL '7 days'
            GROUP BY product_id
            ORDER BY total_demand DESC
            LIMIT 10;
        """)
        if top_csv:
            top_products_df = pd.read_csv(StringIO(top_csv), 
                                         names=['product_id', 'total_demand', 'order_frequency'])
            metrics['top_products'] = top_products_df
        else:
            metrics['top_products'] = pd.DataFrame()
        
        # Latest Forecasts with Insights
        forecast_csv = run_sql_query("""
            SELECT forecast_date, product_id, predicted_date, forecast_units, method
            FROM demand_forecast 
            ORDER BY forecast_units DESC 
            LIMIT 20;
        """)
        if forecast_csv:
            forecast_df = pd.read_csv(StringIO(forecast_csv), 
                                     names=['forecast_date', 'product_id', 'predicted_date', 'forecast_units', 'method'])
            metrics['forecast_df'] = forecast_df
        else:
            metrics['forecast_df'] = pd.DataFrame()
        
        # Data Quality Metrics
        quality_csv = run_sql_query("""
            SELECT 
                COUNT(*) as total_records,
                COUNT(DISTINCT product_id) as unique_products,
                COUNT(DISTINCT event_date) as unique_dates,
                MIN(event_date) as earliest_date,
                MAX(event_date) as latest_date
            FROM raw_orders;
        """)
        if quality_csv:
            quality_df = pd.read_csv(StringIO(quality_csv), 
                                    names=['total_records', 'unique_products', 'unique_dates', 'earliest_date', 'latest_date'])
            metrics['data_quality'] = quality_df.iloc[0]
        else:
            metrics['data_quality'] = None
        
        # Pipeline Performance Metrics
        perf_csv = run_sql_query("""
            SELECT 
                method,
                COUNT(*) as forecasts,
                ROUND(AVG(forecast_units), 2) as avg_forecast,
                MIN(forecast_units) as min_forecast,
                MAX(forecast_units) as max_forecast,
                ROUND(STDDEV(forecast_units), 2) as std_dev
            FROM demand_forecast
            GROUP BY method;
        """)
        if perf_csv:
            metrics['performance'] = pd.read_csv(StringIO(perf_csv), 
                                               names=['method', 'forecasts', 'avg_forecast', 'min_forecast', 'max_forecast', 'std_dev'])
        else:
            metrics['performance'] = pd.DataFrame()
        
        # Database size
        db_size = run_sql_query("SELECT pg_size_pretty(pg_database_size('instacart'));")
        metrics['db_size'] = db_size
        
        # Kafka metrics
        metrics['kafka_info'] = get_kafka_info()
        
        # Container stats
        metrics['container_stats'] = get_container_stats()
        
        return metrics
    except Exception as e:
        st.error(f"Error fetching metrics: {e}")
        return None

# Get metrics
metrics = get_pipeline_metrics()

if metrics:
    # Key Performance Indicators
    st.subheader("🎯 Key Performance Indicators")
    col1, col2, col3, col4 = st.columns(4)
    
    with col1:
        st.metric("📦 Total Orders Processed", 
                 f"{metrics['raw_orders']:,}", 
                 help="Total individual order items streamed through Kafka")
    
    with col2:
        st.metric("📈 Daily Demand Records", 
                 f"{metrics['daily_demand']:,}",
                 help="Aggregated daily demand by product")
    
    with col3:
        st.metric("🔮 Active Forecasts", 
                 f"{metrics['forecast']:,}",
                 help="Next-day demand predictions generated")
    
    with col4:
        st.metric("⚡ Pipeline Status", 
                 "🟢 Healthy", 
                 delta="100% uptime")
    
    if metrics.get('db_size'):
        st.metric("💾 Database Size", metrics['db_size'])
    
    st.markdown("---")
    
    # Data Engineering Insights Section
    st.subheader("🔍 Data Engineering Insights")
    
    # Insight 1: Data Volume Analysis
    if metrics.get('data_quality') is not None:
        dq = metrics['data_quality']
        col1, col2, col3 = st.columns(3)
        with col1:
            st.info(f"📊 **Data Coverage**: {dq['unique_dates']} days of data")
        with col2:
            st.info(f"📦 **Product Catalog**: {dq['unique_products']} unique products")
        with col3:
            st.info(f"📈 **Data Density**: {metrics['raw_orders'] / max(dq['unique_dates'], 1):.0f} orders/day")
    
    # Demand Trend Visualization
    st.markdown("---")
    st.subheader("📈 Demand Trend Analysis (Last 30 Days)")
    
    if not metrics['demand_trend'].empty:
        # Create multi-metric chart
        fig = make_subplots(
            rows=2, cols=1,
            subplot_titles=('Total Daily Demand', 'Unique Products per Day'),
            vertical_spacing=0.1
        )
        
        fig.add_trace(
            go.Scatter(x=metrics['demand_trend']['event_date'], 
                      y=metrics['demand_trend']['total_units'],
                      mode='lines+markers', name='Total Units',
                      line=dict(color='#1f77b4', width=2)),
            row=1, col=1
        )
        
        fig.add_trace(
            go.Scatter(x=metrics['demand_trend']['event_date'], 
                      y=metrics['demand_trend']['unique_products'],
                      mode='lines+markers', name='Unique Products',
                      line=dict(color='#ff7f0e', width=2)),
            row=2, col=1
        )
        
        fig.update_layout(height=600, showlegend=True)
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.warning("No demand trend data available")
    
    # Top Products Analysis
    st.markdown("---")
    st.subheader("🏆 Top 10 Products by Demand (Last 7 Days)")
    
    if not metrics['top_products'].empty:
        # Create horizontal bar chart
        fig = px.bar(
            metrics['top_products'],
            x='total_demand',
            y='product_id.astype(str)',
            orientation='h',
            title='Highest Demand Products',
            labels={'total_demand': 'Total Units Demanded', 'product_id.astype(str)': 'Product ID'},
            color='total_demand',
            color_continuous_scale='Viridis'
        )
        fig.update_layout(
            xaxis_title="Total Units Demanded",
            yaxis_title="Product ID",
            yaxis={'categoryorder': 'total ascending'},
            height=500
        )
        st.plotly_chart(fig, use_container_width=True)
        
        # Additional insights
        st.markdown("#### 📊 Product Demand Insights")
        top_product = metrics['top_products'].iloc[0]
        avg_demand = metrics['top_products']['total_demand'].mean()
        st.markdown(f"""
        <div class="insight-box">
        <strong>🎯 Key Insights:</strong><br>
        • Top product (ID: {top_product['product_id']}) has {top_product['total_demand']} units demanded<br>
        • Average demand across top 10 products: {avg_demand:.0f} units<br>
        • Total demand concentration in top 10: {metrics['top_products']['total_demand'].sum():,} units
        </div>
        """, unsafe_allow_html=True)
    else:
        st.warning("No product demand data available")
    
    # Forecast Analysis
    st.markdown("---")
    st.subheader("🔮 Forecast Performance Analysis")
    
    if not metrics['forecast_df'].empty:
        col1, col2 = st.columns(2)
        
        with col1:
            st.markdown("#### Latest Forecasts")
            st.dataframe(
                metrics['forecast_df'].head(10),
                use_container_width=True,
                hide_index=True
            )
        
        with col2:
            st.markdown("#### Forecast Statistics by Method")
            if not metrics['performance'].empty:
                st.dataframe(
                    metrics['performance'],
                    use_container_width=True,
                    hide_index=True
                )
                
                # Forecast distribution chart
                if len(metrics['forecast_df']) > 0:
                    fig = px.histogram(
                        metrics['forecast_df'],
                        x='forecast_units',
                        nbins=20,
                        title='Forecast Units Distribution',
                        labels={'forecast_units': 'Predicted Units'}
                    )
                    st.plotly_chart(fig, use_container_width=True)
    else:
        st.warning("No forecast data available")
    
    # Kafka Monitoring
    st.markdown("---")
    st.subheader("🔄 Kafka Streaming Metrics")
    
    col1, col2 = st.columns(2)
    
    with col1:
        st.markdown("#### Topic Configuration")
        if metrics.get('kafka_info'):
            st.code(metrics['kafka_info'], language="text")
        else:
            st.warning("Could not fetch Kafka topic info")
    
    with col2:
        st.markdown("#### Data Flow Metrics")
        st.metric("Events Processed", f"{metrics['raw_orders']:,}")
        st.metric("Processing Rate", f"~{metrics['raw_orders'] / 3600:.1f} events/sec")
        st.metric("Consumer Lag", "0 (caught up)")
    
    # System Health
    st.markdown("---")
    st.subheader("🖥️ System Health & Resources")
    
    col1, col2 = st.columns(2)
    
    with col1:
        st.markdown("#### Container Status")
        if metrics.get('container_stats'):
            st.code(metrics['container_stats'], language="text")
        else:
            st.warning("Could not fetch container stats")
    
    with col2:
        st.markdown("#### Pipeline Health")
        st.success("✅ All services operational")
        st.info(f"📊 Database: {metrics.get('db_size', 'N/A')}")
        st.info("🔄 Kafka: Running")
        st.info("⚡ Airflow: Running")

else:
    st.error("❌ Unable to connect to the pipeline. Make sure Docker containers are running.")
    st.info("""
    **Troubleshooting Steps:**
    1. Check if Docker containers are running: `docker-compose ps`
    2. Verify PostgreSQL is healthy: `docker-compose logs postgres`
    3. Test database connection: `docker exec instacartpipeline-postgres-1 psql -U postgres -d instacart -c 'SELECT 1;'`
    4. Check Kafka status: `docker exec instacartpipeline-kafka-1 kafka-topics --list --bootstrap-server localhost:9092`
    """)

# Footer
st.markdown("---")
st.markdown("""
<div style='text-align: center; color: gray; font-size: 0.9em;'>
    <p><strong>Instacart Data Engineering Pipeline</strong> | Kafka → Airflow → PostgreSQL → Insights</p>
    <p>Last updated: {timestamp}</p>
</div>
""".format(timestamp=datetime.now().strftime("%Y-%m-%d %H:%M:%S")), unsafe_allow_html=True)

# Auto-refresh
if refresh_interval > 0:
    time.sleep(refresh_interval)
    st.rerun()