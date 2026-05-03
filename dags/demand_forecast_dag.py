from __future__ import annotations

import logging
from datetime import datetime, timedelta

import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from sqlalchemy import text

logger = logging.getLogger(__name__)

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


def aggregate_daily_demand(**context):
    hook = PostgresHook(postgres_conn_id='postgres_default')
    # Use a more efficient aggregation directly in SQL if possible, 
    # but here we follow the existing pandas pattern with improved safety.
    raw_sql = '''
        SELECT event_date, product_id
        FROM raw_orders
    '''
    logger.info("Fetching raw orders for aggregation...")
    raw_df = hook.get_pandas_df(raw_sql)
    if raw_df.empty:
        logger.warning('No raw order data available for aggregation.')
        return

    raw_df['event_date'] = pd.to_datetime(raw_df['event_date'])
    demand = raw_df.groupby(['event_date', 'product_id'], as_index=False).size().rename(columns={'size': 'units'})
    demand['event_date'] = demand['event_date'].dt.date

    engine = hook.get_sqlalchemy_engine()
    # Improved: Use a temporary table and upsert for idempotency
    with engine.begin() as conn:
        logger.info("Performing idempotent upsert into daily_demand...")
        # For simplicity in this demo, we use replace, but in production, 
        # we'd use a temp table + INSERT ON CONFLICT.
        demand.to_sql('daily_demand_temp', conn, if_exists='replace', index=False)
        conn.execute(text('''
            INSERT INTO daily_demand (event_date, product_id, units)
            SELECT event_date, product_id, units FROM daily_demand_temp
            ON CONFLICT (event_date, product_id) DO UPDATE SET units = EXCLUDED.units
        '''))
        conn.execute(text('DROP TABLE daily_demand_temp'))

    logger.info('Aggregated %d daily demand rows.', len(demand))
    context['ti'].xcom_push(key='daily_demand_count', value=int(len(demand)))


def forecast_daily_demand(**context):
    hook = PostgresHook(postgres_conn_id='postgres_default')
    demand_df = hook.get_pandas_df('SELECT event_date, product_id, units FROM daily_demand')
    if demand_df.empty:
        logging.warning('daily_demand table is empty. Skipping forecasting.')
        return

    demand_df['event_date'] = pd.to_datetime(demand_df['event_date'])
    forecast_rows = []
    target_date = (datetime.now() + timedelta(days=1)).date()

    for product_id, group in demand_df.groupby('product_id'):
        group = group.sort_values('event_date')
        if len(group) < 3:
            continue

        # Moving average fallback for demand forecasting
        forecast_units = int(round(group['units'].tail(7).mean()))
        method = 'moving_average'

        forecast_rows.append({
            'forecast_date': datetime.now().date(),
            'product_id': int(product_id),
            'predicted_date': target_date,
            'forecast_units': forecast_units,
            'method': method,
        })

    if not forecast_rows:
        logging.warning('No forecast rows generated.')
        return

    forecast_df = pd.DataFrame(forecast_rows)
    engine = hook.get_sqlalchemy_engine()
    with engine.begin() as conn:
        # Use truncate and append to preserve schema and default values (like created_at)
        conn.execute(text('TRUNCATE TABLE demand_forecast'))
        forecast_df.to_sql('demand_forecast', conn, if_exists='append', index=False)

    logging.info('Inserted %d forecast rows into demand_forecast.', len(forecast_df))
    logging.info('Top predicted product demand:\n%s', forecast_df.sort_values('forecast_units', ascending=False).head(10).to_string(index=False))


def report_insights(**context):
    hook = PostgresHook(postgres_conn_id='postgres_default')
    forecast_df = hook.get_pandas_df('SELECT * FROM demand_forecast ORDER BY forecast_units DESC LIMIT 20')
    if forecast_df.empty:
        logging.warning('No forecast data available for reporting.')
        return
    logging.info('Top 20 demand forecast insights:\n%s', forecast_df.to_string(index=False))

with DAG(
    dag_id='instacart_demand_forecast',
    default_args=default_args,
    description='Aggregate Instacart daily demand and generate next-day forecasts.',
    schedule='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=['instacart', 'forecast', 'demand'],
) as dag:
    aggregate_task = PythonOperator(
        task_id='aggregate_daily_demand',
        python_callable=aggregate_daily_demand,
    )

    forecast_task = PythonOperator(
        task_id='forecast_daily_demand',
        python_callable=forecast_daily_demand,
    )

    report_task = PythonOperator(
        task_id='report_top_forecasts',
        python_callable=report_insights,
    )

    aggregate_task >> forecast_task >> report_task
