import pandas as pd
from sqlalchemy import create_engine, text


def query_forecast(db_url: str):
    engine = create_engine(db_url)
    query = '''
        SELECT forecast_date, product_id, predicted_date, forecast_units, method
        FROM demand_forecast
        ORDER BY forecast_units DESC
        LIMIT 20
    '''
    with engine.connect() as conn:
        return pd.read_sql(text(query), conn)


def print_insights(df: pd.DataFrame):
    if df.empty:
        print('No forecast rows found. Run the Airflow DAG first.')
        return
    print('Top 20 product demand predictions:')
    print(df.to_string(index=False))
    print('\nUse these insights to plan next-day inventory and replenishment.')


if __name__ == '__main__':
    engine_url = 'postgresql+psycopg2://postgres:postgres@172.27.152.5:5432/instacart'
    forecast_df = query_forecast(engine_url)
    print_insights(forecast_df)
