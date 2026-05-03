import argparse
import json
import time
import logging
from datetime import datetime, timedelta
from pathlib import Path
import pandas as pd
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def load_order_stream(archive_path: Path, limit: int = None):
    logger.info("Loading dataset from %s", archive_path)
    try:
        orders = pd.read_csv(archive_path / 'orders.csv')
        if limit:
            orders = orders.head(limit)
        
        # Optimize: If we have a limit, only load relevant rows from order_products
        if limit:
            relevant_order_ids = set(orders['order_id'])
            chunks = pd.read_csv(archive_path / 'order_products__prior.csv', chunksize=100000)
            order_products = pd.concat([chunk[chunk['order_id'].isin(relevant_order_ids)] for chunk in chunks])
        else:
            order_products = pd.read_csv(archive_path / 'order_products__prior.csv')

        events = orders.merge(order_products, how='inner', on='order_id')

        # Synthetic date generation
        events['event_date'] = pd.to_datetime(events['order_id'].apply(
            lambda oid: datetime(2024, 1, 1) + timedelta(days=int(oid % 30))
        )).dt.date
        logger.info("Loaded %d events for streaming.", len(events))
        return events
    except Exception as e:
        logger.error("Failed to load CSV files: %s", e)
        raise

def create_producer(bootstrap_server: str):
    retries = 5
    while retries > 0:
        try:
            producer = KafkaProducer(
                bootstrap_servers=[bootstrap_server],
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda v: str(v).encode('utf-8') if v is not None else None,
                linger_ms=10,  # Reduced for responsiveness
                compression_type='gzip',
                acks='all'  # Ensure durability
            )
            logger.info("Connected to Kafka at %s", bootstrap_server)
            return producer
        except NoBrokersAvailable:
            retries -= 1
            logger.warning("Kafka not available, retrying... (%d retries left)", retries)
            time.sleep(5)
    raise Exception("Could not connect to Kafka after multiple retries.")

def stream_orders(topic: str, bootstrap_server: str, archive: str, batch_size: int = 500, limit: int = None):
    archive_path = Path(archive)
    producer = create_producer(bootstrap_server)
    events = load_order_stream(archive_path, limit=limit)

    logger.info('Streaming events to Kafka topic "%s"...', topic)
    for idx, (row_idx, row) in enumerate(events.iterrows()):
        event = {
            'order_id': int(row['order_id']),
            'user_id': int(row['user_id']),
            'product_id': int(row['product_id']),
            'add_to_cart_order': int(row['add_to_cart_order']),
            'reordered': int(row['reordered']),
            'order_dow': int(row['order_dow']),
            'order_hour_of_day': int(row['order_hour_of_day']),
            'days_since_prior_order': float(row['days_since_prior_order']) if not pd.isna(row['days_since_prior_order']) else None,
            'event_date': row['event_date'].isoformat(),
        }
        producer.send(topic, key=row['order_id'], value=event)

        if idx % batch_size == 0 and idx > 0:
            producer.flush()
            logger.info('Streamed %d events...', idx)

    producer.flush()
    logger.info('Finished streaming events.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Kafka producer for Instacart order events.')
    parser.add_argument('--topic', required=True)
    parser.add_argument('--bootstrap-server', default='localhost:9092')
    parser.add_argument('--archive', default='archive')
    parser.add_argument('--batch-size', type=int, default=500)
    parser.add_argument('--limit', type=int, default=None)
    args = parser.parse_args()
    stream_orders(args.topic, args.bootstrap_server, args.archive, args.batch_size, args.limit)
