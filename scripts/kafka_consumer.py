import argparse
import json
import time
from kafka import KafkaConsumer
import psycopg2
from psycopg2.extras import execute_values


def consume_topic(topic: str, bootstrap_server: str, db_config: dict):
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=[bootstrap_server],
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    )

    insert_sql = '''
        INSERT INTO raw_orders (
            order_id, user_id, product_id, add_to_cart_order, reordered,
            order_dow, order_hour_of_day, days_since_prior_order, event_date
        ) VALUES %s
        ON CONFLICT DO NOTHING
    '''

    with psycopg2.connect(**db_config) as conn:
        with conn.cursor() as cursor:
            batch = []
            for message in consumer:
                event = message.value
                row = (
                    event['order_id'],
                    event['user_id'],
                    event['product_id'],
                    event['add_to_cart_order'],
                    event['reordered'],
                    event['order_dow'],
                    event['order_hour_of_day'],
                    event['days_since_prior_order'],
                    event['event_date'],
                )
                batch.append(row)
                if len(batch) >= 500:
                    execute_values(cursor, insert_sql, batch)
                    conn.commit()
                    print(f'Inserted {len(batch)} events into PostgreSQL.')
                    batch.clear()

            if batch:
                execute_values(cursor, insert_sql, batch)
                conn.commit()
                print(f'Inserted final {len(batch)} events into PostgreSQL.')

    print('Kafka consumer has finished reading available messages.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Kafka consumer for Instacart raw order ingestion.')
    parser.add_argument('--topic', required=True)
    parser.add_argument('--bootstrap-server', default='localhost:9092')
    parser.add_argument('--db-host', default='postgres')
    parser.add_argument('--db-port', default='5432')
    parser.add_argument('--db-name', default='instacart')
    parser.add_argument('--db-user', default='postgres')
    parser.add_argument('--db-password', default='postgres')
    args = parser.parse_args()

    db_config = {
        'host': args.db_host,
        'port': args.db_port,
        'dbname': args.db_name,
        'user': args.db_user,
        'password': args.db_password,
    }

    while True:
        try:
            consume_topic(args.topic, args.bootstrap_server, db_config)
            break
        except Exception as error:
            print(f'Error consuming Kafka messages: {error}')
            print('Retrying in 10 seconds...')
            time.sleep(10)
