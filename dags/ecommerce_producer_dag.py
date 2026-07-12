from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import json
import logging
from kafka import KafkaProducer

# Suppress the extremely noisy Kafka connection logs 
logging.getLogger("kafka").setLevel(logging.WARNING)

# Import your local scripts
from producer import api_client, order_simulator

# We use the internal docker-compose hostname for Kafka
KAFKA_BROKER = "kafka:29092"

TOPICS = {
    "products": "products_raw",
    "categories": "categories_raw",
    "users": "users_raw",
    "orders": "orders_raw",
}

def get_producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: str(k).encode("utf-8") if k is not None else None,
        acks="all",
    )

def publish_records(producer, topic: str, records: list, key_field: str = "id") -> None:
    if not records:
        return
    for record in records:
        producer.send(topic, key=record.get(key_field), value=record)
    producer.flush()


def task_produce_products_categories():
    producer = get_producer()
    products = api_client.get_products()
    categories = api_client.get_categories()
    
    publish_records(producer, TOPICS["products"], products, key_field="id")
    publish_records(producer, TOPICS["categories"], categories, key_field="id")
    producer.close()
    logging.info("Products and Categories published successfully.")


def task_produce_users():
    producer = get_producer()
    users = api_client.get_users()
    
    publish_records(producer, TOPICS["users"], users, key_field="id")
    producer.close()
    logging.info("Users published successfully.")


def task_produce_simulated_orders():
    producer = get_producer()
    
    # We fetch products and users again here just in memory to generate fake orders
    # This avoids passing large lists between Airflow tasks via XComs (which is bad practice)
    products = api_client.get_products()
    users = api_client.get_users()
    
    orders = order_simulator.generate_orders_batch(users, products, min_orders=5, max_orders=15)
    
    publish_records(producer, TOPICS["orders"], orders, key_field="order_id")
    producer.close()
    logging.info("Orders simulated and published successfully.")


default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    'ecommerce_kafka_producer',
    default_args=default_args,
    description='Fetch from REST API, generate orders, and publish to Kafka',
    schedule_interval=None,  # Runs manually only
    catchup=False,
) as dag:

    t1 = PythonOperator(
        task_id='produce_products_categories',
        python_callable=task_produce_products_categories,
    )

    t2 = PythonOperator(
        task_id='produce_users',
        python_callable=task_produce_users,
    )

    t3 = PythonOperator(
        task_id='produce_simulated_orders',
        python_callable=task_produce_simulated_orders,
    )

    
    [t1, t2] >> t3
