from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

# Import the consumer script
from consumer.kafka_consumer import run_consumer

default_args = {
    'owner': 'data_engineer',
    'start_date': datetime(2023, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    'ecommerce_snowflake_consumer',
    default_args=default_args,
    description='Consume from Kafka and load to Snowflake',
    schedule_interval=None,  # Runs manually only
    catchup=False,
) as dag:

    load_to_snowflake = PythonOperator(
        task_id='consume_and_load_to_snowflake',
        python_callable=run_consumer,
        # Pass the Airflow run_id to the consumer so each DAG run uses a unique
        # Kafka consumer group. This ensures all topic partitions are assigned
        # and Kafka always reads from 'earliest' for this fresh group.
        op_kwargs={'run_id': '{{ run_id }}'},
    )

