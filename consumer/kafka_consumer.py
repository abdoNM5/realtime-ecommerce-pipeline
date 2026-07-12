import json
import logging
from datetime import datetime, timezone
from kafka import KafkaConsumer
from collections import defaultdict
import os

# Import our custom Snowflake loader
from consumer import snowflake_loader

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger(__name__)

# Suppress noisy kafka logs
logging.getLogger("kafka").setLevel(logging.WARNING)

# Inside Docker, we connect to Kafka via the internal network name
KAFKA_BROKER = "kafka:29092"
TOPICS = ["products_raw", "categories_raw", "users_raw", "orders_raw"]

# Load to Snowflake every 50 records per topic, or when the queue is quiet
BATCH_SIZE = 50  

def run_consumer(run_id: str = None):
    # Use the Airflow run_id as the Kafka consumer group_id.
    # This is the correct pattern for a batch Airflow pipeline:
    #   - Each DAG run gets a UNIQUE group_id → Kafka always applies
    #     auto_offset_reset='earliest' → reads ALL available messages.
    #   - Within the same run (including retries), the group_id stays the
    #     same → Kafka won't re-deliver already-committed messages on retry.
    #   - Unlike group_id=None, a real group_id ensures Kafka assigns ALL
    #     topic partitions to this consumer, not just some of them.
    import time
    group_id = run_id or f"ecommerce_batch_{int(time.time())}"
    # 1. Initialize Snowflake connection and ensure tables exist
    logger.info("Connecting to Snowflake...")
    conn = snowflake_loader.get_connection()
    snowflake_loader.create_table_if_not_exists(conn)
    
    # 2. Initialize Kafka Consumer
    logger.info("Connecting to Kafka with consumer group: %s", group_id)
    consumer = KafkaConsumer(
        *TOPICS,
        bootstrap_servers=KAFKA_BROKER,
        # Each DAG run uses its own unique group_id so Kafka always reads
        # from earliest (no stale offset bookmark across runs).
        # A real group_id (vs None) guarantees all topic partitions are assigned.
        auto_offset_reset='earliest',
        enable_auto_commit=False,
        group_id=group_id,
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )
    
    logger.info("Listening for messages on: %s", TOPICS)
    
    # A dictionary to hold batches of records for each topic
    batches = defaultdict(list)
    
    try:
        empty_polls = 0
        while True:
            # Poll for new messages (waits up to 5 seconds before giving up)
            msg_pack = consumer.poll(timeout_ms=5000)
            
            # If no new messages arrived in the last 5 seconds, check if we have half-full batches waiting
            if not msg_pack:
                empty_polls += 1
                if empty_polls >= 3:
                    for topic, records in list(batches.items()):
                        if records:
                            ingested_at = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
                            try:
                                snowflake_loader.load_records_to_snowflake(conn, topic, records, ingested_at)
                                batches[topic] = []
                            except Exception:
                                logger.exception("Failed to load batch for topic %s — will skip", topic)
                                batches[topic] = []  # Clear the failed batch to avoid infinite retries
                    logger.info("No more messages in Kafka. Shutting down consumer task.")
                    break
                else:
                    logger.info("Poll returned empty, waiting... (%d/3)", empty_polls)
                    continue
                
            # If we DO have messages, group them by topic
            empty_polls = 0
            for tp, messages in msg_pack.items():
                topic = tp.topic
                for msg in messages:
                    batches[topic].append(msg.value)
                    
                # If our batch reached the BATCH_SIZE limit, push to Snowflake immediately
                if len(batches[topic]) >= BATCH_SIZE:
                    ingested_at = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
                    try:
                        snowflake_loader.load_records_to_snowflake(conn, topic, batches[topic], ingested_at)
                        batches[topic] = []
                    except Exception:
                        logger.exception("Failed to load batch for topic %s — will retry next batch", topic)
                    
    except KeyboardInterrupt:
        logger.info("Shutdown requested (Ctrl+C). Flushing any remaining records to Snowflake...")
        for topic, records in list(batches.items()):
            if records:
                ingested_at = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
                try:
                    snowflake_loader.load_records_to_snowflake(conn, topic, records, ingested_at)
                except Exception:
                    logger.exception("Failed to flush topic %s on shutdown", topic)
    finally:
        consumer.close()
        conn.close()
        logger.info("Consumer & Snowflake connections closed cleanly.")

if __name__ == "__main__":
    run_consumer()
