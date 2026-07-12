# Empty file for Snowflake logic
import json
import logging
import os 

import snowflake.connector


logger=logging.getLogger(__name__)

def get_connection():
    return snowflake.connector.connect(
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database=os.environ["SNOWFLAKE_DATABASE"],
        schema=os.environ["SNOWFLAKE_SCHEMA"],
    )

#table setup
CREATE_TABLE_STATEMENTS={
     "RAW_PRODUCTS": """
        CREATE TABLE IF NOT EXISTS RAW_PRODUCTS (
            PRODUCT_ID   INTEGER,
            TITLE        STRING,
            PRICE        FLOAT,
            CATEGORY_ID  INTEGER,
            DESCRIPTION  STRING,
            CREATED_AT   TIMESTAMP_NTZ,
            UPDATED_AT   TIMESTAMP_NTZ,
            INGESTED_AT  TIMESTAMP_NTZ,
            RAW_PAYLOAD  VARIANT,
            PRIMARY KEY (PRODUCT_ID)
        )
    """,
    "RAW_CATEGORIES": """
        CREATE TABLE IF NOT EXISTS RAW_CATEGORIES (
            CATEGORY_ID  INTEGER,
            NAME         STRING,
            SLUG         STRING,
            IMAGE        STRING,
            CREATED_AT   TIMESTAMP_NTZ,
            UPDATED_AT   TIMESTAMP_NTZ,
            INGESTED_AT  TIMESTAMP_NTZ,
            PRIMARY KEY (CATEGORY_ID)
        )
    """,
    "RAW_USERS": """
        CREATE TABLE IF NOT EXISTS RAW_USERS (
            USER_ID      INTEGER,
            EMAIL        STRING,
            NAME         STRING,
            ROLE         STRING,
            AVATAR       STRING,
            CREATED_AT   TIMESTAMP_NTZ,
            UPDATED_AT   TIMESTAMP_NTZ,
            INGESTED_AT  TIMESTAMP_NTZ,
            PRIMARY KEY (USER_ID)
        )
    """,
    "RAW_ORDERS": """
        CREATE TABLE IF NOT EXISTS RAW_ORDERS (
            ORDER_ID         STRING,
            USER_ID          INTEGER,
            PRODUCT_ID       INTEGER,
            QUANTITY         INTEGER,
            UNIT_PRICE       FLOAT,
            TOTAL_AMOUNT     FLOAT,
            ORDER_TIMESTAMP  TIMESTAMP_NTZ,
            STATUS           STRING,
            INGESTED_AT      TIMESTAMP_NTZ,
            PRIMARY KEY (ORDER_ID)
        )
    """,
}   

def create_table_if_not_exists(conn)-> None:
    cursor=conn.cursor()
    try:
        for table_name , ddl in CREATE_TABLE_STATEMENTS.items():
            cursor.execute(ddl)
            logger.info("ensured that tables exists %s",table_name)
    finally:
        cursor.close() 


#the api return nested /messy JSON , each mapper below flattens one record into exactly the columns in its target
def _map_product(record:dict, ingested_at:str)->dict:
    category = record.get("category") or {}
    return {
        "PRODUCT_ID": record.get("id"),
        "TITLE": record.get("title"),
        "PRICE": record.get("price"),
        "CATEGORY_ID": category.get("id"),
        "DESCRIPTION": record.get("description"),
        "CREATED_AT": record.get("creationAt"),
        "UPDATED_AT": record.get("updatedAt"),
        "INGESTED_AT": ingested_at,
        "RAW_PAYLOAD": record,  # raw dict — json.dumps happens in load_records_to_snowflake
    }           
def _map_category(record: dict, ingested_at: str) -> dict:
    return {
        "CATEGORY_ID": record.get("id"),
        "NAME": record.get("name"),
        "SLUG": record.get("slug"),
        "IMAGE": record.get("image"),
        "CREATED_AT": record.get("creationAt"),
        "UPDATED_AT": record.get("updatedAt"),
        "INGESTED_AT": ingested_at,
    }
 
 
def _map_user(record: dict, ingested_at: str) -> dict:
    return {
        "USER_ID": record.get("id"),
        "EMAIL": record.get("email"),
        "NAME": record.get("name"),
        "ROLE": record.get("role"),
        "AVATAR": record.get("avatar"),
        "CREATED_AT": record.get("creationAt"),
        "UPDATED_AT": record.get("updatedAt"),
        "INGESTED_AT": ingested_at,
    }
 
 
def _map_order(record: dict, ingested_at: str) -> dict:
    return {
        "ORDER_ID": record.get("order_id"),
        "USER_ID": record.get("user_id"),
        "PRODUCT_ID": record.get("product_id"),
        "QUANTITY": record.get("quantity"),
        "UNIT_PRICE": record.get("unit_price"),
        "TOTAL_AMOUNT": record.get("total_amount"),
        "ORDER_TIMESTAMP": record.get("order_timestamp"),
        "STATUS": record.get("status"),
        "INGESTED_AT": ingested_at,
    }

 



# Maps a Kafka topic name to (target table, key column(s), mapper function)
TOPIC_CONFIG = {
    "products_raw":   {"table": "RAW_PRODUCTS",   "key_columns": ["PRODUCT_ID"],  "mapper": _map_product},
    "categories_raw": {"table": "RAW_CATEGORIES", "key_columns": ["CATEGORY_ID"], "mapper": _map_category},
    "users_raw":      {"table": "RAW_USERS",      "key_columns": ["USER_ID"],     "mapper": _map_user},
    "orders_raw":     {"table": "RAW_ORDERS",     "key_columns": ["ORDER_ID"],    "mapper": _map_order},
}   


# Loading (upsert) logic — uses a staging table for speed
# ---------------------------------------------------------------------------


def load_records_to_snowflake(conn, topic: str, records: list, ingested_at: str) -> int:
    if not records:
        logger.info("No records to load for topic '%s'", topic)
        return 0

    config = TOPIC_CONFIG.get(topic)
    if config is None:
        logger.error("Unknown topic '%s' — no table mapping configured", topic)
        return 0

    table = config["table"]
    key_columns = config["key_columns"]
    staging_table = f"{table}_STAGING"

    mapped_rows = [config["mapper"](record, ingested_at) for record in records]
    columns = list(mapped_rows[0].keys())

    # Columns that hold VARIANT data and need PARSE_JSON(%s) instead of plain %s
    variant_columns = {"RAW_PAYLOAD"}

    placeholders = ", ".join(
        "PARSE_JSON(%s)" if col in variant_columns else "%s"
        for col in columns
    )
    col_list = ", ".join(columns)
    insert_sql = f"INSERT INTO {staging_table} ({col_list}) SELECT {placeholders}"

    # Serialize variant columns to JSON text; leave everything else as-is
    row_tuples = [
        tuple(
            json.dumps(row[col]) if col in variant_columns else row[col]
            for col in columns
        )
        for row in mapped_rows
    ]

    on_clause = " AND ".join(f"target.{k} = source.{k}" for k in key_columns)
    update_cols = [c for c in columns if c not in key_columns]
    update_clause = ", ".join(f"{c} = source.{c}" for c in update_cols)
    insert_cols = ", ".join(columns)
    insert_values = ", ".join(f"source.{c}" for c in columns)

    merge_sql = f"""
        MERGE INTO {table} AS target
        USING {staging_table} AS source
        ON {on_clause}
        WHEN MATCHED THEN UPDATE SET {update_clause}
        WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_values})
    """

    cursor = conn.cursor()
    try:
        cursor.execute(f"CREATE OR REPLACE TEMPORARY TABLE {staging_table} LIKE {table}")
        for row_tuple in row_tuples:
            cursor.execute(insert_sql, row_tuple)
        cursor.execute(merge_sql)
        conn.commit()
        logger.info("Upserted %d rows into %s", len(mapped_rows), table)
        return len(mapped_rows)
    except Exception:
        conn.rollback()
        logger.exception("Failed to load batch into %s — rolled back", table)
        raise
    finally:
        cursor.close()