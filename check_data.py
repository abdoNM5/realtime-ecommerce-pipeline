import snowflake.connector
import os
from dotenv import load_dotenv

load_dotenv()

try:
    conn = snowflake.connector.connect(
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database=os.environ["SNOWFLAKE_DATABASE"]
    )
    cur = conn.cursor()
    
    print("--- RAW TABLES ---")
    tables = ["RAW.RAW_USERS", "RAW.RAW_PRODUCTS", "RAW.RAW_CATEGORIES", "RAW.RAW_ORDERS"]
    for table in tables:
        try:
            cur.execute(f"SELECT COUNT(*) FROM ECOMMERCE_DW.{table}")
            count = cur.fetchone()[0]
            print(f"{table}: {count} rows")
        except Exception as e:
            print(f"{table}: ERROR - {e}")
            
    print("\n--- ANALYTICS (DBT) TABLES ---")
    dbt_tables = ["ANALYTICS.DIM_USERS", "ANALYTICS.DIM_PRODUCTS", "ANALYTICS.FCT_ORDERS"]
    for table in dbt_tables:
        try:
            cur.execute(f"SELECT COUNT(*) FROM ECOMMERCE_DW.{table}")
            count = cur.fetchone()[0]
            print(f"{table}: {count} rows")
        except Exception as e:
            print(f"{table}: ERROR - {e}")

    cur.close()
    conn.close()
except Exception as e:
    print(f"Connection failed: {e}")
