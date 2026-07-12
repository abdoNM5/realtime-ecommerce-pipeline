"""Quick test: can we connect to Snowflake from your local machine?"""
import snowflake.connector
import os
from dotenv import load_dotenv

load_dotenv()  # reads your .env file

print("Trying to connect with these settings:")
print(f"  ACCOUNT  = {os.environ.get('SNOWFLAKE_ACCOUNT')}")
print(f"  USER     = {os.environ.get('SNOWFLAKE_USER')}")
print(f"  WAREHOUSE= {os.environ.get('SNOWFLAKE_WAREHOUSE')}")
print(f"  DATABASE = {os.environ.get('SNOWFLAKE_DATABASE')}")
print(f"  SCHEMA   = {os.environ.get('SNOWFLAKE_SCHEMA')}")
print()

try:
    conn = snowflake.connector.connect(
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database=os.environ["SNOWFLAKE_DATABASE"],
        schema=os.environ["SNOWFLAKE_SCHEMA"],
    )
    print("SUCCESS! Connected to Snowflake!")
    cur = conn.cursor()
    cur.execute("SELECT CURRENT_ACCOUNT(), CURRENT_REGION(), CURRENT_USER()")
    row = cur.fetchone()
    print(f"  Account:  {row[0]}")
    print(f"  Region:   {row[1]}")
    print(f"  User:     {row[2]}")
    cur.close()
    conn.close()
except Exception as e:
    print(f"FAILED: {e}")
