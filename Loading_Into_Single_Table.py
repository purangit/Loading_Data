import os
import pandas as pd
import snowflake.connector
from datetime import datetime, timedelta
from snowflake.connector.pandas_tools import write_pandas
from dotenv import load_dotenv

load_dotenv()

conn = snowflake.connector.connect(
    user=os.getenv("SNOWFLAKE_USER"),
    password=os.getenv("SNOWFLAKE_PASSWORD"),
    account=os.getenv("SNOWFLAKE_ACCOUNT"),
    warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
    database=os.getenv("SNOWFLAKE_DATABASE"),
    role=os.getenv("SNOWFLAKE_ROLE")
)

c1 = conn.cursor()

today = datetime.today().strftime("%Y%m%d")
yesterday = (datetime.today() - timedelta(days=1)).strftime("%Y%m%d")

schema_today = f"DATA_{today}"
schema_yesterday = f"DATA_{yesterday}"



c1.execute(f"DROP SCHEMA IF EXISTS {schema_yesterday} CASCADE")
c1.execute(f"CREATE SCHEMA IF NOT EXISTS {schema_today}")
c1.execute(f"USE SCHEMA {schema_today}")

folder = "Files"

if not os.path.exists(folder):
    print("Folder not found")
    exit()

files = os.listdir(folder)

if len(files) == 0:
    print("No files found. Exiting pipeline.")
    exit()

master_df = pd.DataFrame()

for file in files:
    file_path = os.path.join(folder, file)
    ext = file.split(".")[-1].lower()

    if ext == "csv":
        df = pd.read_csv(file_path)

    elif ext == "json":
        df = pd.read_json(file_path)

    elif ext == "parquet":
        df = pd.read_parquet(file_path)

    elif ext == "xlsx":
        excel_file = pd.ExcelFile(file_path)

        for sheet in excel_file.sheet_names:
            df = pd.read_excel(file_path, sheet_name=sheet)
            master_df = pd.concat([master_df, df], ignore_index=True)
            
        continue

    else:
        print(f"Skipping unsupported file: {file}")
        continue

    master_df = pd.concat([master_df, df], ignore_index=True)



master_df.columns = master_df.columns.str.upper()
master_df = master_df.reset_index(drop=True)
master_df = master_df.astype(str)

table_name = "FLIGHT_DATA_TESTING"

columns = master_df.columns
column_sql = ", ".join([f"{col} STRING" for col in columns])
create_sql = f"""
CREATE TABLE IF NOT EXISTS {table_name}
(
    {column_sql}
)
"""

c1.execute(create_sql)

try:
    c1.execute(f"SELECT * FROM {table_name}")
    existing_df = pd.DataFrame(
        c1.fetchall(),
        columns=[col[0] for col in c1.description]
    )
    existing_df.columns = existing_df.columns.str.upper()
    existing_df = existing_df.astype(str)

except:
    existing_df = pd.DataFrame()

if not existing_df.empty:
    merged = master_df.merge(existing_df, how="left", indicator=True)
    master_df = merged[merged["_merge"] == "left_only"].drop(columns=["_merge"])


if not master_df.empty:
    master_df = master_df.reset_index(drop=True)
    success, nchunks, nrows, _ = write_pandas(conn, master_df, table_name)
    print(f"{nrows} new rows loaded into {table_name}")

else:
    print("No new rows to insert.")

print("Pipeline completed successfully.")