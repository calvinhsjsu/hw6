# Calvin Ha - HW6
from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from datetime import datetime

default_args = {
    "owner": "Calvin",
    "retries": 0,
    "depends_on_past": False,
}

def return_snowflake_conn():
    hook = SnowflakeHook(snowflake_conn_id="snowflake_conn")
    conn = hook.get_conn()
    return conn.cursor()

@task
def create_tables(cur):
    user_session_channel = """
    CREATE TABLE IF NOT EXISTS raw.user_session_channel (
        userId int not NULL,
        sessionId varchar(32) primary key,
        channel varchar(32) default 'direct'  
    );"""

    session_timestamp = """
    CREATE TABLE IF NOT EXISTS raw.session_timestamp (
        sessionId varchar(32) primary key,
        ts timestamp  
    );"""

    try: 
        cur.execute(user_session_channel)
        cur.execute(session_timestamp)
        print("Tables created successfully.")
    except Exception as e:
        print(e)
        raise

@task
def load_data(cur):
    create_stage = """
    CREATE OR REPLACE STAGE raw.blob_stage
    url = 's3://s3-geospatial/readonly/'
    file_format = (type = csv, skip_header = 1, field_optionally_enclosed_by = '"');
    """

    try:
        cur.execute(create_stage)
        cur.execute("""COPY INTO raw.user_session_channel
                       FROM @raw.blob_stage/user_session_channel.csv;"""
                    )
        cur.execute("""COPY INTO raw.session_timestamp
                       FROM @raw.blob_stage/session_timestamp.csv;"""
                    )
    except Exception as e:
        print(e)
        raise

with DAG(
    dag_id="HW6_ETL",
    description="Import two tables into Snowflake (Step 1 of HW6)",
    start_date=datetime(2025, 10, 27),
    schedule_interval=None,     
    catchup=False,
    default_args=default_args,
    tags=["HW6", "ETL"]
) as dag:
    cur = return_snowflake_conn()
    setup = create_tables(cur)
    load = load_data(cur)
    # Task dependecy
    setup >> load