import csv
import io
import os
from datetime import datetime, timedelta

import psycopg2

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator

from minio import Minio
from minio.commonconfig import CopySource


# --------------------------------------------------
# PROJECT CONFIGURATION
# --------------------------------------------------

FILE_NAME = 'sales.csv'

REQUIRED_COLUMNS = [
    'order_id',
    'customer',
    'product',
    'quantity',
    'amount'
]


# --------------------------------------------------
# CONNECT TO SILO OBJECT STORAGE
# --------------------------------------------------

def minio_client():
    return Minio(
        'minio:9000',
        access_key=os.getenv('MINIO_ROOT_USER'),
        secret_key=os.getenv('MINIO_ROOT_PASSWORD'),
        secure=False
    )


# --------------------------------------------------
# CONNECT TO POSTGRESQL
# --------------------------------------------------

def warehouse():
    return psycopg2.connect(
        host='warehouse-db',
        port=5432,
        dbname=os.getenv('WAREHOUSE_DB'),
        user=os.getenv('WAREHOUSE_USER'),
        password=os.getenv('WAREHOUSE_PASSWORD')
    )


# --------------------------------------------------
# WRITE PIPELINE EXECUTION LOGS
# --------------------------------------------------

def write_log(context, status):

    ti = context['task_instance']

    error = str(context.get('exception') or '')[:1000]

    conn = warehouse()

    with conn, conn.cursor() as cur:

        cur.execute(
            '''
            INSERT INTO pipeline_log
            (run_id, dag_id, task_id, status, error_message)
            VALUES (%s, %s, %s, %s, %s)
            ''',
            (
                context['run_id'],
                ti.dag_id,
                ti.task_id,
                status,
                error
            )
        )

    conn.close()


def on_success(context):
    write_log(context, 'SUCCESS')


def on_failure(context):
    write_log(context, 'FAILED')


# --------------------------------------------------
# TASK 1: CHECK WHETHER THE CSV FILE EXISTS
# --------------------------------------------------

def check_file():

    try:
        minio_client().stat_object('raw', FILE_NAME)

    except Exception:
        raise FileNotFoundError(
            f'raw/{FILE_NAME} not found'
        )


# --------------------------------------------------
# TASK 2: LOAD CSV DATA INTO POSTGRESQL
# --------------------------------------------------

def load_to_postgres():

    obj = minio_client().get_object(
        'raw',
        FILE_NAME
    )

    try:
        text = obj.read().decode('utf-8')
    finally:
        obj.close()
        obj.release_conn()

    reader = csv.DictReader(
        io.StringIO(text)
    )

    missing = [
        column
        for column in REQUIRED_COLUMNS
        if column not in (reader.fieldnames or [])
    ]

    if missing:
        raise AirflowFailException(
            f'Schema error, missing columns: {missing}'
        )

    rows = [
        (
            row['order_id'],
            row['customer'],
            row['product'],
            row['quantity'],
            row['amount']
        )
        for row in reader
    ]

    conn = warehouse()

    try:
        with conn, conn.cursor() as cur:

            cur.executemany(
                '''
                INSERT INTO sales
                (order_id, customer, product, quantity, amount)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (order_id) DO NOTHING
                ''',
                rows
            )
    finally:
        conn.close()


# --------------------------------------------------
# TASK 3: ARCHIVE THE PROCESSED CSV FILE
# --------------------------------------------------

def archive_file():

    client = minio_client()

    archived = (
        f"sales_{datetime.utcnow():%Y%m%d_%H%M%S}.csv"
    )

    client.copy_object(
        'archive',
        archived,
        CopySource('raw', FILE_NAME)
    )

    client.remove_object(
        'raw',
        FILE_NAME
    )


# --------------------------------------------------
# AIRFLOW DEFAULT SETTINGS
# --------------------------------------------------

default_args = {
    'owner': 'you',
    'retries': 2,
    'retry_delay': timedelta(minutes=1),
    'on_success_callback': on_success,
    'on_failure_callback': on_failure,
}


# --------------------------------------------------
# DEFINE THE AIRFLOW DAG
# --------------------------------------------------

with DAG(
    dag_id='sales_pipeline',
    start_date=datetime(2026, 1, 1),
    schedule='0 6 * * *',
    catchup=False,
    default_args=default_args,
    tags=['project'],
) as dag:

    t1 = PythonOperator(
        task_id='check_file',
        python_callable=check_file
    )

    t2 = PythonOperator(
        task_id='load_to_postgres',
        python_callable=load_to_postgres
    )

    t3 = PythonOperator(
        task_id='archive_file',
        python_callable=archive_file
    )

    t1 >> t2 >> t3