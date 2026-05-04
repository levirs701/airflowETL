from airflow.decorators import dag, task
from datetime import datetime, timedelta
import pandas as pd
import requests    
import boto3
import os
import io 
from io import StringIO

from credentials import AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, BUCKET_NAME,REGION_NAME,OBJECT_NAME2




@dag(
    dag_id = 'dag_taskflow2',
    schedule=timedelta(minutes=1),
    start_date=datetime(2024, 11, 17),
    catchup=False,
    description="Example DAG using TaskFlow",
    max_active_runs=1
)

def etl_btc_data():
    @task(task_id='extract_btc_price')
    def extract_btc_price():
        PATH_INTERNO = '/opt/airflow/data/olist_order_items_dataset.csv'

        if os.path.exists(PATH_INTERNO):
            df = pd.read_csv(PATH_INTERNO)
            print(f"Leídos {len(df)} registros del CSV local.")
            # Retornamos como JSON para que la siguiente tarea lo reciba
            return df.to_json(orient="records")
        else:
            raise FileNotFoundError(f"No se encontró el archivo en {PATH_INTERNO}")
        
    
    @task(task_id='upload_to_s3')
    def upload_to_s3(data_json):
        if data_json:
            s3 = boto3.client('s3', aws_access_key_id=AWS_ACCESS_KEY_ID, aws_secret_access_key=AWS_SECRET_ACCESS_KEY, region_name=REGION_NAME)
            bucket_name = BUCKET_NAME
            object_name = OBJECT_NAME2


            signals_df = pd.read_json(io.StringIO(data_json), orient="records")
            updated_df = signals_df 

            try:
                response = s3.get_object(Bucket=bucket_name, Key=object_name)
                existing_df = pd.read_csv(response['Body'])
                updated_df = pd.concat([existing_df, signals_df],ignore_index=True)
                print("Levi")
            except s3.exceptions.NoSuchKey:
                updated_df = signals_df
            except Exception as e:
                print(f"Error reading S3 file: {e}")

                return
            csv_buffer = StringIO()
            
            updated_df['shipping_limit_date'] = pd.to_datetime(updated_df['shipping_limit_date'])
            updated_df['mes_ano'] = updated_df['shipping_limit_date'].dt.to_period('M')
            updated_df = updated_df.groupby("mes_ano",as_index=False)["price"].sum()
            updated_df.to_csv(csv_buffer, index=False)
            s3.put_object(Bucket=bucket_name, Key=object_name+"suma.csv", Body=csv_buffer.getvalue())
            print("Signals exported to S3 successfully")

    @task(task_id='extract_from_s3')    
    def extract_from_s3():
        s3 = boto3.client('s3', aws_access_key_id=AWS_ACCESS_KEY_ID, aws_secret_access_key=AWS_SECRET_ACCESS_KEY, region_name=REGION_NAME)
        bucket_name = BUCKET_NAME
        object_name = OBJECT_NAME2


        try:
            response = s3.get_object(Bucket=bucket_name, Key=object_name)
            return response['Body'].read().decode('utf-8')
        except s3.exceptions.NoSuchKey:
            return None

    # DAG Execution
    data_json = extract_btc_price()
    upload_to_s3(data_json)
    extract_from_s3()


etl_btc_data = etl_btc_data()