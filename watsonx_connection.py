from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
import requests
import os

def test_watsonx_connection():
    """Test connection to watsonx.data"""
    api_key = os.getenv('WATSONX_API_KEY')
    endpoint = os.getenv('WATSONX_ENDPOINT')
    instance_id = os.getenv('WATSONX_INSTANCE_ID')
    
    # Get IAM token
    iam_url = "https://iam.cloud.ibm.com/identity/token"
    iam_response = requests.post(
        iam_url,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        data={
            "grant_type": "urn:ibm:params:oauth:grant-type:apikey",
            "apikey": api_key
        }
    )
    iam_response.raise_for_status()
    token = iam_response.json()['access_token']
    
    # Test watsonx.data API
    test_url = f"{endpoint}/lakehouse/api/v2/spark_engines"
    response = requests.get(
        test_url,
        headers={
            "Authorization": f"Bearer {token}",
            "AuthInstanceId": instance_id
        }
    )
    response.raise_for_status()
    
    print("✓ Successfully connected to watsonx.data")
    print(f"Available Spark engines: {len(response.json().get('spark_engines', []))}")
    
    return True

dag = DAG(
    'test_watsonx_connection',
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=['test', 'watsonx'],
)

test_task = PythonOperator(
    task_id='test_connection',
    python_callable=test_watsonx_connection,
    dag=dag,
)
