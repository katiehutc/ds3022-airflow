from airflow.providers.amazon.aws.sensors.sqs import SqsSensor
from airflow.operators.python import PythonOperator
from airflow import DAG
from datetime import datetime, timedelta
import boto3
import json
import time

session = boto3.Session()
sqs = session.client("sqs", region_name="us-east-1")

url = "https://sqs.us-east-1.amazonaws.com/440848399208/ehe9vz"
num_messages = 21

def fetch_messages(**context):
    sqs = boto3.client("sqs", region_name="us-east-1")
    messages = []

    while True:
        response = sqs.receive_message(
            QueueUrl=url,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=0,
            MessageAttributeNames=["All"],
        )

        if "Messages" not in response:
            break

        for msg in response["Messages"]:
            attrs = msg["MessageAttributes"]
            order_num = int(attrs["order_no"]["StringValue"])
            word = attrs["word"]["StringValue"]
            messages.append((order_num, word))

            # delete the message after reading
            sqs.delete_message(
                QueueUrl=url,
                ReceiptHandle=msg["ReceiptHandle"]
            )

        print(f"number of messages fetched so far: {len(messages)}")
        
    with open("/opt/airflow/dags/project2messages.json", "w") as f:
        json.dump(messages, f, indent=2)

    return messages

# sort messages by order number and reassemble the full message
def reassemble_message(**context):
    messages = context['ti'].xcom_pull(task_ids='fetch_messages')
    
    sorted_messages = sorted(messages, key=lambda x: x[0]) # sort messages by order number
    
    # get full message
    full_message = ''
    for _, word in sorted_messages:
        full_message += word + ' '
    full_message = full_message.strip()
    
    # save to file
    with open("/opt/airflow/dags/final_message_airflow.txt", "w") as f:
        f.write(full_message)
    
    return full_message

#define dag
default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="sqs_message_pipeline",
    default_args=default_args,
    description="Pipeline to fetch and reassemble messages from SQS",
    start_date=datetime(2025, 11, 10),
    schedule_interval=None,
    catchup=False,
    tags=["aws", "sqs", "pipeline"],
) as dag:

    # used built in sqs sensor that gets messages from the sqs queue and deletes it
    wait_for_messages_task = SqsSensor(
        task_id="wait_for_messages",
        sqs_queue="ehe9vz",
        aws_conn_id="aws_default",
        region_name="us-east-1",
        max_messages=1,
        poke_interval=60,
        timeout=900,
    )

    fetch_messages_task = PythonOperator(
        task_id="fetch_messages",
        python_callable=fetch_messages,
    )

    reassemble_message_task = PythonOperator(
        task_id="reassemble_message",
        python_callable=reassemble_message,
    )

    # set dependencies
    wait_for_messages_task >> fetch_messages_task >> reassemble_message_task