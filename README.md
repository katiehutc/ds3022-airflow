Overview

This Airflow DAG (sqs_message_pipeline) is designed to fetch messages from an AWS SQS queue, reassemble them in order, and save the final message to a file. It is adapted from a Prefect pipeline and demonstrates how to orchestrate AWS tasks using Airflow’s operators and sensors.


Tools and Technologies

1. Apache Airflow – Orchestration tool for scheduling and running DAGs.
2. Python – Language for defining DAGs and tasks.
3. boto3 – AWS SDK for Python, used to interact with SQS.
4. SqsSensor – Built-in Airflow sensor to wait for messages in the SQS queue.
5. PythonOperator – Runs custom Python functions as DAG tasks.
6. Docker & Docker Compose – Used to containerize Airflow and its dependencies.

Installation and Setup

1. git clone [<your-repo-url>](https://github.com/katiehutc/ds3022-airflow)
2. cd project2-airflow

Set up environment variables (create a .env file):

- AIRFLOW_UID=50000
- AIRFLOW_IMAGE_NAME=apache/airflow:2.9.2
- AWS_ACCESS_KEY_ID=<your-access-key>
- AWS_SECRET_ACCESS_KEY=<your-secret-key>

Start Airflow using Docker Compose:

- docker compose up airflow-init
- docker compose up

Access the Airflow UI:

- Open http://localhost:8080 in your browser. Use the credentials you set in the .env file.


How to Run the DAG

1. Make sure your SQS queue contains messages.
2. Trigger the DAG manually from the Airflow UI or via CLI:
3. docker compose exec airflow-webserver airflow dags trigger sqs_message_pipeline
4. Monitor task execution in the UI under the DAG’s Graph View or Tree View.
5. Output files are saved inside the DAG folder:
6. project2messages.json – Raw messages fetched from SQS.
7. final_message_airflow.txt – Reassembled message.

DAG Design
The pipeline has three main tasks:
1. Wait for Messages (SqsSensor): Polls the SQS queue until at least one message is available or until a timeout of 15 minutes.
2. Fetch Messages (PythonOperator): Reads all currently visible messages from SQS, deletes them from the queue, and saves them to a JSON file.
3. Reassemble Message (PythonOperator): Sorts messages by order number and concatenates the word fields to form the full message.

Design
The DAG was designed with several key considerations in mind. 
- The SqsSensor is used to allow Airflow to wait for messages in the SQS queue without consuming them prematurely, ensuring that messages are only processed once they are ready. The PythonOperator provides flexibility to implement custom logic for both fetching messages from SQS and reassembling them into the final message. Instead of assuming a fixed number of messages, the pipeline dynamically fetches all currently available messages and exits once they have been retrieved, making it more robust and adaptable. Finally, using a Dockerized Airflow environment simplifies setup, ensures consistency across different systems, and allows the DAG to run reliably in a contained environment.

Example output:
<img width="887" height="66" alt="Screenshot 2025-11-11 at 9 53 53 PM" src="https://github.com/user-attachments/assets/d5ecc10d-8693-40b0-ba76-782c7c17c455" />



