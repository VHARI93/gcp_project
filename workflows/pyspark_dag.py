# import all modules
import airflow
from airflow import DAG
from datetime import timedelta
from airflow.utils.dates import days_ago
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocCreateClusterOperator,
    DataprocStopClusterOperator,
    DataprocSubmitJobOperator,
)
from great_expectations_provider.operators.great_expectations import GreatExpectationsOperator
from airflow.providers.google.cloud.operators.pubsub import PubSubPublishMessageOperator

# define the variables
PROJECT_ID = "avd-databricks-demo"
REGION = "us-east1"
CLUSTER_NAME = "my-demo-cluster"
COMPOSER_BUCKET = "us-central1-demo-instance-a649b781-bucket" ## change this 

GCS_JOB_FILE_1 = f"gs://{COMPOSER_BUCKET}/data/INGESTION/hospitalA_mysqlToLanding.py"
PYSPARK_JOB_1 = {
    "reference": {"project_id": PROJECT_ID},
    "placement": {"cluster_name": CLUSTER_NAME},
    "pyspark_job": {"main_python_file_uri": GCS_JOB_FILE_1},
}

GCS_JOB_FILE_2 = f"gs://{COMPOSER_BUCKET}/data/INGESTION/claims.py"
PYSPARK_JOB_2 = {
    "reference": {"project_id": PROJECT_ID},
    "placement": {"cluster_name": CLUSTER_NAME},
    "pyspark_job": {"main_python_file_uri": GCS_JOB_FILE_2},
}


CLUSTER_CONFIG = {
  "master_config": {
    "num_instances": 1,
    "machine_type_uri": "n2d-standard-8",
    "disk_config": {
      "boot_disk_type": "pd-standard",
      "boot_disk_size_gb": 32
    },

  },
  "worker_config": {
    "num_instances": 2,
    "machine_type_uri": "n2d-standard-8",
    "disk_config": {
      "boot_disk_type": "pd-standard",
      "boot_disk_size_gb": 32
    },

  },
  "software_config": {
    "optional_components": [
      "JUPYTER",

    ],
    "image_version": "2.0-debian10",

  },
  "initialization_actions": [
    {
      "executable_file": "gs://goog-dataproc-initialization-actions-us-east1/connectors/connectors.sh"
    }
  ],
  "metadata": {
    "bigquery-connector-version": "1.2.0",
    "spark-bigquery-connector-version": "0.21.0"
  },
  "properties": {
    "yarn:yarn.nodemanager.remote-app-log-dir":"gs://bucket-name/directory-name/yarn-logs",
    "spark:spark.history.fs.logDirectory":"gs://bucket-name/directory-name/spark-job-history",
    "spark:spark.eventLog.dir":"gs://bucket-name/directory-name/spark-job-history",
    "mapred:mapreduce.jobhistory.done-dir":"gs://bucket-name/directory-name/mapreduce-job-history/done",
    "mapred:mapreduce.jobhistory.intermediate-done-dir":"gs://bucket-name/directory-name/mapreduce-job-history/intermediate-done",
    "spark:spark.history.fs.gs.outputstream.type":"FLUSHABLE_COMPOSITE",
    "spark:spark.history.fs.gs.outputstream.sync.min.interval.ms":"1000ms"
  }
}
# configure GCS lifecyle policy for PHS bucket to 90 days, so that it would increase the performance of Spark UI
# also set SPARK_DAEMON_MEMORY to 8 or 16 gb if multiple users are using PHS SPARK UI (default is 3.8 gb)


ARGS = {
    "owner": "SHAIK SAIDHUL",
    "start_date": None,
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "email": ["***@gmail.com"],
    "email_on_success": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5)
}

# define the dag
with DAG(
    dag_id="pyspark_dag",
    schedule_interval=None,
    description="DAG to start a Dataproc cluster, run PySpark jobs, and stop the cluster",
    default_args=ARGS,
    tags=["pyspark", "dataproc", "etl", "marvel"]
) as dag:
    
    # define the Tasks
    start_cluster = DataprocCreateClusterOperator(
        task_id="start_cluster",
        project_id=PROJECT_ID,
        region=REGION,
        cluster_name=CLUSTER_NAME,
        cluster_config=CLUSTER_CONFIG
    )

    pyspark_task_1 = DataprocSubmitJobOperator(
        task_id="pyspark_task_1", 
        job=PYSPARK_JOB_1, 
        region=REGION, 
        project_id=PROJECT_ID
    )

    pyspark_task_2 = DataprocSubmitJobOperator(
        task_id="pyspark_task_2", 
        job=PYSPARK_JOB_2, 
        region=REGION, 
        project_id=PROJECT_ID
    )

    stop_cluster = DataprocStopClusterOperator(
        task_id="stop_cluster",
        project_id=PROJECT_ID,
        region=REGION,
        cluster_name=CLUSTER_NAME,
    )

    #https: // www.youtube.com / live / -uoPy7Sngys
    validate_productcategory_data = GreatExpectationsOperator(
        task_id="gx_validate_dimproducts",
        conn_id='bigquery_default',
        data_context_root_dir="great_expectations",
        data_asset_name="bronze_dataset.members",
        expectation_suite_name="dimproducts_suite",
        fail_task_on_validation_failure=False,
        return_json_dict=True,
    )

    m = {"data": b"Hello, World!", "attributes": {"type": "greeting"}}

    publish_message = PubSubPublishMessageOperator(
        project_id="my-project",
        topic="my_topic",
        messages=[m],
        create_topic=False,
        enable_message_ordering=False,  # required for message ordering in case of multiple messages passed. here not required. By defailt false
        dag=dag,
    )
    # the pubsub topic in turn triggers the cloud function (has triggger to get invoked on receiving msg from pubsub topic) to send email using smtp
    # def send_email(event, context):
    #     data_msg = base64.b64decode(event['data']).decode('utf-8')
# define the task dependencies
start_cluster >> pyspark_task_1 >> pyspark_task_2 >> stop_cluster >> validate_productcategory_data >> publish_message