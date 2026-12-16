from airflow import DAG
from airflow.providers.google.cloud.operators.dataproc import DataprocSubmitJobOperator
from airflow.providers.google.cloud.operators.dataproc import DataprocCreateClusterOperator
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from airflow.models import Variable

from datetime import timedelta



default_args = {
    'owner': 'varinder',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(seconds=10)
}

dag = DAG(
    'streaming_kafka_data',
    default_args=default_args,
    description='Streaming Kafka data!!!',
    schedule_interval=timedelta(days=1),
    start_date=days_ago(1),
    catchup=False
)


CLUSTER_CONFIG = {
    "master_config": {
        "num_instances": 1,
        "machine_type_uri": "e2-standard-2",
        "disk_config": {
            "boot_disk_type": "pd-balanced",
            "boot_disk_size_gb": 50
        }
    },
    "worker_config": {
        "num_instances": 0
    },
    "software_config": {
        "properties": {
        "dataproc:dataproc.allow.zero.workers": "true"
        }
    }
}


create_cluster = DataprocCreateClusterOperator(
                task_id = "creating_cluster_if_not_exists",
                project_id = "hhspark-cluster",
                cluster_name  = "streamingdatacluster",
                region  = "us-east1",
                use_if_exists = True,
                cluster_config=CLUSTER_CONFIG,
                dag = dag

)


PYSPARK_JOB = {
    "placement": {
        "cluster_name": "streamingdatacluster"
    },
    "pyspark_job": {
        "main_python_file_uri": "gs://airflow_kafka_mongodb_streaming/pyspark_job/kafka_consumer.py",
        "properties": {
            "spark.jars.packages": ",".join([
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
                "org.apache.spark:spark-avro_2.12:3.5.1"
            ])
        }
    }
}
submit_job = DataprocSubmitJobOperator(
            task_id = "submit_stream",
            job=PYSPARK_JOB,
            region  = "us-east1",
            asynchronous=True,
            dag=dag
)

def save_job_id(ti):
    job_id = ti.xcom_pull(task_ids="submit_stream")
    Variable.set('kafka_stream_job_id', job_id)



save_id = PythonOperator(
    task_id='save_job_id',
    python_callable=save_job_id
)



create_cluster >> submit_job >> save_id