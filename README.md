# Real-Time API Data Ingestion & Streaming Pipeline

An end-to-end data engineering project that fetches data from an
external API, publishes it to Apache Kafka, processes incoming messages
with PySpark Structured Streaming, and stores the processed records in
MongoDB Atlas.

## Project Overview

The pipeline separates data ingestion, message streaming, stream
processing, and storage into independent components. Python handles API
ingestion, Kafka acts as the messaging layer, PySpark performs stream
processing, and MongoDB Atlas serves as the target database.

Google Cloud Composer (Apache Airflow) is used for orchestration, while
Google Cloud Dataproc provides the managed environment for running the
Spark streaming application.

## Architecture

``` text
External API
    |
    v
Python Producer
(fetches, filters and publishes records)
    |
    v
Apache Kafka
(message stream / topic)
    |
    v
PySpark Structured Streaming
(consume, parse and transform records)
    |
    v
MongoDB Atlas
(processed data storage)

Orchestration and execution:
Google Cloud Composer (Apache Airflow)
                 |
                 v
       Google Cloud Dataproc
       (runs the Spark streaming job)
```

## Technology Stack

  -----------------------------------------------------------------------
  Component               Technology              Responsibility
  ----------------------- ----------------------- -----------------------
  Data source             External REST API       Supplies source data

  Producer                Python                  Fetches, filters and
                                                  publishes records

  Messaging               Apache Kafka            Buffers and distributes
                                                  streaming messages

  Stream processing       PySpark Structured      Consumes and transforms
                          Streaming               incoming records

  Destination             MongoDB Atlas           Stores processed
                                                  records

  Orchestration           Google Cloud Composer / Orchestrates and
                          Apache Airflow          monitors the workflow

  Execution environment   Google Cloud Dataproc   Runs the PySpark
                                                  streaming application
  -----------------------------------------------------------------------

## Data Flow

1.  **API ingestion:** The Python producer requests data from the
    external API.
2.  **Filtering and publishing:** The producer applies the required
    filtering/preparation logic and publishes records to a Kafka topic.
3.  **Streaming consumption:** The PySpark Structured Streaming
    application reads messages from Kafka.
4.  **Processing:** The Spark application parses and applies the
    required validation and transformation logic.
5.  **Persistence:** Processed records are written to MongoDB Atlas.
6.  **Orchestration:** Airflow coordinates the workflow, and Dataproc
    provides the managed Spark execution environment.

## Repository Structure

The exact filenames may differ depending on your implementation. A
typical layout is:

``` text
.
├── producer/
│   └── kafka_producer.py
├── streaming/
│   └── pyspark_streaming.py
├── airflow/
│   └── dags/
│       └── streaming_pipeline_dag.py
├── requirements.txt
├── .env.example
└── README.md
```

## Prerequisites

-   Python
-   Apache Kafka and a configured Kafka topic
-   PySpark with the required Kafka integration package
-   MongoDB Atlas cluster and database credentials
-   Google Cloud project with Cloud Composer and Dataproc configured, if
    running on GCP

## Configuration

Provide the connection details through environment variables or your
deployment's secret-management mechanism. Do not commit credentials to
GitHub.

Example `.env.example` (replace the placeholder values with your own):

``` env
API_URL=<your_api_endpoint>

KAFKA_BOOTSTRAP_SERVERS=<broker_host:port>
KAFKA_TOPIC=<your_topic_name>

MONGODB_URI=<your_mongodb_connection_string>
MONGODB_DATABASE=<your_database_name>
MONGODB_COLLECTION=<your_collection_name>
```

The actual variable names must match those read by your Python and
PySpark applications.

## Running the Pipeline

The commands and deployment steps depend on your repository
configuration and cloud setup. The general execution sequence is:

1.  Configure the API, Kafka and MongoDB connection settings.
2.  Ensure the Kafka broker is available and the target topic exists.
3.  Install the Python dependencies listed in `requirements.txt`.
4.  Start the Python producer so it can publish API records to Kafka.
5.  Submit or start the PySpark Structured Streaming application with
    the required Kafka and MongoDB dependencies.
6.  If using GCP orchestration, deploy the Airflow DAG to the Cloud
    Composer environment and configure it to run the streaming workload
    on Dataproc.
7.  Verify that processed records are appearing in the intended MongoDB
    Atlas collection.

> **Note:** Update this section with the exact commands, Kafka topic,
> Spark submission options, connector versions, and Airflow DAG schedule
> used in your implementation. Those deployment details are not visible
> in the architecture diagram.

## Key Design Benefits

-   **Decoupled components:** The producer and processing application
    communicate through Kafka rather than depending directly on each
    other.
-   **Streaming processing:** PySpark Structured Streaming processes
    data as messages arrive.
-   **Flexible storage:** MongoDB stores processed records in a
    document-oriented format.
-   **Cloud execution:** Dataproc provides a managed environment for
    Spark workloads.
-   **Workflow orchestration:** Cloud Composer / Airflow provides a
    central place to coordinate and monitor pipeline tasks.

## Demonstration

**Project demonstration video:** \[Add your YouTube demonstration link
here\]

The demonstration should cover the architecture, API producer, Kafka
topic, PySpark streaming application, MongoDB Atlas output, and the
Airflow/Dataproc orchestration.

## Future Enhancements

Possible enhancements, if not already implemented, include:

-   Add structured logging, metrics and alerting.
-   Configure and test Spark checkpointing and recovery.
-   Implement idempotent writes or deduplication where required.
-   Add data-quality checks and handling for malformed messages.
-   Secure credentials with a managed secrets service.

## Author

**Your Name**

Data Engineering \| Python \| SQL \| Apache Kafka \| PySpark \| MongoDB
\| GCP
