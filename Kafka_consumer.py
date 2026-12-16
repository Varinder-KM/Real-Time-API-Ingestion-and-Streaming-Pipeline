
kafka_consumer.py
100%
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, expr, from_avro, udf
from pyspark.sql.type import IntegerType

from confluent_kafka.schema_registry import SchemaRegistryClient


# --------------------------------------------------
# 1. Create Spark Session
# --------------------------------------------------

spark = (
    SparkSession.builder
    .appName("Kafka-Avro-Streaming")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# --------------------------------------------------
# 2. Fetch Avro Schema from Confluent Schema Registry
# --------------------------------------------------

def get_avro_schema():
    schema_client = SchemaRegistryClient({
        'url': '',
        '': ''
    })

    schema_str = schema_client.get_latest_version('users-value').schema.schema_str
    return schema_str


avro_schema = get_avro_schema()

print("Avro Schema fetched successfully")


# --------------------------------------------------
# 3. Read Stream from Kafka
# --------------------------------------------------

kafka_df = (
    spark.readStream
    .format("kafka")
    .option(
        "kafka.bootstrap.servers",
        KAFKA_BOOTSTRAP_SERVERS
    )
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "latest")

    # Confluent Cloud authentication
    .option("kafka.security.protocol", "SASL_SSL")
    .option("kafka.sasl.mechanism", "PLAIN")
    .option(
        "kafka.sasl.jaas.config",
        f'org.apache.kafka.common.security.plain.PlainLoginModule required '
        f'username="{KAFKA_API_KEY}" '
        f'password="{KAFKA_API_SECRET}";'
    )

    .load()
)


# --------------------------------------------------
# 4. Extract Confluent Schema ID and Avro Payload
# --------------------------------------------------

# Confluent wire format:
# Byte 0       -> Magic byte
# Bytes 1-4    -> Schema ID
# Remaining    -> Avro payload

# First, extract the schema ID.
# The Schema ID is a 4-byte big-endian integer.

def extract_schema_id(value):

    if value is None or len(value) < 6:
        return None

    if value[0] != 0:
        return None

    return int.from_bytes(value[1:5], byteorder="big")


schema_id_udf = udf(extract_schema_id, IntegerType())

decoded_df = (
    kafka_df
    .withColumn(
        "schema_id",
        schema_id_udf(col("value"))
    )
    .withColumn(
        "avro_payload",
        expr("substring(value, 6, length(value) - 5)")
    )
)


# --------------------------------------------------
# 5. Validate Schema ID
# --------------------------------------------------

# This example assumes all messages use the same schema ID.
SCHEMA_ID = '100006'
valid_df = decoded_df.filter(
    col("schema_id") == SCHEMA_ID
)


# --------------------------------------------------
# 6. Deserialize Avro Data
# --------------------------------------------------

parsed_df = valid_df.withColumn(
    "data",
    from_avro(
        col("avro_payload"),
        avro_schema
    )
)


# --------------------------------------------------
# 7. Flatten the Avro Structure
# --------------------------------------------------

final_df = parsed_df.select(
    col("data.*"),
    col("topic"),
    col("partition"),
    col("offset"),
    col("timestamp")
)


# --------------------------------------------------
# 8. Start Streaming Query
# --------------------------------------------------
Mongo_URI = "mongodb+srv://varinderkumarsd_db_user:C9QNSov7348Nv2dH@mongodbcluster.j6i8ece.mongodb.net/"
DataBase = "streaming_db"
Collection = "users"

def write_to_mongodb(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    print("Proccessing micro-batch: ", batch_id)
    (
        batch_df.write
        .format('mongodb')
        .mode('append')
        .option('connection.uri', Mongo_URI)
        .option('database', DataBase)
        .option('collection', Collection)
        .save()
    )

query = (
    final_df.writeStream
    .foreachBatch(write_to_mongodb)
    .outputMode("append")
    .option('checkpointLocation', 'gs://airflow_kafka_mongodb_streaming/checkpoints_kafka' )
    .start()
)

query.awaitTermination()



Displaying Architecture.png.