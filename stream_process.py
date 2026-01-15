from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, col, current_timestamp
from pyspark.sql.functions import udf
from pyspark.sql.types import ArrayType, StringType
from kafka import KafkaProducer
import json
import spacy

# ------------------------------------------
# LOAD SPACY MODEL (LOCAL EXECUTION)
# ------------------------------------------
nlp = spacy.load("en_core_web_sm")

def extract_entities(text):
    if text is None:
        return []
    doc = nlp(text)
    return [ent.text for ent in doc.ents if "\\" not in ent.text]

extract_entities_udf = udf(extract_entities, ArrayType(StringType()))

# ------------------------------------------
# KAFKA PRODUCER → SEND TO topic2
# ------------------------------------------
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

# ------------------------------------------
# SPARK SESSION
# ------------------------------------------
spark = (
    SparkSession.builder
        .appName("Kafka-NER-Entity-Count")
        .master("local[*]")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config(
            "spark.jars",
            ",".join([
                "/Users/sravya/Downloads/python-Kafka-WordCount/jars/kafka-clients-3.4.0.jar",
                "/Users/sravya/Downloads/python-Kafka-WordCount/jars/spark-sql-kafka-0-10_2.12-3.4.3.jar",
                "/Users/sravya/Downloads/python-Kafka-WordCount/jars/spark-streaming-kafka-0-10_2.12-3.4.3.jar",
                "/Users/sravya/Downloads/python-Kafka-WordCount/jars/spark-token-provider-kafka-0-10_2.12-3.4.3.jar",
                "/Users/sravya/Downloads/python-Kafka-WordCount/jars/commons-pool2-2.11.1.jar"
            ])
        )
        .getOrCreate()
)

# ------------------------------------------
# READ FROM Kafka topic1
# ------------------------------------------
df = (
    spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("subscribe", "wordcount")
        .load()
        .selectExpr("CAST(value AS STRING)")
)

# ------------------------------------------
# APPLY NER AND COUNT ENTITIES
# ------------------------------------------
entity_df = (
    df.withColumn("entities", extract_entities_udf(col("value")))
      .withColumn("ts", current_timestamp())
      .select(explode(col("entities")).alias("entity"), col("ts"))
      .groupBy("entity", "ts")
      .count()
)

# ------------------------------------------
# SEND RESULTS TO Kafka topic2
# ------------------------------------------
def send_to_kafka(batch_df, batch_id):
    rows = batch_df.collect()
    for row in rows:
        record = {
            "entity": row["entity"],
            "count": row["count"],
            "@timestamp": row["ts"].isoformat()
        }
        producer.send("topic2", value=record)
        print("📤 Sent to topic2:", record)

# ------------------------------------------
# START STREAMING
# ------------------------------------------
(
    entity_df.writeStream
        .outputMode("update")      # update mode → best for counting
        .foreachBatch(send_to_kafka)
        .start()
        .awaitTermination()
)
