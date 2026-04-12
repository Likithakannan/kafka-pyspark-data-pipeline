from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp,date_format
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, ArrayType
from lib import ConfigLoader,Utils

# Define Schema 

def get_kafka_data(spark, conf):
    schema = StructType([

        # -----------------------------
        # Event Header
        # -----------------------------
        StructField("eventHeader", StructType([
            StructField("eventIdentifier", StringType(), True),
            StructField("eventType", StringType(), True),
            StructField("majorSchemaVersion", IntegerType(), True),
            StructField("minorSchemaVersion", IntegerType(), True),
            StructField("eventDateTime", StringType(), True)
        ]), True),

        # -----------------------------
        # Keys (Array)
        # -----------------------------
        StructField("keys", ArrayType(
            StructType([
                StructField("keyField", StringType(), True),
                StructField("keyValue", StringType(), True)
            ])
        ), True),

        # -----------------------------
        # Payload
        # -----------------------------
        StructField("payload", StructType([
            StructField("contractIdentifier", StringType(), True),
            StructField("sourceSystemIdentifier", StringType(), True),
            StructField("contactStartDateTime", StringType(), True),
            StructField("contractTitle", StringType(), True),
            StructField("taxIdentifier", StringType(), True),
            StructField("contractBranchCode", StringType(), True),
            StructField("contractCountry", StringType(), True),
            StructField("partyRelations", StringType(), True)
        ]), True)

    ])

    inner_schema = StructType([
        StructField("operation", StringType(), True),
        StructField("newValue", StringType(), True)
    ])

    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", conf["kafka.bootstrap.servers"]) \
        .option("subscribe",conf["kafka.topic"]) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()


    # Convert value to string

    df = df.selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)")

    # Parse JSON

    parsed_df = df.withColumn(
        "json_data",
        from_json(col("value"), schema)
    )

    final_df = parsed_df.select(
        col("json_data.eventHeader.*"),
        col("json_data.payload.*"),
        col("json_data.keys")
    ).withColumn(
        "processed_time",
        current_timestamp()
    )


    final_df = final_df.withColumn(
        "account_id",
        from_json(col("contractIdentifier"), inner_schema).getField("newValue")
    )

    final_df = final_df.withColumn(
        "batch_time",
        date_format(col("processed_time"), "yyyy-MM-dd_HH-mm-ss")
    )

    # Handle bad records

    valid_df = final_df.filter(col("account_id").isNotNull())
    invalid_df = final_df.filter(col("account_id").isNull())

    query = valid_df.writeStream \
        .format("json") \
        .option("path", "output/valid_data") \
        .option("checkpointLocation", "output/checkpoint_valid") \
        .partitionBy("batch_time") \
        .outputMode("append") \
        .start()


    bad_query = invalid_df.writeStream \
        .format("json") \
        .option("path", "invalid_data/output/") \
        .option("checkpointLocation", "invalid_data/output/checkpoint_invalid") \
        .partitionBy("batch_time") \
        .outputMode("append") \
        .start()


    # Await termination

    query.awaitTermination()
    bad_query.awaitTermination()