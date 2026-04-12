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

    # spark = Utils.get_spark_session(spark)
    # conf = ConfigLoader.get_config(conf)
    # 3. Read from Kafka

    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", conf["kafka.bootstrap.servers"]) \
        .option("subscribe",conf["kafka.topic"]) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()


    # 4. Convert value to string

    df = df.selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)")
    # debug_query = df.writeStream \
    #     .format("console") \
    #     .outputMode("append") \
    #     .start()

    # 5. Parse JSON

    parsed_df = df.withColumn(
        "json_data",
        from_json(col("value"), schema)
    )

    # account_id = df.withColumn(
    #     "contractIdentifier",
    #     from_json(col("contractIdentifier"), inner_schema).getField("newValue")
    # )
    # 6. Extract fields + transform

    final_df = parsed_df.select(
        col("json_data.eventHeader.*"),
        col("json_data.payload.*"),
        col("json_data.keys")
    ).withColumn(
        "processed_time",
        current_timestamp()
    )

    # parsed_df.select("value", "json_data").writeStream \
    #     .format("console") \
    #     .start()

    final_df = final_df.withColumn(
        "account_id",
        from_json(col("contractIdentifier"), inner_schema).getField("newValue")
    )

    final_df = final_df.withColumn(
        "batch_time",
        date_format(col("processed_time"), "yyyy-MM-dd_HH-mm-ss")
    )

    # final_df.select("account_id").writeStream \
    #     .format("console") \
    #     .option("truncate", "false") \
    #     .start()

    # 7. Handle bad records

    valid_df = final_df.filter(col("account_id").isNotNull())
    invalid_df = final_df.filter(col("account_id").isNull())

    query = valid_df.writeStream \
        .format("json") \
        .option("path", "output/valid_data") \
        .option("checkpointLocation", "output/checkpoint_valid") \
        .partitionBy("batch_time") \
        .outputMode("append") \
        .start()

    #.partitionBy("batch_time") \
    # 8. Write valid data to JSON
    # query = final_df.writeStream \
    #     .format("json") \
    #     .option("path", "output/test_output") \
    #     .option("checkpointLocation", "output/test_checkpoint") \
    #     .outputMode("append") \
    #     .start()

    # 9. Write invalid data separately

    bad_query = invalid_df.writeStream \
        .format("json") \
        .option("path", "invalid_data/output/") \
        .option("checkpointLocation", "invalid_data/output/checkpoint_invalid") \
        .partitionBy("batch_time") \
        .outputMode("append") \
        .start()


    # 10. Await termination

    query.awaitTermination()
    bad_query.awaitTermination()