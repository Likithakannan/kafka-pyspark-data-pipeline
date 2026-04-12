from lib import ConfigLoader
from pyspark.sql.functions import col, when, count,lit
from pyspark.sql.window import Window

def get_account_schema():
    schema = """load_date date,active_ind int,account_id string,
        source_sys string,account_start_date timestamp,
        legal_title_1 string,legal_title_2 string,
        tax_id_type string,tax_id string,branch_code string,country string"""
    return schema


def get_party_schema():
    schema = """load_date date,account_id string,party_id string,
    relation_type string,relation_start_date timestamp"""
    return schema


def get_address_schema():
    schema = """load_date date,party_id string,address_line_1 string,
    address_line_2 string,city string,postal_code string,
    country_of_address string,address_start_date date"""
    return schema

def read_accounts(spark, env, enable_hive, hive_db):
    runtime_filter = ConfigLoader.get_data_filter(env, "account.filter")

    if enable_hive:
        accounts_df = spark.sql("select * from " + hive_db + ".accounts").where(runtime_filter)
    else:
        accounts_df = spark.read \
            .format("csv") \
            .option("header", "true") \
            .option("nullValue", "null") \
            .schema(get_account_schema()) \
            .load("test_data/accounts/") \
            .where(runtime_filter)

    #  Add error reason column
    accounts_df = accounts_df.withColumn(
        "error_reason",
        when(col("account_id").isNull(), "Missing account_id")
        .otherwise(None)
    )

    #  Detect duplicates by account_id
    window_spec = Window.partitionBy("account_id")
    accounts_df = accounts_df.withColumn("dup_count", count("account_id").over(window_spec))
    accounts_df = accounts_df.withColumn(
        "error_reason",
        when(col("dup_count") > 1, "Duplicate account_id").otherwise(col("error_reason"))
    )

    #  Split valid vs invalid
    valid_df = accounts_df.filter(col("error_reason").isNull()).select("load_date","active_ind","account_id","source_sys","account_start_date","legal_title_1","legal_title_2","tax_id_type","tax_id","branch_code","country")
    invalid_df = accounts_df.filter(col("error_reason").isNotNull())

    #  Route invalid records to file/log
    invalid_df.coalesce(1) \
    .write \
    .mode("overwrite") \
    .format("json") \
    .save("test_data/invalid_data/accounts_invalid/")

    return valid_df

def read_parties(spark, env, enable_hive, hive_db):
    runtime_filter = ConfigLoader.get_data_filter(env, "party.filter")
    if enable_hive:
        party_df = spark.sql("select * from " + hive_db + ".parties").where(runtime_filter)
    else:
        party_df=spark.read \
                .format("csv") \
                .option("header", "true") \
                .option("nullValue", "null") \
                .schema(get_party_schema()) \
                .load("test_data/parties/") \
                .where(runtime_filter)
    
#  Add error reason column
    party_df = party_df.withColumn(
        "error_reason",
        when(col("party_id").isNull(), "Missing party_id")
        .otherwise(None)
    )

    #  Detect duplicates by party_id
    window_spec = Window.partitionBy("party_id")
    party_df = party_df.withColumn("dup_count", count("party_id").over(window_spec))
    party_df = party_df.withColumn(
        "error_reason",
        when(col("dup_count") > 1, "Duplicate party_id").otherwise(col("error_reason"))
    )
    orphan_parties = party_df.join(read_accounts(spark,"LOCAL",False,hive_db), "account_id", "left_anti") \
    .withColumn("error_reason", lit("Party has no matching Account ID or having invalid record in account table"))

    #  Split valid vs invalid
    valid_df = party_df.filter(col("error_reason").isNull()).select("load_date","account_id","party_id","relation_type","relation_start_date")
    valid_df = valid_df.exceptAll(orphan_parties.select("load_date","account_id","party_id","relation_type","relation_start_date"))
    invalid_df = party_df.filter(col("error_reason").isNotNull())
    invalid_df = invalid_df.unionByName(orphan_parties)

    #  Route invalid records to file/log
    invalid_df.coalesce(1) \
    .write \
    .mode("overwrite") \
    .format("json") \
    .save("test_data/invalid_data/party_invalid/")

    return valid_df

def read_address(spark, env, enable_hive, hive_db):
    runtime_filter = ConfigLoader.get_data_filter(env, "address.filter")
    if enable_hive:
        address_df = spark.sql("select * from " + hive_db + ".party_address").where(runtime_filter)
    else:
        address_df = spark.read \
            .format("csv") \
            .option("header", "true") \
            .option("nullValue", "null") \
            .schema(get_address_schema()) \
            .load("test_data/party_address/") \
            .where(runtime_filter)
        
    address_df = address_df.withColumn(
        "error_reason",lit(None)
    )        
        
    orphan_address = address_df.join(read_parties(spark,"LOCAL",False,hive_db), "party_id", "left_anti") \
    .withColumn("error_reason", lit("Address has no matching Party ID or having invalid record in party table"))

    valid_df = address_df.filter(col("error_reason").isNull()).select("load_date","party_id","address_line_1","address_line_2","city","postal_code","country_of_address","address_start_date")
    valid_df = valid_df.exceptAll(orphan_address.select("load_date","party_id","address_line_1","address_line_2","city","postal_code","country_of_address","address_start_date"))
    invalid_df = address_df.filter(col("error_reason").isNotNull())
    invalid_df = invalid_df.unionByName(orphan_address)

    #  Route invalid records to file/log
    invalid_df.coalesce(1) \
    .write \
    .mode("overwrite") \
    .format("json") \
    .save("test_data/invalid_data/address_invalid/")
    
    return valid_df
