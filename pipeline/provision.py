import sys
import yaml
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, current_date, floor, datediff, when, lit, 
    conv, substring, sha2, to_timestamp, concat_ws, broadcast
)

def provision(spark: SparkSession, config_path: str):
    with open(config_path, 'r') as f:
        config = yaml.safe_load(f)
        
    silver = config['paths']['output']['silver']
    gold = config['paths']['output']['gold']
    
    df_cust = spark.read.format("delta").load(silver['customers'])
    df_acc = spark.read.format("delta").load(silver['accounts'])
    df_txn = spark.read.format("delta").load(silver['transactions'])

    def gen_sk(col_name):
        return conv(substring(sha2(col(col_name), 256), 1, 15), 16, 10).cast("bigint")

    age_col = floor(datediff(current_date(), col("dob")) / 365.25)
    dim_cust = df_cust.withColumn("customer_sk", gen_sk("customer_id")) \
        .withColumn("age_band", 
            when(age_col >= 65, "65+")
            .when(age_col >= 56, "56-65")
            .when(age_col >= 46, "46-55")
            .when(age_col >= 36, "36-45")
            .when(age_col >= 26, "26-35")
            .when(age_col >= 18, "18-25")
            .otherwise(lit(None))
        ).select(
            "customer_sk", "customer_id", "gender", "province", 
            "income_band", "segment", col("risk_score").cast("int"), 
            "kyc_status", "age_band"
        )
    dim_cust.write.format("delta").mode("overwrite").save(gold['dim_customers'])

    dim_acc = df_acc.withColumn("account_sk", gen_sk("account_id")) \
        .withColumnRenamed("customer_ref", "customer_id") \
        .select(
            "account_sk", "account_id", "customer_id", "account_type",
            "account_status", "open_date", "product_tier", "digital_channel",
            "credit_limit", "current_balance", "last_activity_date"
        )
    dim_acc.write.format("delta").mode("overwrite").save(gold['dim_accounts'])

    df_txn = df_txn.withColumn(
        "transaction_timestamp", 
        to_timestamp(concat_ws(" ", col("transaction_date"), col("transaction_time")), "yyyy-MM-dd HH:mm:ss")
    ).withColumn("currency", lit("ZAR"))
    
    fact = df_txn.alias("t") \
        .join(broadcast(dim_acc.alias("a")), col("t.account_id") == col("a.account_id"), "left") \
        .join(broadcast(dim_cust.alias("c")), col("a.customer_id") == col("c.customer_id"), "left")
        
    fact = fact.withColumn("transaction_sk", gen_sk("t.transaction_id")) \
        .withColumn("account_sk", col("a.account_sk")) \
        .withColumn("customer_sk", col("c.customer_sk")) \
        .withColumn("province", col("t.location.province")) \
        .withColumn("dq_flag",
            when(col("a.account_sk").isNull(), "ORPHANED_ACCOUNT")
            .when(col("t.amount").isNull(), "NULL_REQUIRED")
            .otherwise(lit(None))
        ).select(
            "transaction_sk", col("t.transaction_id"), "account_sk", "customer_sk",
            col("t.transaction_date"), "transaction_timestamp", col("t.transaction_type"),
            col("t.merchant_category"), col("t.amount"), "currency", col("t.channel"),
            "province", "dq_flag", col("t.ingestion_timestamp")
        )
        
    fact.write.format("delta").mode("overwrite").save(gold['fact_transactions'])

if __name__ == "__main__":
    spark = SparkSession.builder \
        .appName("DE-Challenge-Provision") \
        .config("spark.sql.shuffle.partitions", "2") \
        .getOrCreate()
    provision(spark, sys.argv[1] if len(sys.argv) > 1 else "/data/config/pipeline_config.yaml")
