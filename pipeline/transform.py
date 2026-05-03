import sys
import yaml
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, cast

def transform(spark: SparkSession, config_path: str):
    with open(config_path, 'r') as f:
        config = yaml.safe_load(f)
        
    in_paths = config['paths']['output']['bronze']
    out_paths = config['paths']['output']['silver']
    
    # 1. Customers: deduplicate on customer_id, cast dob
    df_cust = spark.read.format("delta").load(in_paths['customers'])
    df_cust = df_cust.dropDuplicates(["customer_id"]) \
                     .withColumn("dob", to_date(col("dob"), "yyyy-MM-dd"))
    df_cust.write.format("delta").mode("overwrite").save(out_paths['customers'])

    # 2. Accounts: deduplicate on account_id, cast dates & decimals
    df_acc = spark.read.format("delta").load(in_paths['accounts'])
    df_acc = df_acc.dropDuplicates(["account_id"]) \
                   .withColumn("open_date", to_date(col("open_date"), "yyyy-MM-dd")) \
                   .withColumn("last_activity_date", to_date(col("last_activity_date"), "yyyy-MM-dd")) \
                   .withColumn("credit_limit", col("credit_limit").cast("decimal(18,2)")) \
                   .withColumn("current_balance", col("current_balance").cast("decimal(18,2)"))
    df_acc.write.format("delta").mode("overwrite").save(out_paths['accounts'])

    # 3. Transactions: deduplicate on transaction_id, cast dates & decimals
    df_txn = spark.read.format("delta").load(in_paths['transactions'])
    df_txn = df_txn.dropDuplicates(["transaction_id"]) \
                   .withColumn("transaction_date", to_date(col("transaction_date"), "yyyy-MM-dd")) \
                   .withColumn("amount", col("amount").cast("decimal(18,2)"))
    df_txn.write.format("delta").mode("overwrite").save(out_paths['transactions'])

if __name__ == "__main__":
    spark = SparkSession.builder.appName("DE-Challenge-Transform").getOrCreate()
    transform(spark, sys.argv[1] if len(sys.argv) > 1 else "/data/config/pipeline_config.yaml")
