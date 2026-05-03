import sys
import yaml
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp

def ingest(spark: SparkSession, config_path: str):
    with open(config_path, 'r') as f:
        config = yaml.safe_load(f)
    
    in_paths = config['paths']['input']
    out_paths = config['paths']['output']['bronze']
    
    # 1. Accounts
    df_acc = spark.read.option("header", "true").csv(in_paths['accounts'])
    df_acc.withColumn("ingestion_timestamp", current_timestamp()) \
          .write.format("delta").mode("overwrite").save(out_paths['accounts'])

    # 2. Customers
    df_cust = spark.read.option("header", "true").csv(in_paths['customers'])
    df_cust.withColumn("ingestion_timestamp", current_timestamp()) \
           .write.format("delta").mode("overwrite").save(out_paths['customers'])

    # 3. Transactions
    df_txn = spark.read.json(in_paths['transactions'])
    df_txn.withColumn("ingestion_timestamp", current_timestamp()) \
          .write.format("delta").mode("overwrite").save(out_paths['transactions'])

if __name__ == "__main__":
    spark = SparkSession.builder.appName("DE-Challenge-Ingest").getOrCreate()
    ingest(spark, sys.argv[1] if len(sys.argv) > 1 else "/data/config/pipeline_config.yaml")
