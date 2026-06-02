import os
os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["PATH"] = "C:\\hadoop\\bin;" + os.environ["PATH"]
from pyspark.sql import functions as F

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DateType, DoubleType

spark = SparkSession.builder \
    .appName("TransactionPipeline") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

schema = StructType([
    StructField("transaction_id",   IntegerType(), nullable=True),
    StructField("customer_id",      IntegerType(), nullable=True),
    StructField("amount",           DoubleType(),  nullable=True),
    StructField("type",             StringType(),  nullable=True),
    StructField("transaction_date", DateType(),    nullable=True)
])

schema_customers = StructType([
    StructField("customer_id", IntegerType(), nullable=True),
    StructField("customer_name", StringType(), nullable=True),
    StructField("city", StringType(), nullable=True),
    StructField("account_type", StringType(), nullable=True)
])

df = spark.read \
    .option("header", "true") \
    .schema(schema) \
    .csv("transactions.csv")

df_customers = spark.read \
    .option("header", "true") \
    .schema(schema_customers) \
    .csv("customers.csv")

# Define both DataFrames first
valid_df   = df.filter(df["customer_id"].isNotNull() & df["amount"].isNotNull())
invalid_df = df.filter(df["customer_id"].isNull()    | df["amount"].isNull())

#Join valid_df to the customers DataFrame on customer_id using a left join to create enriched_df
enriched_df = valid_df.join(df_customers, on="customer_id", how="left")

#Build separate aggregations for purchases, refunds, num_refunds, and refund_rate_pct
summary = enriched_df.groupBy("customer_id").agg(
    F.first("customer_name").alias("customer_name"),
    F.first("account_type").alias("account_type"),
    F.sum(F.when(F.col("type") == "purchase", F.col("amount"))).alias("total_purchases"),
    F.sum(F.when(F.col("type") == "refund",   F.col("amount"))).alias("total_refunds"),
    F.count(F.when(F.col("type") == "refund", F.col("amount"))).alias("num_refunds")
).fillna(0)

#add refund_rate_pct and risk_category to summary
summary = summary.withColumn(
    "refund_rate_pct",
    F.round(F.col("total_refunds") / F.when(F.col("total_purchases") == 0, None).otherwise(F.col("total_purchases")) * 100, 1)
).withColumn(
    "risk_category",
    F.when(F.col("refund_rate_pct") > 50, "high")
     .when((F.col("total_purchases") == 0) & (F.col("total_refunds") < 0), "high")
     .when(F.col("refund_rate_pct") > 20, "medium")
     .otherwise("low")
)

summary = summary.fillna({"refund_rate_pct": 0.0})

#Filter summary to only high and medium risk customers, save to risk_report_df, then write it as Parquet to a folder called risk_report_spark
risk_report_df = summary.filter(F.col("risk_category").isin("high", "medium"))
risk_report_df.write.mode("overwrite").parquet("risk_report_spark")

summary.show()
print(f"Risk report written to: risk_report_spark")
print(f"High/Medium risk customers: {risk_report_df.count()}")