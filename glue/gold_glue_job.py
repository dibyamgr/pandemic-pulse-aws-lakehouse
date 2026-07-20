import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

from src.gold.gold_pipeline import (
    run_gold_pipeline,
)


# Read parameters from the AWS Glue Console.
args = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "BUCKET_NAME",
        "SILVER_PREFIX",
        "GOLD_PREFIX",
    ],
)


# Create Spark through AWS Glue.
spark_context = SparkContext()

glue_context = GlueContext(
    spark_context
)

spark = glue_context.spark_session


# Start Glue job tracking.
job = Job(glue_context)

job.init(
    args["JOB_NAME"],
    args,
)


bucket_name = args["BUCKET_NAME"]


# Build the full Silver path.
silver_path = (
    f"s3://{bucket_name}/"
    f"{args['SILVER_PREFIX']}"
)


# Build the full Gold path.
gold_path = (
    f"s3://{bucket_name}/"
    f"{args['GOLD_PREFIX']}"
)


# Run the reusable Gold pipeline.
run_gold_pipeline(
    spark=spark, 
    silver_path=silver_path,
    gold_path=gold_path,
)


# Mark the AWS Glue run as complete.
job.commit()