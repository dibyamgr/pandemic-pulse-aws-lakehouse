import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

from src.silver.silver_pipeline import run_silver_pipeline


# --------------------------------------------------
# 1. Read arguments configured in the Glue Console
# --------------------------------------------------
args = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "BUCKET_NAME",
        "BRONZE_PREFIX",
        "SILVER_PREFIX",
    ],
)


# --------------------------------------------------
# 2. Start Spark and AWS Glue
# --------------------------------------------------
spark_context = SparkContext.getOrCreate()
glue_context = GlueContext(spark_context)
spark = glue_context.spark_session

job = Job(glue_context)
job.init(args["JOB_NAME"], args)


# Glue logger is easier to find in CloudWatch error/driver logs.
logger = glue_context.get_logger()


# --------------------------------------------------
# 3. Clean argument values
# --------------------------------------------------
bucket_name = args["BUCKET_NAME"].strip()
bronze_prefix = args["BRONZE_PREFIX"].strip().strip("/")
silver_prefix = args["SILVER_PREFIX"].strip().strip("/")


# --------------------------------------------------
# 4. Validate the bucket name
# --------------------------------------------------
if bucket_name.startswith("s3://"):
    raise ValueError(
        "BUCKET_NAME must contain only the bucket name, "
        "without s3://"
    )

if any(character.isspace() for character in bucket_name):
    raise ValueError(
        f"BUCKET_NAME contains invalid whitespace: {bucket_name!r}"
    )


# --------------------------------------------------
# 5. Build the S3 paths once
# --------------------------------------------------
bronze_path = f"s3://{bucket_name}/{bronze_prefix}"
silver_path = f"s3://{bucket_name}/{silver_prefix}"


# --------------------------------------------------
# 6. Write useful messages to CloudWatch
# --------------------------------------------------
logger.info("Starting PandemicPulse Silver pipeline")
logger.info(f"Bucket name: {bucket_name!r}")
logger.info(f"Bronze path: {bronze_path!r}")
logger.info(f"Silver path: {silver_path!r}")


# --------------------------------------------------
# 7. Run the reusable Silver pipeline
# --------------------------------------------------
run_silver_pipeline(
    spark=spark,
    bronze_path=bronze_path,
    silver_path=silver_path,
)


# --------------------------------------------------
# 8. Mark the job as complete
# --------------------------------------------------
logger.info("Silver pipeline completed successfully")
job.commit()