import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, current_timestamp, to_timestamp
from datetime import datetime

# Initialize Glue context
args = getResolvedOptions(sys.argv, [
    'JOB_NAME',
    'RAW_BUCKET',
    'GOLD_BUCKET',
    'DATABASE_NAME',
    'TABLE_NAME'
])

# Get optional S3 input path if triggered by Lambda
s3_input_path = None
if '--S3_INPUT_PATH' in sys.argv:
    s3_input_path = getResolvedOptions(sys.argv, ['S3_INPUT_PATH'])['S3_INPUT_PATH']

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Configure Spark for Iceberg
spark.conf.set("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
spark.conf.set("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog")
spark.conf.set("spark.sql.catalog.glue_catalog.warehouse", f"s3://{args['GOLD_BUCKET']}/")
spark.conf.set("spark.sql.catalog.glue_catalog.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
spark.conf.set("spark.sql.catalog.glue_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")

# Extract configuration
raw_bucket = args['RAW_BUCKET']
gold_bucket = args['GOLD_BUCKET']
database_name = args['DATABASE_NAME']
table_name = args['TABLE_NAME']
full_table_name = f"glue_catalog.{database_name}.{table_name}"

print(f"Starting Iceberg ETL Job")
print(f"Raw Bucket: {raw_bucket}")
print(f"Gold Bucket: {gold_bucket}")
print(f"Database: {database_name}")
print(f"Table: {table_name}")

# ====================================
# STEP 1: READ RAW DATA
# ====================================

if s3_input_path:
    input_path = s3_input_path
    print(f"Processing specific file: {input_path}")
else:
    input_path = f"s3://{raw_bucket}/input/*.csv"
    print(f"Processing all files from: {input_path}")

try:
    # Read CSV data
    raw_df = spark.read.format("csv") \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .load(input_path)
    
    print(f"Read {raw_df.count()} records from raw data")
    raw_df.show(10, truncate=False)
    
except Exception as e:
    print(f"Error reading raw data: {str(e)}")
    raise

# ====================================
# STEP 2: DATA CLEANING AND TRANSFORMATION
# ====================================

try:
    # Add processing timestamp
    cleaned_df = raw_df.withColumn("processing_timestamp", current_timestamp())
    
    # Handle timestamp column if it exists
    if "ts" in cleaned_df.columns:
        cleaned_df = cleaned_df.withColumn("ts", to_timestamp(col("ts")))
    else:
        # Add timestamp if not present
        cleaned_df = cleaned_df.withColumn("ts", current_timestamp())
    
    # Determine operation type (insert or update)
    if "op" in cleaned_df.columns:
        # If op column exists, use it
        cleaned_df = cleaned_df.withColumn(
            "operation_type",
            col("op")
        )
    else:
        # Default to INSERT for all records
        cleaned_df = cleaned_df.withColumn("operation_type", lit("I"))
    
    # Ensure id column is present (required for CDC)
    if "id" not in cleaned_df.columns:
        raise ValueError("Input data must contain an 'id' column for CDC operations")
    
    print("Data after cleaning:")
    cleaned_df.show(10, truncate=False)
    
except Exception as e:
    print(f"Error during data cleaning: {str(e)}")
    raise

# ====================================
# STEP 3: CREATE OR UPDATE ICEBERG TABLE
# ====================================

try:
    # Check if table exists
    table_exists = spark.catalog.tableExists(full_table_name)
    
    if not table_exists:
        print(f"Creating new Iceberg table: {full_table_name}")
        
        # Create the table with initial data
        # Remove operation_type column for table creation
        initial_df = cleaned_df.drop("operation_type")
        
        initial_df.writeTo(full_table_name) \
            .using("iceberg") \
            .tableProperty("format-version", "2") \
            .tableProperty("write.merge.mode", "merge-on-read") \
            .tableProperty("write.update.mode", "merge-on-read") \
            .tableProperty("write.delete.mode", "merge-on-read") \
            .create()
        
        print(f"Table created successfully with {initial_df.count()} records")
        
    else:
        print(f"Table exists. Performing MERGE operation (CDC)")
        
        # Create a temporary view for the new data
        cleaned_df.createOrReplaceTempView("updates")
        
        # Perform MERGE operation for CDC
        merge_query = f"""
        MERGE INTO {full_table_name} AS target
        USING updates AS source
        ON target.id = source.id
        WHEN MATCHED THEN
            UPDATE SET *
        WHEN NOT MATCHED THEN
            INSERT *
        """
        
        print(f"Executing MERGE query:\n{merge_query}")
        spark.sql(merge_query)
        
        print("MERGE operation completed successfully")
    
    # ====================================
    # STEP 4: VERIFY DATA AND COLLECT METRICS
    # ====================================
    
    # Read back the table to verify
    result_df = spark.read.format("iceberg").load(full_table_name)
    final_count = result_df.count()
    
    print(f"\n{'='*50}")
    print(f"Final table contains {final_count} records")
    print(f"{'='*50}\n")
    
    print("Sample of final data:")
    result_df.orderBy(col("id")).show(20, truncate=False)
    
    # Get table metadata
    print("\nTable Snapshots:")
    snapshots_df = spark.sql(f"SELECT * FROM {full_table_name}.snapshots")
    snapshots_df.show(truncate=False)
    
    print("\nTable History:")
    history_df = spark.sql(f"SELECT * FROM {full_table_name}.history")
    history_df.show(truncate=False)
    
    # Write summary statistics
    print("\nTable Statistics:")
    result_df.describe().show()
    
except Exception as e:
    print(f"Error during Iceberg table operations: {str(e)}")
    raise

# Commit the job
job.commit()
print("\nGlue job committed successfully")