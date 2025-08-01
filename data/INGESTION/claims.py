from pyspark.sql import SparkSession
from pyspark.sql.functions import input_file_name, when, concat_ws, col, lit

# Create Spark session
spark = SparkSession.builder \
                    .appName("Healthcare Claims Ingestion") \
                    .getOrCreate()

# configure variables
BUCKET_NAME = "healthcare-bucket-22032025"
CLAIMS_BUCKET_PATH = f"gs://{BUCKET_NAME}/landing/claims/*.csv"
BQ_TABLE = "avd-databricks-demo.bronze_dataset.claims"
TEMP_GCS_BUCKET = f"{BUCKET_NAME}/temp/"

# read from claims source
claims_df = spark.read.csv(CLAIMS_BUCKET_PATH, header=True)

# adding hospital source for future reference
claims_df = (claims_df
                .withColumn("datasource", 
                              when(input_file_name().contains("hospital2"), "hosb")
                             .when(input_file_name().contains("hospital1"), "hosa").otherwise("None")))
mandatory_cols = []
data_schema = claims_df.columns
missing_cols = set(mandatory_cols) - set(data_schema)

if missing_cols:
    raise Exception("Mandatory cols missing")

extra_cols = list(set(data_schema) - set(mandatory_cols))

if extra_cols:
    df = claims_df.select([col(c).cast("string") for c in claims_df.extra_cols])

    Data_df = df.withColumn("merge_addl_cols", concat_ws(", ", *extra_cols)) \
     \
        .select(ClaimID, TransactionID, PatientID, EncounterID, ProviderID, DeptID, ServiceDate, ClaimDate, PayorID, ClaimAmount, PaidAmount, ClaimStatus, PayorType, Deductible, Coinsurance, Copay, InsertDate, ModifiedDate, merge_addl_cols)

    Else:

    Data_df = df.withColumn("merge_addl_cols", lit("None") \
     \
        .select(ClaimID, TransactionID, PatientID, EncounterID, ProviderID, DeptID, ServiceDate, ClaimDate, PayorID, ClaimAmount, PaidAmount, ClaimStatus, PayorType, Deductible, Coinsurance, Copay, InsertDate, ModifiedDate, merge_addl_cols)

# dropping dupplicates if any
claims_df = claims_df.dropDuplicates()

# join with cpt codes table

# write to bigquery
(claims_df.write
            .format("bigquery")
            .option("table", BQ_TABLE)
            .option("temporaryGcsBucket", TEMP_GCS_BUCKET)
            # .option("createDisposition", "CREATE_IF_NEEDED") #other values (CREATE_NEVER)
            .option("writeDisposition", "WRITE_TRUNCATE_DATA")  #other values (WRITE_EMPTY, WRITE_TRUNCATE (default), WRITE_APPEND)
            .mode("overwrite")
            .save())