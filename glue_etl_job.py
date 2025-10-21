# glue_etl_job.py
# PySpark transformation logic used in AWS Glue Studio's "Custom Transform" node

from pyspark.sql.functions import col, trim, lower, regexp_replace, to_date
from awsglue.dynamicframe import DynamicFrame, DynamicFrameCollection

def MyTransform(glueContext, dfc) -> DynamicFrameCollection:
    # Convert first DynamicFrame to DataFrame
    df = dfc.select(list(dfc.keys())[0]).toDF()

    # Basic cleaning
    df = df.dropna()
    df = df.dropDuplicates()

    # Type casting
    df = df.withColumn("Age", col("Age").cast("int"))
    df = df.withColumn("Purchase_Amount", col("Purchase_Amount").cast("double"))
    df = df.withColumn("User_Name", lower(col("User_Name")))
    df = df.withColumn("Transaction_Date", to_date(col("Transaction_Date"), "yyyy-MM-dd"))

    # String sanitization
    for name, dtype in df.dtypes:
        if dtype == "string":
            df = df.withColumn(name, trim(regexp_replace(col(name), r'[^a-zA-Z0-9\s]', '')))

    # Filter invalid rows
    df = df.filter(col("Age") > 0)

    # Return cleaned DynamicFrameCollection
    return DynamicFrameCollection({"cleaned": DynamicFrame.fromDF(df, glueContext, "cleaned")}, glueContext)
