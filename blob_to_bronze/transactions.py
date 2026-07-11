from pyspark import pipelines as dp

@dp.table(
    name="retail_analytics.blob_bronze.transactions",
    comment="Raw transaction data ingested from blob storage using Auto Loader"
)
def transactions_bronze():
    """
    Ingest CSV files from blob storage volume to bronze layer using Auto Loader.
    Auto Loader provides incremental ingestion with schema inference and evolution.
    """
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "true")  # Infer actual types (not all strings)
        .option("header", "true")  # CSV files have headers
        .load("/Volumes/retail_analytics/volumes/blob_source/")
    )
