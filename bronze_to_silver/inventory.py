from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(
    name="retail_analytics.retail_silver.inventory_silver",
    comment="Standardized inventory data from bronze layer"
)
@dp.expect_or_drop("valid_inventory_id", "inventory_id IS NOT NULL")
@dp.expect("valid_product_id", "product_id IS NOT NULL")
@dp.expect("valid_store_id", "store_id IS NOT NULL")
@dp.expect_or_drop("positive_stock", "stock_quantity > 0")
@dp.expect_or_drop("positive_reorder", "reorder_level > 0")
def inventory_silver():
    """
    Standardize inventory data from bronze layer:
    - Trim and clean string columns
    - Standardize warehouse location text
    - Validate numeric values
    - Add processing timestamp
    - Add stock status indicator
    """
    return (
        spark.readStream.option("skipChangeCommits", "true").table("retail_analytics.postgres_bronze.inventory")
        .select(
            # Standardize ID columns - trim whitespace and convert to uppercase
            F.trim(F.col("inventory_id")).alias("inventory_id"),
            F.trim(F.col("product_id")).alias("product_id"),
            F.trim(F.col("store_id")).alias("store_id"),
            
            # Numeric columns - ensure non-negative with coalesce for nulls
            F.coalesce(F.col("stock_quantity"), F.lit(0)).alias("stock_quantity"),
            F.coalesce(F.col("reorder_level"), F.lit(0)).alias("reorder_level"),
            
            # Standardize warehouse location - trim and title case
            F.initcap(F.trim(F.col("warehouse_location"))).alias("warehouse_location"),
            
            # Timestamp column
            F.col("last_stock_update"),
            
            # Stock status indicator - flag items below reorder level
            F.when(
                F.col("stock_quantity") < F.col("reorder_level"), 
                F.lit("LOW_STOCK")
            ).otherwise(
                F.lit("HEALTHY")
            ).alias("inventory_status"),
            
            # Add audit column for when this record was processed
            F.current_timestamp().alias("processed_at")
        )
    )
