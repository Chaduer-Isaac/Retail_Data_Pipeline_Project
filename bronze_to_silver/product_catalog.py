from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(
    name="retail_analytics.retail_silver.product_catalog_silver",
    comment="Silver layer product catalog with standardization and business rules applied",
    cluster_by=["category", "brand"]
)
def product_catalog_silver():
    """
    Transform bronze product catalog to silver layer:
    - Apply generic standardization (trim, uppercase categories, lowercase brand)
    - Apply core business rules (filter active products, validate prices)
    - Enrich with derived columns
    """
    return (
        spark.readStream.option("skipChangeCommits", "true").table("retail_analytics.postgres_bronze.product_catalog")
        
        # Generic Standardization Operations
        .withColumn("product_id", F.trim(F.col("product_id")))
        .withColumn("product_name", F.trim(F.col("product_name")))
        .withColumn("category", F.upper(F.trim(F.col("category"))))
        .withColumn("subcategory", F.upper(F.trim(F.col("subcategory"))))
        .withColumn("brand", F.lower(F.trim(F.col("brand"))))
        .withColumn("supplier_name", F.trim(F.col("supplier_name")))
        
        # Handle null prices with default value
        .withColumn("unit_price", F.coalesce(F.col("unit_price"), F.lit(0.0)))
        
        # Core Business Rules
        .filter(F.col("is_active") == True)  # Only active products
        .filter(F.col("unit_price") > 0)      # Valid positive prices only
        .filter(F.col("product_id").isNotNull())  # Must have product ID
        
        # Derived columns for enrichment
        .withColumn("price_category", 
            F.when(F.col("unit_price") < 10000, "Budget")
            .when(F.col("unit_price") < 30000, "Mid-Range")
            .when(F.col("unit_price") < 60000, "Premium")
            .otherwise("Luxury")
        )
        .withColumn("product_age_days", 
            F.datediff(F.current_date(), F.col("launch_date"))
        )
        .withColumn("is_new_product",
            F.when(F.col("product_age_days") <= 90, True).otherwise(False)
        )
        
        # Add processing metadata
        .withColumn("processed_at", F.current_timestamp())
        
        # Select final columns in logical order
        .select(
            "product_id",
            "product_name",
            "category",
            "subcategory",
            "brand",
            "unit_price",
            "price_category",
            "supplier_name",
            "launch_date",
            "product_age_days",
            "is_new_product",
            "is_active",
            "updated_at",
            "processed_at",
            "__START_AT",
            "__END_AT"
        )
    )
