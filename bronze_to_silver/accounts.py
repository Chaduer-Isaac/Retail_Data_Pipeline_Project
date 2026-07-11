from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(
    name="retail_analytics.retail_silver.accounts_silver",
    comment="Standardized account data from bronze layer with lowercase underscore column naming"
)
@dp.expect_or_drop("valid_account_id", "id IS NOT NULL")
@dp.expect_or_drop("valid_account_name", "name IS NOT NULL AND TRIM(name) != ''")
@dp.expect("valid_deleted_flag", "is_deleted IS NOT NULL")
def accounts_silver():
    """
    Standardize account data from bronze layer:
    - Convert column names to lowercase with underscores
    - Trim and clean string columns
    - Standardize address and contact information
    - Validate key business fields
    - Add processing timestamp
    """
    return (
        spark.readStream.option("skipChangeCommits", "true").table("retail_analytics.sales_bronze.account")
        .select(
            # Core identification columns
            F.trim(F.upper(F.col("Id"))).alias("id"),
            F.coalesce(F.col("IsDeleted"), F.lit(False)).alias("is_deleted"),
            F.trim(F.col("MasterRecordId")).alias("master_record_id"),
            F.trim(F.col("Name")).alias("name"),
            F.trim(F.col("Type")).alias("type"),
            F.trim(F.col("ParentId")).alias("parent_id"),
            
            # Billing address columns
            F.trim(F.col("BillingStreet")).alias("billing_street"),
            F.initcap(F.trim(F.col("BillingCity"))).alias("billing_city"),
            F.initcap(F.trim(F.col("BillingState"))).alias("billing_state"),
            F.initcap(F.trim(F.col("BillingCountry"))).alias("billing_country"),
            
            # Shipping address columns
            F.initcap(F.trim(F.col("ShippingState"))).alias("shipping_state"),
            F.upper(F.trim(F.col("ShippingCountryCode"))).alias("shipping_country_code"),
            
            # Contact information
            F.regexp_replace(F.trim(F.col("Phone")), "[^0-9+]", "").alias("phone"),
            F.lower(F.trim(F.col("Website"))).alias("website"),
            
            # Business information
            F.trim(F.col("Industry")).alias("industry"),
            F.trim(F.col("Description")).alias("description"),
            F.trim(F.col("AnnualRevenue")).alias("annual_revenue"),
            F.trim(F.col("NumberOfEmployees")).alias("number_of_employees"),
            
            # Ownership and audit columns
            F.trim(F.col("OwnerId")).alias("owner_id"),
            F.col("CreatedDate").alias("created_date"),
            F.trim(F.col("CreatedById")).alias("created_by_id"),
            F.col("LastModifiedDate").alias("last_modified_date"),
            F.trim(F.col("LastModifiedById")).alias("last_modified_by_id"),
            F.col("SystemModstamp").alias("system_modstamp"),
            
            # Additional flags
            F.coalesce(F.col("IsCustomerPortal"), F.lit(False)).alias("is_customer_portal"),
            F.coalesce(F.col("IsBuyer"), F.lit(False)).alias("is_buyer"),
            
            # SCD Type 2 columns (if present from Auto CDC)
            F.col("__START_AT").alias("start_at"),
            F.col("__END_AT").alias("end_at"),
            F.when(F.col("__END_AT").isNull(), True).otherwise(False).alias("is_active"),
            
            # Processing audit timestamp
            F.current_timestamp().alias("processed_at")
        )
    )
