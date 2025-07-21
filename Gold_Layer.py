# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import pyspark.sql.types as T


# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Create Dimension Tables

# COMMAND ----------

# Create date dimension for time-based analysis
spark.sql("""
-- First get min and max dates from orders to set the date range
WITH date_range AS (
  SELECT 
    MIN(order_date) AS min_date,
    MAX(order_date) AS max_date
  FROM databricks_cat_ecom.silver.orders
),
date_dimension AS (
  SELECT 
    date_id,
    date_actual,
    day_of_week,
    day_name,
    day_of_month,
    day_of_year,
    week_of_year,
    month_actual,
    month_name,
    quarter_actual,
    year_actual,
    is_weekend,
    is_holiday
  FROM (
    SELECT
      DATE_FORMAT(date_day, 'yyyyMMdd') AS date_id,
      date_day AS date_actual,
      DAYOFWEEK(date_day) AS day_of_week,
      DATE_FORMAT(date_day, 'EEEE') AS day_name,
      DAYOFMONTH(date_day) AS day_of_month,
      DAYOFYEAR(date_day) AS day_of_year,
      WEEKOFYEAR(date_day) AS week_of_year,
      MONTH(date_day) AS month_actual,
      DATE_FORMAT(date_day, 'MMMM') AS month_name,
      QUARTER(date_day) AS quarter_actual,
      YEAR(date_day) AS year_actual,
      (DAYOFWEEK(date_day) IN (1, 7)) AS is_weekend,
      -- Simple holiday check (could be expanded)
      (MONTH(date_day) = 12 AND DAYOFMONTH(date_day) = 25) OR
      (MONTH(date_day) = 1 AND DAYOFMONTH(date_day) = 1) OR
      (MONTH(date_day) = 7 AND DAYOFMONTH(date_day) = 4) AS is_holiday
    FROM (
      -- Generate sequence of dates from min to max order date
      SELECT explode(sequence(
        (SELECT min_date FROM date_range), 
        (SELECT max_date FROM date_range),
        interval 1 day
      )) AS date_day
    )
  )
)
SELECT * FROM date_dimension
""").write.format("delta").mode("overwrite").saveAsTable("databricks_cat_ecom.gold.dim_dates")

display(spark.table("databricks_cat_ecom.gold.dim_dates"))

# COMMAND ----------

# Create category dimension
spark.sql("""
SELECT
  category_id,
  category_name,
  subcategory_count,
  product_count,
  created_at
FROM databricks_cat_ecom.silver.categories_enriched
""").write.format("delta").mode("overwrite").saveAsTable("databricks_cat_ecom.gold.dim_categories")

display(spark.table("databricks_cat_ecom.gold.dim_categories"))

# COMMAND ----------

spark.sql("""
SELECT
  p.product_id,
  p.product_name,
  p.description,
  p.base_price,
  p.sale_price,
  p.stock_quantity,
  p.weight_kg,
  p.is_active,
  b.brand_name,
  c.category_name,
  s.subcategory_name,
  p.total_orders,
  p.total_quantity_sold,
  p.total_revenue,
  p.review_count,
  p.avg_review_score,
  -- Derived fields
  CASE
    WHEN p.stock_quantity = 0 THEN 'Out of Stock'
    WHEN p.stock_quantity < 10 THEN 'Low Stock'
    ELSE 'In Stock'
  END AS inventory_status,
  p.created_at,
  current_timestamp() AS updated_at
FROM databricks_cat_ecom.silver.products_enriched p
LEFT JOIN databricks_cat_ecom.silver.categories_enriched c 
  ON p.category_id = c.category_id
LEFT JOIN databricks_cat_ecom.silver.subcategories_enriched s 
  ON p.subcategory_id = s.subcategory_id
LEFT JOIN databricks_cat_ecom.silver.brands b 
  ON p.brand_id = b.brand_id
""").write.format("delta").mode("overwrite").saveAsTable("databricks_cat_ecom.gold.dim_products")

display(spark.table("databricks_cat_ecom.gold.dim_products"))

# COMMAND ----------

# Create customer dimension with segments
spark.sql("""
SELECT
  -- Customer Base Info
  c.customer_id,
  c.email,
  c.first_name,
  c.last_name,
  c.age,
  c.gender,
  c.annual_income,
  -- Location Info Denormalized
  l.city,
  l.state,
  l.country,
  -- Type Fields Denormalized
  et.education_type,
  ms.status_type AS marital_status,
  -- Metrics
  COALESCE(c.total_orders, 0) AS total_orders,
  COALESCE(c.total_spent, 0) AS total_spent,
  COALESCE(c.total_spent / NULLIF(c.total_orders, 0), 0) AS avg_order_value,
  c.first_order_date,
  c.last_order_date,
  -- Derived Fields
  CASE 
      WHEN c.last_order_date >= DATE_ADD(current_date(), -90) THEN 'Active'
      WHEN c.last_order_date >= DATE_ADD(current_date(), -180) THEN 'At Risk'
      ELSE 'Churned'
  END AS customer_status,
  DATEDIFF(current_date(), COALESCE(c.first_order_date, c.signup_date)) AS customer_lifetime_days,
  -- Additional Info
  c.signup_date,
  c.last_login,
  c.is_active,
  -- c.created_at,
  current_timestamp() AS updated_at
FROM databricks_cat_ecom.silver.customers_enriched c
LEFT JOIN databricks_cat_ecom.silver.locations l 
  ON c.location_id = l.location_id
LEFT JOIN databricks_cat_ecom.silver.education_types et 
  ON c.education_id = et.education_id
LEFT JOIN databricks_cat_ecom.silver.marital_statuses ms 
  ON c.marital_status_id = ms.marital_status_id
""").write.format("delta").mode("overwrite").saveAsTable("databricks_cat_ecom.gold.dim_customers")

display(spark.table("databricks_cat_ecom.gold.dim_customers"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Create Fact Tables

# COMMAND ----------

# Create detailed order facts
spark.sql("""
SELECT
  -- Order Info
  o.order_id,
  o.order_date,
  -- Customer Info
  c.customer_id,
  c.email,
  l_customer.city AS customer_city,
  l_customer.state AS customer_state,
  -- Product Info
  p.product_id,
  p.product_name,
  cat.category_name,
  b.brand_name,
  -- Order Status
  os.status_name,
  -- Payment Info
  pm.method_name AS payment_method,
  -- Address Info
  sa.street_address AS shipping_address,
  l_shipping.city AS shipping_city,
  l_shipping.state AS shipping_state,
  -- Transaction Info
  oi.quantity,
  oi.unit_price,
  oi.total_price AS item_total,
  o.shipping_cost,
  o.total_amount AS order_total,
  -- Review Info
  r.review_score,
  -- Timestamps
  o.created_at,
  current_timestamp() AS updated_at
FROM databricks_cat_ecom.silver.orders o
JOIN databricks_cat_ecom.silver.order_items oi 
  ON o.order_id = oi.order_id
JOIN databricks_cat_ecom.silver.customers_enriched c 
  ON o.customer_id = c.customer_id
JOIN databricks_cat_ecom.silver.locations l_customer
  ON c.location_id = l_customer.location_id
JOIN databricks_cat_ecom.silver.products_enriched p 
  ON oi.product_id = p.product_id
JOIN databricks_cat_ecom.silver.categories_enriched cat
  ON p.category_id = cat.category_id
JOIN databricks_cat_ecom.silver.brands b
  ON p.brand_id = b.brand_id
LEFT JOIN databricks_cat_ecom.silver.order_statuses os 
  ON o.status_id = os.status_id
LEFT JOIN databricks_cat_ecom.silver.payment_methods pm 
  ON o.payment_method_id = pm.payment_method_id
LEFT JOIN databricks_cat_ecom.silver.addresses sa 
  ON o.shipping_address_id = sa.address_id
LEFT JOIN databricks_cat_ecom.silver.locations l_shipping
  ON sa.location_id = l_shipping.location_id
LEFT JOIN databricks_cat_ecom.silver.reviews_enriched r 
  ON o.order_id = r.order_id 
  AND oi.product_id = r.product_id
""").write.format("delta").mode("overwrite").saveAsTable("databricks_cat_ecom.gold.fct_order_details")

display(spark.table("databricks_cat_ecom.gold.fct_order_details"))

# COMMAND ----------

# Create daily sales aggregations
spark.sql("""
SELECT
  date_trunc('day', to_date(order_date)) AS sale_date,
  COUNT(DISTINCT order_id) AS total_orders,
  COUNT(DISTINCT customer_id) AS unique_customers,
  SUM(total_amount) AS total_revenue,
  SUM(shipping_cost) AS total_shipping,
  SUM(total_amount) - SUM(shipping_cost) AS net_revenue,
  AVG(total_amount) AS avg_order_value,
  SUM(total_amount) / COUNT(DISTINCT customer_id) AS revenue_per_customer,
  current_timestamp AS updated_at
FROM databricks_cat_ecom.silver.orders
GROUP BY sale_date
""").write.format("delta").mode("overwrite").saveAsTable("databricks_cat_ecom.gold.fct_sales_by_date")

display(spark.table("databricks_cat_ecom.gold.fct_sales_by_date"))


# COMMAND ----------

# Create customer activity fact table
spark.sql("""
SELECT
  c.customer_id,
  c.email,
  date_trunc('month', TRY_CAST(i.event_date AS DATE))::date AS activity_month,
  
  -- Page Views
  COUNT(CASE WHEN i.event_type = 'view' THEN 1 END) AS total_views,
  COUNT(DISTINCT CASE WHEN i.event_type = 'view' THEN i.product_id END) AS unique_products_viewed,
  
  -- Cart Activity
  COUNT(CASE WHEN i.event_type = 'cart_add' THEN 1 END) AS cart_adds,
  COUNT(DISTINCT CASE WHEN i.event_type = 'cart_add' THEN i.product_id END) AS unique_products_added,
  
  -- Purchase Activity
  COUNT(CASE WHEN i.event_type = 'purchase' THEN 1 END) AS purchases,
  COUNT(DISTINCT CASE WHEN i.event_type = 'purchase' THEN i.product_id END) AS unique_products_purchased,
  
  -- Session Info
  COUNT(DISTINCT i.session_id) AS total_sessions,
  COUNT(DISTINCT i.device_type) AS devices_used,
  
  -- Timestamps
  current_timestamp() AS updated_at
FROM databricks_cat_ecom.silver.customers_enriched c
LEFT JOIN databricks_cat_ecom.silver.customer_interactions i 
  ON c.customer_id = i.customer_id
WHERE TRY_CAST(i.event_date AS DATE) IS NOT NULL
GROUP BY 
  c.customer_id, 
  c.email, 
  date_trunc('month', TRY_CAST(i.event_date AS DATE))::date
""").write.format("delta").mode("overwrite").saveAsTable("databricks_cat_ecom.gold.fct_customer_activity")

display(spark.table("databricks_cat_ecom.gold.fct_customer_activity"))

# COMMAND ----------

# Create customer orders fact table
spark.sql("""
SELECT
  c.customer_id,
  c.email,
  c.first_name,
  c.last_name,
  COUNT(DISTINCT o.order_id) AS total_orders,
  SUM(o.total_amount) AS total_spent,
  AVG(o.total_amount) AS avg_order_value,
  MIN(o.order_date) AS first_order_date,
  MAX(o.order_date) AS last_order_date,
  DATEDIFF(MAX(o.order_date), MIN(o.order_date)) / 
    NULLIF(COUNT(DISTINCT o.order_id) - 1, 0) AS avg_days_between_orders,
  SUM(oi.quantity) AS total_items_purchased,
  COUNT(DISTINCT p.category_id) AS unique_categories_purchased,
  CASE
    WHEN MAX(o.order_date) >= DATE_ADD(current_date(), -90) THEN 'Active'
    WHEN MAX(o.order_date) >= DATE_ADD(current_date(), -180) THEN 'At Risk'
    ELSE 'Churned'
  END AS customer_status,
  current_timestamp() AS updated_at
FROM databricks_cat_ecom.silver.customers_enriched c
LEFT JOIN databricks_cat_ecom.silver.orders o 
  ON c.customer_id = o.customer_id
LEFT JOIN databricks_cat_ecom.silver.order_items oi 
  ON o.order_id = oi.order_id
LEFT JOIN databricks_cat_ecom.silver.products_enriched p 
  ON oi.product_id = p.product_id
GROUP BY c.customer_id, c.email, c.first_name, c.last_name
""").write.format("delta").mode("overwrite").saveAsTable("databricks_cat_ecom.gold.fct_customer_orders")

display(spark.table("databricks_cat_ecom.gold.fct_customer_orders"))

# COMMAND ----------

# Create customer reviews fact table
spark.sql("""
SELECT
  c.customer_id,
  p.product_id,
  o.order_id,
  r.review_score,
  r.review_text,
  p.product_name,
  c.category_name,
  s.subcategory_name,
  CASE
    WHEN r.review_score >= 4 THEN 'Positive'
    WHEN r.review_score = 3 THEN 'Neutral'
    ELSE 'Negative'
  END AS sentiment,
  r.created_at AS review_date,
  DATEDIFF(r.created_at, o.order_date) AS days_to_review,
  current_timestamp() AS updated_at
FROM databricks_cat_ecom.silver.reviews_enriched r
JOIN databricks_cat_ecom.silver.customers_enriched c 
  ON r.customer_id = c.customer_id
JOIN databricks_cat_ecom.silver.products_enriched p 
  ON r.product_id = p.product_id
JOIN databricks_cat_ecom.silver.orders o 
  ON r.order_id = o.order_id
LEFT JOIN databricks_cat_ecom.silver.categories_enriched c 
  ON p.category_id = c.category_id
LEFT JOIN databricks_cat_ecom.silver.subcategories_enriched s 
  ON p.subcategory_id = s.subcategory_id
""").write.format("delta").mode("overwrite").saveAsTable("databricks_cat_ecom.gold.fct_customer_reviews")

display(spark.table("databricks_cat_ecom.gold.fct_customer_reviews"))

# COMMAND ----------

# Create product performance fact table
spark.sql("""
SELECT
  p.product_id,
  p.product_name,
  c.category_name,
  s.subcategory_name,
  b.brand_name,
  
  -- Sales Metrics
  COUNT(DISTINCT oi.order_id) AS total_orders,
  SUM(oi.quantity) AS total_quantity_sold,
  SUM(oi.total_price) AS total_revenue,
  AVG(oi.unit_price) AS avg_selling_price,
  
  -- Profitability
  SUM(oi.total_price) - (SUM(oi.quantity) * p.base_price) AS estimated_profit,
  (SUM(oi.total_price) - (SUM(oi.quantity) * p.base_price)) / NULLIF(SUM(oi.total_price), 0) AS profit_margin,
  
  -- Review Metrics
  COUNT(DISTINCT r.order_id) AS review_count,
  AVG(r.review_score) AS avg_review_score,
  
  -- Inventory Metrics
  p.stock_quantity,
  CASE
    WHEN p.stock_quantity = 0 THEN 'Out of Stock'
    WHEN p.stock_quantity < 10 THEN 'Low Stock'
    ELSE 'In Stock'
  END AS inventory_status,
  
  -- Customer Metrics
  COUNT(DISTINCT o.customer_id) AS unique_customers,
  SUM(oi.quantity) / COUNT(DISTINCT o.customer_id) AS units_per_customer,
  
  -- Time Metrics
  MIN(o.order_date) AS first_order_date,
  MAX(o.order_date) AS last_order_date,
  
  current_timestamp() AS updated_at
FROM databricks_cat_ecom.silver.products_enriched p
LEFT JOIN databricks_cat_ecom.silver.order_items oi 
  ON p.product_id = oi.product_id
LEFT JOIN databricks_cat_ecom.silver.orders o 
  ON oi.order_id = o.order_id
LEFT JOIN databricks_cat_ecom.silver.reviews_enriched r 
  ON p.product_id = r.product_id AND oi.order_id = r.order_id
LEFT JOIN databricks_cat_ecom.silver.categories_enriched c 
  ON p.category_id = c.category_id
LEFT JOIN databricks_cat_ecom.silver.subcategories_enriched s 
  ON p.subcategory_id = s.subcategory_id
LEFT JOIN databricks_cat_ecom.silver.brands b 
  ON p.brand_id = b.brand_id
GROUP BY 
  p.product_id, p.product_name, c.category_name, s.subcategory_name, 
  b.brand_name, p.base_price, p.stock_quantity
""").write.format("delta").mode("overwrite").saveAsTable("databricks_cat_ecom.gold.fct_product_performance")

display(spark.table("databricks_cat_ecom.gold.fct_product_performance"))

# COMMAND ----------

# Create product interactions fact table
spark.sql("""
SELECT
  p.product_id,
  p.product_name,
  c.category_name,
  s.subcategory_name,
  DATE_TRUNC('day', i.event_date) AS event_day,
  
  -- Interaction Counts by Type
  COUNT(CASE WHEN i.event_type = 'view' THEN 1 END) AS view_count,
  COUNT(CASE WHEN i.event_type = 'cart_add' THEN 1 END) AS cart_add_count,
  COUNT(CASE WHEN i.event_type = 'cart_remove' THEN 1 END) AS cart_remove_count,
  COUNT(CASE WHEN i.event_type = 'purchase' THEN 1 END) AS purchase_count,
  COUNT(CASE WHEN i.event_type = 'search' THEN 1 END) AS search_count,
  
  -- Customer Metrics
  COUNT(DISTINCT i.customer_id) AS unique_customers,
  COUNT(DISTINCT i.session_id) AS unique_sessions,
  
  -- Device Metrics
  COUNT(DISTINCT CASE WHEN i.device_type = 'desktop' THEN i.session_id END) AS desktop_sessions,
  COUNT(DISTINCT CASE WHEN i.device_type = 'mobile' THEN i.session_id END) AS mobile_sessions,
  COUNT(DISTINCT CASE WHEN i.device_type = 'tablet' THEN i.session_id END) AS tablet_sessions,
  
  -- Conversion Metrics
  COUNT(DISTINCT CASE WHEN i.event_type = 'cart_add' THEN i.session_id END) /
    NULLIF(COUNT(DISTINCT CASE WHEN i.event_type = 'view' THEN i.session_id END), 0) AS view_to_cart_rate,
  COUNT(DISTINCT CASE WHEN i.event_type = 'purchase' THEN i.session_id END) /
    NULLIF(COUNT(DISTINCT CASE WHEN i.event_type = 'cart_add' THEN i.session_id END), 0) AS cart_to_purchase_rate,
  
  current_timestamp() AS updated_at
FROM databricks_cat_ecom.silver.customer_interactions i
JOIN databricks_cat_ecom.silver.products_enriched p 
  ON i.product_id = p.product_id
LEFT JOIN databricks_cat_ecom.silver.categories_enriched c 
  ON p.category_id = c.category_id
LEFT JOIN databricks_cat_ecom.silver.subcategories_enriched s 
  ON p.subcategory_id = s.subcategory_id
GROUP BY 
  p.product_id, p.product_name, c.category_name, 
  s.subcategory_name, DATE_TRUNC('day', i.event_date)
""").write.format("delta").mode("overwrite").saveAsTable("databricks_cat_ecom.gold.fct_product_interactions")

display(spark.table("databricks_cat_ecom.gold.fct_product_interactions"))

# COMMAND ----------

# Create regional sales performance fact table
spark.sql("""
SELECT
  l.location_id,
  l.city,
  l.state,
  l.country,
  DATE_TRUNC('month', o.order_date) AS date,
  
  -- Order Metrics
  COUNT(DISTINCT o.order_id) AS total_orders,
  COUNT(DISTINCT o.customer_id) AS unique_customers,
  COUNT(DISTINCT oi.product_id) AS unique_products,
  
  -- Revenue Metrics
  SUM(o.total_amount) AS total_revenue,
  SUM(o.shipping_cost) AS total_shipping,
  SUM(o.total_amount) - SUM(o.shipping_cost) AS net_revenue,
  AVG(o.total_amount) AS avg_order_value,
  
  -- Category Mix
  COUNT(DISTINCT p.category_id) AS unique_categories,
  
  -- FIRST_VALUE or other window functions may be used for top category
  SUM(oi.quantity) AS total_units,
  
  current_timestamp() AS updated_at
FROM databricks_cat_ecom.silver.orders o
JOIN databricks_cat_ecom.silver.customers_enriched c 
  ON o.customer_id = c.customer_id
JOIN databricks_cat_ecom.silver.locations l 
  ON c.location_id = l.location_id
JOIN databricks_cat_ecom.silver.order_items oi 
  ON o.order_id = oi.order_id
JOIN databricks_cat_ecom.silver.products_enriched p 
  ON oi.product_id = p.product_id
GROUP BY 
  l.location_id, l.city, l.state, l.country, DATE_TRUNC('month', o.order_date)
""").write.format("delta").mode("overwrite").saveAsTable("databricks_cat_ecom.gold.fct_sales_by_region")

display(spark.table("databricks_cat_ecom.gold.fct_sales_by_region"))

# COMMAND ----------

# Run data quality checks
print("Gold Layer Data Quality Summary:")

# Dimensions
print(f"dim_dates: {spark.table('databricks_cat_ecom.gold.dim_dates').count()} records")
print(f"dim_categories: {spark.table('databricks_cat_ecom.gold.dim_categories').count()} records")
print(f"dim_products: {spark.table('databricks_cat_ecom.gold.dim_products').count()} records")
print(f"dim_customers: {spark.table('databricks_cat_ecom.gold.dim_customers').count()} records")

# Facts
print(f"fct_order_details: {spark.table('databricks_cat_ecom.gold.fct_order_details').count()} records")
print(f"fct_sales_by_date: {spark.table('databricks_cat_ecom.gold.fct_sales_by_date').count()} records")
print(f"fct_customer_activity: {spark.table('databricks_cat_ecom.gold.fct_customer_activity').count()} records")
print(f"fct_customer_orders: {spark.table('databricks_cat_ecom.gold.fct_customer_orders').count()} records")
print(f"fct_customer_reviews: {spark.table('databricks_cat_ecom.gold.fct_customer_reviews').count()} records")
print(f"fct_product_performance: {spark.table('databricks_cat_ecom.gold.fct_product_performance').count()} records")
print(f"fct_product_interactions: {spark.table('databricks_cat_ecom.gold.fct_product_interactions').count()} records")
print(f"fct_sales_by_region: {spark.table('databricks_cat_ecom.gold.fct_sales_by_region').count()} records")


# COMMAND ----------

# Show schema for key gold tables
print("Gold Layer Schema Validation:")

print("\ndim_products Schema:")
spark.table("databricks_cat_ecom.gold.dim_products").printSchema()

print("\ndim_customers Schema:")
spark.table("databricks_cat_ecom.gold.dim_customers").printSchema()

print("\nfct_order_details Schema:")
spark.table("databricks_cat_ecom.gold.fct_order_details").printSchema()

print("\nfct_product_performance Schema:")
spark.table("databricks_cat_ecom.gold.fct_product_performance").printSchema()

# COMMAND ----------

