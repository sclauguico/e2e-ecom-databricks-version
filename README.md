# E-commerce Data Pipeline - Databricks Medallion Architecture

![Architecture: E-commerce lakehouse on Databricks, from ADLS Gen2 through Bronze, Silver and Gold to analytics](project_img/architecture.svg)

A comprehensive data engineering pipeline for e-commerce analytics built on Databricks using PySpark and Delta Lake, implementing the medallion architecture (Bronze → Silver → Gold).

## Architecture Overview

This pipeline follows the **medallion architecture** pattern with three distinct layers:

- **Bronze Layer**: Raw data ingestion from source systems
- **Silver Layer**: Cleaned, enriched, and business-ready data
- **Gold Layer**: Analytics-ready dimension and fact tables

```
Source Data → Bronze Layer → Silver Layer → Gold Layer → Analytics/BI
```

## Data Model

### Source Entities
- **Orders**: Customer purchase transactions
- **Order Items**: Individual products within orders
- **Customers**: Customer demographics and profiles
- **Products**: Product catalog with pricing and inventory
- **Categories/Subcategories**: Product categorization hierarchy
- **Reviews**: Customer product reviews and ratings
- **Interactions**: Customer website/app interactions

## Pipeline Components

### 1. Bronze Layer (`bronze_ingestion.py`)
**Purpose**: Raw data ingestion with minimal transformation

**Features**:
- Dynamic file processing with parameterized notebook
- Streaming ingestion using Auto Loader (CloudFiles)
- Schema evolution support
- Checkpoint management for fault tolerance
- Data validation and row count verification

**Key Operations**:
```python
# Dynamic file processing
p_file_name = dbutils.widgets.get("file_name")

# Streaming ingestion with Auto Loader
df = spark.readStream.format("cloudFiles")\
    .option("cloudFiles.format", "parquet")\
    .option("cloudFiles.schemaLocation", checkpoint_path)\
    .load(source_path)
```

### 2. Silver Layer (`silver_transformation.py`)
**Purpose**: Data cleaning, enrichment, and business logic application

**Key Transformations**:
- **Dimension Creation**: Education types, marital statuses, order statuses, payment methods, brands
- **Location Modeling**: Standardized location hierarchy from addresses
- **Data Enrichment**: 
  - Products with sales metrics and review aggregations
  - Customers with purchase history and segmentation
  - Orders with relationship mapping
- **Data Quality**: Null handling, data type standardization, referential integrity

**Output Tables**:
- `education_types`, `marital_statuses`, `order_statuses`, `payment_methods`, `brands`
- `locations`, `addresses`
- `categories_enriched`, `subcategories_enriched`, `products_enriched`
- `customers_enriched`, `orders`, `order_items`, `customer_interactions`
- `reviews_enriched`

### 3. Gold Layer (`gold_analytics.py`)
**Purpose**: Analytics-optimized dimensional model for BI and reporting

#### Dimension Tables
- **`dim_dates`**: Complete date dimension with business calendar attributes
- **`dim_categories`**: Product category hierarchy with metrics
- **`dim_products`**: Comprehensive product catalog with performance metrics
- **`dim_customers`**: Customer profiles with segmentation and lifetime metrics

#### Fact Tables
- **`fct_order_details`**: Granular transaction-level data
- **`fct_sales_by_date`**: Daily sales aggregations
- **`fct_customer_activity`**: Monthly customer engagement metrics
- **`fct_customer_orders`**: Customer purchase summary and segmentation
- **`fct_customer_reviews`**: Review analysis with sentiment scoring
- **`fct_product_performance`**: Product sales and profitability metrics
- **`fct_product_interactions`**: Website/app interaction analytics
- **`fct_sales_by_region`**: Geographic sales performance

## Technical Implementation

### Technology Stack
- **Databricks**: Unified analytics platform
- **PySpark**: Distributed data processing
- **Delta Lake**: ACID transactions and versioning
- **Azure Data Lake Storage Gen2**: Cloud storage layer

### Key Features
- **Schema Evolution**: Automatic handling of schema changes
- **Data Versioning**: Delta Lake time travel capabilities
- **Fault Tolerance**: Checkpoint-based streaming with exactly-once processing
- **Performance Optimization**: Partitioning and data skipping
- **Data Quality**: Built-in validation and monitoring

## Prerequisites

- Databricks workspace with runtime 11.3 LTS or higher
- Azure Data Lake Storage Gen2 account
- Service principal with appropriate permissions
- PySpark and Delta Lake libraries

## Deployment Guide

### 1. Environment Setup
```bash
# Create storage containers
az storage container create --name bronze
az storage container create --name silver  
az storage container create --name gold
az storage container create --name source
```

### 2. Database Schema Setup
```sql
-- Create catalog and schemas
CREATE CATALOG IF NOT EXISTS databricks_cat_ecom;
CREATE SCHEMA IF NOT EXISTS databricks_cat_ecom.bronze;
CREATE SCHEMA IF NOT EXISTS databricks_cat_ecom.silver;
CREATE SCHEMA IF NOT EXISTS databricks_cat_ecom.gold;
```

### 3. Pipeline Execution

#### Option A: Manual Execution
1. Run `bronze_ingestion.py` for each source file
2. Execute `silver_transformation.py` 
3. Execute `gold_analytics.py`

#### Option B: Automated Workflow
```python
# Create Databricks job with notebook tasks
# Task 1: Bronze ingestion (parallel for each file)
# Task 2: Silver transformation (depends on Task 1)
# Task 3: Gold analytics (depends on Task 2)
```

### 4. Data Ingestion
```python
# For each source file, run bronze notebook with parameter
dbutils.notebook.run("bronze_ingestion", 0, {"file_name": "orders"})
dbutils.notebook.run("bronze_ingestion", 0, {"file_name": "customers"})
# ... repeat for all files
```

## Usage Examples

### Business Intelligence Queries

#### Customer Segmentation Analysis
```sql
SELECT 
  customer_status,
  COUNT(*) as customer_count,
  AVG(total_spent) as avg_lifetime_value,
  AVG(avg_order_value) as avg_order_size
FROM databricks_cat_ecom.gold.dim_customers
GROUP BY customer_status;
```

#### Product Performance Dashboard
```sql
SELECT 
  p.product_name,
  p.category_name,
  pp.total_revenue,
  pp.total_quantity_sold,
  pp.avg_review_score,
  pp.profit_margin
FROM databricks_cat_ecom.gold.fct_product_performance pp
JOIN databricks_cat_ecom.gold.dim_products p ON pp.product_id = p.product_id
ORDER BY total_revenue DESC
LIMIT 20;
```

#### Sales Trend Analysis
```sql
SELECT 
  d.month_name,
  d.year_actual,
  s.total_revenue,
  s.total_orders,
  s.avg_order_value
FROM databricks_cat_ecom.gold.fct_sales_by_date s
JOIN databricks_cat_ecom.gold.dim_dates d ON s.sale_date = d.date_actual
WHERE d.year_actual = 2024
ORDER BY d.year_actual, d.month_actual;
```

## Monitoring and Data Quality

### Built-in Quality Checks
- Row count validation at each layer
- Schema validation and evolution tracking
- Referential integrity checks
- Data freshness monitoring

### Key Metrics to Monitor
```python
# Example monitoring queries
print(f"Bronze layer row counts: {bronze_table_counts}")
print(f"Silver enrichment success rate: {enrichment_rate}%")
print(f"Gold aggregation completeness: {completeness_rate}%")
```

## Business Value

### Analytics Capabilities
- **Customer Analytics**: Segmentation, lifetime value, churn prediction
- **Product Analytics**: Performance tracking, inventory optimization
- **Sales Analytics**: Trend analysis, regional performance, forecasting
- **Operational Analytics**: Order fulfillment, shipping optimization

### Key Performance Indicators
- Customer acquisition cost and lifetime value
- Product profitability and inventory turnover
- Sales conversion rates and funnel analysis
- Regional market penetration and growth

## Maintenance and Operations

### Regular Tasks
- Monitor pipeline execution logs
- Validate data quality metrics
- Optimize table performance with Z-ordering
- Archive old data based on retention policies

### Scaling Considerations
- Partition large fact tables by date
- Implement incremental processing for large datasets
- Use Delta Lake optimize and vacuum commands
- Monitor cluster auto-scaling settings

## Additional Resources

- [Databricks Medallion Architecture Guide](https://docs.databricks.com/lakehouse/medallion.html)
- [Delta Lake Documentation](https://docs.delta.io/)
- [PySpark SQL Functions Reference](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/functions.html)
- [Azure Data Lake Storage Gen2 Documentation](https://docs.microsoft.com/en-us/azure/storage/blobs/data-lake-storage-introduction)

## Contributing

1. Fork the repository
2. Create a feature branch
3. Implement changes with proper testing
4. Submit pull request with detailed description

## License

This project is licensed under the MIT License - see the LICENSE file for details.