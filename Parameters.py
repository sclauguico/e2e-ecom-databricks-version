# Databricks notebook source
datasets = [
    {
        "file_name": "orders"
    },
    {
        "file_name": "order_items"
    },
    {
        "file_name": "customers"
    },
    {
        "file_name": "interactions"
    },
    {
        "file_name": "products"
    },
    {
        "file_name": "reviews"
    },
    {
        "file_name": "categories"
    },
    {
        "file_name": "subcategories"
    }
]

# COMMAND ----------

dbutils.jobs.taskValues.set("output_datasets", datasets)