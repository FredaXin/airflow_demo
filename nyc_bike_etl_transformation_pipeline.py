from __future__ import annotations
import datetime

from airflow.models.dag import DAG
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator


# 1. DEFINE PROJECT AND DATASET VARIABLES
GCP_PROJECT_ID = "project-80f04d63-2f62-4732-a85"  
TARGET_DATASET_ID = "airflow_bike_master_data" 
RAW_SOURCE_TABLE = "bigquery-public-data.new_york_citibike.citibike_stations"

# 2. DEFAULT ARGUMENTS
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": datetime.timedelta(minutes=5),
}

# 3. DAG DEFINITION
with DAG(
    dag_id="nyc_bike_master_data_pipeline",
    default_args=default_args,
    description="A pipeline to process NYC Citi Bike Station master data.",
    start_date=datetime.datetime(2024, 1, 1), 
    schedule=None, # one-time/manual run DAG
    catchup=False, 
    tags=["bigquery", "master_data", "citibike"],
) as dag:
    
    # Task 1: Create a Staging Table
    # Since this is master data, staging is just selecting the necessary columns.
    create_staging_table = BigQueryInsertJobOperator(
        task_id="create_staging_table",
        project_id=GCP_PROJECT_ID,
        configuration={
            "query": {
                "query": "{% include 'sql/staging_query.sql' %}", 
                "useLegacySql": False,
                "destinationTable": {
                    "projectId": GCP_PROJECT_ID,
                    "datasetId": TARGET_DATASET_ID,
                    # NO DATE NEEDED: Staging table is static and overwritten every run.
                    "tableId": "bike_staging_current",
                },
                "writeDisposition": "WRITE_TRUNCATE",
            }
        },
        params={
            "source_table": RAW_SOURCE_TABLE,
            "target_dataset": TARGET_DATASET_ID,
        }
    )

    # Task 2: Create a Summary View (Analyze Station Status)
    # Find stations' total capacity.
    create_summary_view = BigQueryInsertJobOperator(
        task_id="create_summary_view",
        project_id=GCP_PROJECT_ID,
        configuration={
            "query": {
                "query": "{% include 'sql/summary_view_query.sql' %}",
                "useLegacySql": False,
                "destinationTable": {
                    "projectId": GCP_PROJECT_ID,
                    "datasetId": TARGET_DATASET_ID,
                    "tableId": "bike_summary_view",
                },
                "writeDisposition": "WRITE_TRUNCATE",
            }
        },
        params={
            # NO DATE NEEDED: Just reference the static staging table name.
            "staging_table": "bike_staging_current",
            "target_dataset": TARGET_DATASET_ID,
        }
    )
    
    # Task 3: Create the Final Report Table
    create_final_report_table = BigQueryInsertJobOperator(
        task_id="create_final_report_table",
        project_id=GCP_PROJECT_ID,
        configuration={
            "query": {
                # 1. Define the Query
                "query": "{% include 'sql/final_report_query.sql' %}",
                "useLegacySql": False,
                
                # 2. Define the Destination
                "destinationTable": {
                    "projectId": GCP_PROJECT_ID,
                    "datasetId": TARGET_DATASET_ID,
                    "tableId": "final_station_report", 
                },
                
                # 3. Define the Write Action
                "writeDisposition": "WRITE_TRUNCATE", 
            },
            
            # 4. Define Clustering
            "destinationTableProperties": { 
                "tableReference": {
                    "projectId": GCP_PROJECT_ID,
                    "datasetId": TARGET_DATASET_ID,
                    "tableId": "final_station_report",
                },
                "clustering": { 
                    "fields": ["region_id"] 
                }
            }
        },
        params={
            "summary_view": "bike_summary_view",
            "target_dataset": TARGET_DATASET_ID,
        }
    )

    # --- Define Task Dependencies ---
    create_staging_table >> create_summary_view >> create_final_report_table