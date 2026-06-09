from airflow.decorators import dag
from datetime import datetime

from airflow.providers.google.cloud.transfers.local_to_gcs import LocalFilesystemToGCSOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryCreateEmptyDatasetOperator
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator


@dag(
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["retail"]
)
def retail():

    upload_csv_to_gcs = LocalFilesystemToGCSOperator(
        task_id="upload_csv_to_gcs",
        src="/usr/local/airflow/include/dataset/online_retail.csv",
        dst="raw/online_retail.csv",
        bucket="dione_weuz_online_retail",
        gcp_conn_id="etl-gcp",
        mime_type="text/csv"
    )

    create_retail_dataset = BigQueryCreateEmptyDatasetOperator(
        task_id="create_retail_dataset",
        dataset_id="retail",
        gcp_conn_id="etl-gcp"
    )

    gcs_to_raw = GCSToBigQueryOperator(
        task_id="gcs_to_raw",
        bucket="dione_weuz_online_retail",
        source_objects=["raw/online_retail.csv"],
        destination_project_dataset_table="retail.raw_invoices",
        source_format="CSV",
        skip_leading_rows=1,
        write_disposition="WRITE_TRUNCATE",
        autodetect=True,
        gcp_conn_id="etl-gcp",
        schema_fields=[
            {"name": "InvoiceDate", "type": "STRING"},
        ],
    )

    upload_csv_to_gcs >> create_retail_dataset >> gcs_to_raw


retail()