from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from airflow.sdk import dag, task, get_current_context
import requests
import pandas as pd
from airflow.sdk import dag, task
from google.cloud import bigquery


@dag(
        
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1)
    },
    dag_id="my_first_dag",
    start_date=datetime(2026, 11, 1),
    schedule="0 6 * * *",
    catchup=False
)
def my_first_dag():

    @task
    def extract_data():

        # Get current DAG run configuration
        context = get_current_context()
        dag_run = context["dag_run"]
        conf = dag_run.conf or {}

        # Get today's date in Indian timezone
        today = datetime.now(ZoneInfo("Asia/Kolkata")).date()

        # Decide date range
        if conf.get("load_type") == "historical":
            end_date = today - timedelta(days=1)
            start_date = end_date - timedelta(days=89)
            print("Historical Load: Last 90 days")

        else:
            start_date = today - timedelta(days=1)
            end_date = start_date
            print("Daily Load: Previous day data")

        print("Start Date:", start_date)
        print("End Date:", end_date)

        url = (
            "https://archive-api.open-meteo.com/v1/archive?"
            "latitude=18.5204&longitude=73.8567"
            f"&start_date={start_date}"
            f"&end_date={end_date}"
            "&daily=temperature_2m_mean,temperature_2m_max,"
            "temperature_2m_min,precipitation_sum,wind_speed_10m_max"
            "&timezone=Asia%2FKolkata"
        )

        response = requests.get(url, timeout=60)
        response.raise_for_status()

        data = response.json()
        daily_data = data["daily"]

        df = pd.DataFrame(daily_data)

        df["time"] = pd.to_datetime(df["time"]).dt.strftime("%Y-%m-%d")

        print("Extracted Weather Data:")
        print(df)
        print("Total Records:", len(df))

        return df.to_dict(orient="records")

    @task
    def transform_data(data):

        df = pd.DataFrame(data)


        df["location"] = "Pune"

        df = df.drop_duplicates(subset=["time", "location"])

        df = df.dropna()

        print("Transformed Weather Data:")
        print(df)

        return df.to_dict(orient="records")

    
    
    @task
    def load_data(data):

        df = pd.DataFrame(data)

        client = bigquery.Client(
            project="airflow-bigquery-pipeline"
        )

        table_id = "airflow-bigquery-pipeline.weather_dataset.weather_staging"

        # Read existing dates and locations
        existing_query = f"""
            SELECT time, location
            FROM `{table_id}`
        """

        existing_rows = client.query(existing_query).result()

        existing_keys = {
            (str(row.time), row.location)
            for row in existing_rows
        }

        # Identify only new records
        records = df.to_dict(orient="records")

        new_records = [
            record for record in records
            if (str(record["time"]), record["location"])
            not in existing_keys
        ]

        print("Total extracted records:", len(records))
        print("New records to insert:", len(new_records))

        if not new_records:
            print("No new records found. Skipping BigQuery load.")
            return

        # Append only new records
        job_config = bigquery.LoadJobConfig(
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
            schema=[
                bigquery.SchemaField("time", "DATE"),
                bigquery.SchemaField("temperature_2m_mean", "FLOAT"),
                bigquery.SchemaField("temperature_2m_max", "FLOAT"),
                bigquery.SchemaField("temperature_2m_min", "FLOAT"),
                bigquery.SchemaField("precipitation_sum", "FLOAT"),
                bigquery.SchemaField("wind_speed_10m_max", "FLOAT"),
                bigquery.SchemaField("location", "STRING")
            ]
        )

        job = client.load_table_from_json(
            new_records,
            table_id,
            job_config=job_config
        )

        job.result()

        print("New records inserted successfully!")
        print("Total records inserted:", len(new_records))


    @task
    def validate_data():

        client = bigquery.Client(
            project="airflow-bigquery-pipeline"
        )

        query = """
        SELECT
            COUNT(*) AS total_records,
            COUNTIF(time IS NULL) AS null_dates,
            COUNTIF(location IS NULL) AS null_locations,
            COUNT(*) - COUNT(DISTINCT CONCAT(
                CAST(time AS STRING), '-', location
            )) AS duplicate_records
        FROM `airflow-bigquery-pipeline.weather_dataset.weather_staging`
        """

        query_job = client.query(query)
        results = list(query_job.result())

        result = results[0]

        print("Total Records:", result.total_records)
        print("Null Dates:", result.null_dates)
        print("Null Locations:", result.null_locations)
        print("Duplicate Records:", result.duplicate_records)

        if (
            result.total_records == 0
            or result.null_dates > 0
            or result.null_locations > 0
            or result.duplicate_records > 0
        ):
            raise ValueError("Data validation failed!")

        print("Data validation passed!")

        audit_record = {
            "run_time": datetime.now().isoformat(),
            "total_records": result.total_records,
            "null_dates": result.null_dates,
            "null_locations": result.null_locations,
            "duplicate_records": result.duplicate_records,
            "validation_status": "PASS"
        }

        audit_table = "airflow-bigquery-pipeline.weather_dataset.audit_log"

        # Configure batch load job
        job_config = bigquery.LoadJobConfig(
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND
        )

        # Insert audit record using batch load
        job = client.load_table_from_json(
            [audit_record],
            audit_table,
            job_config=job_config
        )

        # Wait until loading completes
        job.result()

        print("Audit log inserted successfully!")

    extracted = extract_data()
    transformed = transform_data(extracted)
    loaded = load_data(transformed)
    validation = validate_data()

    loaded >> validation


my_first_dag()