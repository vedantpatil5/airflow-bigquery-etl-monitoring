# Airflow & BigQuery ETL Pipeline Monitoring

An end-to-end ETL pipeline project built using **Apache Airflow, Python, Pandas, Google BigQuery, SQL, Docker, and Power BI**.

This project demonstrates how to automate data extraction, transformation, loading, and validation while monitoring pipeline execution and data quality.

## Project Overview

The pipeline extracts weather data from the **Open-Meteo API**, processes and transforms the data using Python and Pandas, and loads the processed records into Google BigQuery.

Apache Airflow orchestrates the workflow, while SQL queries are used to validate the loaded data. A Power BI dashboard provides visibility into pipeline monitoring and data insights.

## Architecture

```text
Open-Meteo API
      |
      v
Python Data Extraction
      |
      v
Pandas Transformation
      |
      v
Apache Airflow DAG
      |
      v
Google BigQuery
      |
      +---- Staging Table
      |
      +---- Audit Log
      |
      v
SQL Data Validation
      |
      v
Power BI Monitoring Dashboard
```

## Technologies Used

| Technology | Purpose |
|---|---|
| Python | Data extraction and processing |
| Pandas | Data cleaning and transformation |
| Apache Airflow | Workflow orchestration and scheduling |
| Google BigQuery | Cloud data warehouse |
| SQL | Data validation and analysis |
| Docker | Containerization |
| PostgreSQL | Airflow metadata database |
| Redis | Celery task queue |
| Power BI | Monitoring dashboard |
| Git & GitHub | Version control |

## Key Features

- Automated data extraction from the Open-Meteo API.
- Data transformation and processing using Python and Pandas.
- Workflow orchestration using Apache Airflow DAGs.
- Integration with Google BigQuery.
- Staging and audit logging for data processing.
- SQL-based data validation.
- Pipeline execution monitoring through Airflow.
- Power BI dashboard for monitoring and reporting.
- Docker-based local development environment.

## Project Structure

```text
ETLProject/
│
├── dags/
│   ├── dag.py
│   └── .gitignore
│
├── config/
│   └── (Local configuration and credentials)
│
├── ETL Monitoring Dashboard.pbix
├── docker-compose.yaml
├── test_api.py
├── .gitignore
└── README.md
```

**Note:** Sensitive credentials, environment files, and generated logs are excluded from version control.

## ETL Workflow

### 1. Data Extraction
- Connects to the Open-Meteo API.
- Retrieves weather-related data.
- Extracts records for further processing.

### 2. Data Transformation
- Uses Python and Pandas to process the extracted data.
- Performs data cleaning and transformation.
- Prepares structured data for loading.

### 3. Data Loading
- Loads processed data into Google BigQuery.
- Uses a staging table for storing processed records.
- Maintains audit information for pipeline execution.

### 4. Data Validation
- Executes SQL queries in BigQuery.
- Validates record counts and date ranges.
- Checks the loaded data for consistency.

### 5. Monitoring & Visualization
- Uses Apache Airflow to monitor DAG and task execution.
- Uses Power BI to visualize monitoring information and data insights.

## Power BI Dashboard

The Power BI dashboard provides a visual overview of the ETL monitoring data.

**Dashboard file:** `ETL Monitoring Dashboard.pbix`

## How to Run the Project

### Prerequisites

- Python
- Docker Desktop
- WSL2 (for Windows environments)
- Google Cloud account
- Google BigQuery access
- Apache Airflow environment

### Setup

1. Clone the repository:

```bash
git clone https://github.com/vedantpatil5/airflow-bigquery-etl-monitoring.git
```

2. Navigate to the project directory:

```bash
cd airflow-bigquery-etl-monitoring
```

3. Configure the required environment variables and local Google Cloud credentials.

4. Start the Airflow services using Docker Compose:

```bash
docker compose up -d
```

5. Open the Airflow web interface:

```text
http://localhost:8080
```

6. Enable and trigger the configured DAG to execute the ETL workflow.

*Note: Google Cloud credentials and local configuration must be set up separately before running the pipeline.*

## Security

- Google Cloud service-account credentials are not included in this repository.
- Environment files are excluded using `.gitignore`.
- Local configuration and generated Airflow logs are excluded from version control.
- Never upload service-account keys or other secrets to GitHub.

## Learning Outcomes

Through this project, I gained practical experience in:

- Building automated ETL workflows.
- Working with Apache Airflow DAGs.
- Integrating Python applications with Google BigQuery.
- Performing data transformation using Pandas.
- Writing SQL queries for data validation.
- Monitoring pipeline execution and troubleshooting failures.
- Containerizing applications using Docker.
- Creating monitoring dashboards using Power BI.

## Author

**Vedant Dipak Patil**

GitHub: [@vedantpatil5](https://github.com/vedantpatil5)

---

*This project was developed as a hands-on learning project to strengthen practical skills in Data Engineering, ETL development, workflow orchestration, and data pipeline monitoring.*