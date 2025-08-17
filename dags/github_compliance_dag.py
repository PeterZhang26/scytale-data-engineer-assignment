from __future__ import annotations

import pendulum
from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator

# Import the custom classes from the scripts directory.
# The PYTHONPATH is set in docker-compose.yml to allow Airflow to find these modules.
from scripts.extract import GitHubExtractor
from scripts.transform import GitHubTransform
from scripts.load import DataLoader

# Define constants for configuration to make the DAG easier to read and maintain.
ORG_NAME = "Scytale-exercise"
RAW_DATA_DIR = "/opt/airflow/data/raw"
PROCESSED_DATA_DIR = "/opt/airflow/data/processed"


# These functions act as the entry points for the Airflow PythonOperators.
# They instantiate the classes from our scripts and execute their main methods.


def run_extract():
    """
    Task function to run the data extraction process.
    It initializes the GitHubExtractor and calls its run method.
    """
    extractor = GitHubExtractor(organization=ORG_NAME, output_dir_base=RAW_DATA_DIR)
    extractor.run()


def run_transform_and_push():
    """
    Task function to run the data transformation process.
    The DataFrame returned by this function will be automatically pushed to Airflow XComs,
    making it available for downstream tasks.
    """
    transformer = GitHubTransform(raw_data_dir=RAW_DATA_DIR)
    transformed_df = transformer.run()
    if transformed_df is None:
        raise ValueError("Transformation script did not return a DataFrame.")
    return transformed_df


def run_load(ti):
    """
    Task function to run the data loading process.
    It pulls the transformed DataFrame from XComs and saves it to a Parquet file.

    Args:
        ti (TaskInstance): The Airflow TaskInstance object, automatically passed by the operator.
                           It provides context and methods for interacting with other tasks, like pulling XComs.
    """
    # Pull the DataFrame that was returned by the 'transform_pr_data' task.
    transformed_df = ti.xcom_pull(task_ids="transform_pr_data")

    if transformed_df is None:
        raise ValueError("No DataFrame received from the transform task via XComs.")

    loader = DataLoader(output_dir=PROCESSED_DATA_DIR)
    loader.save_to_parquet(transformed_df)


# DAG Definition
# This is the main declaration of the pipeline's structure and schedule.

with DAG(
    dag_id="github_compliance_pipeline",
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    # Deliverable: Scheduled daily at 12:00 AM
    schedule="0 0 * * *",
    catchup=False,
    doc_md="""
    ### GitHub Compliance Pipeline
    This DAG orchestrates a complete ETL pipeline to monitor GitHub pull request compliance.
    It performs the following steps:
    1.  **Extract**: Fetches PR data from all repositories in the Scytale-exercise organization.
    2.  **Transform**: Validates the raw data, applies business logic to check for compliance, and generates a summary.
    3.  **Load**: Saves the final, transformed data to a timestamped Parquet file.
    """,
    tags=["scytale", "data-engineering"],
) as dag:
    # Task Definitions
    # Each task is an instance of an Airflow Operator. We use the PythonOperator
    # to execute our custom Python functions.

    # Task 1: Extract data from the GitHub API.
    extract_task = PythonOperator(
        task_id="extract_github_data",
        python_callable=run_extract,
    )

    # Task 2: Transform the raw JSON data into a structured DataFrame.
    transform_task = PythonOperator(
        task_id="transform_pr_data",
        python_callable=run_transform_and_push,
    )

    # Task 3: Load the transformed DataFrame into a Parquet file.
    load_task = PythonOperator(
        task_id="load_transformed_data",
        python_callable=run_load,
    )

    # Task Dependencies
    # Deliverable: Three tasks: extract -> transform -> load
    # This sets the execution order for the tasks, ensuring they run sequentially.
    extract_task >> transform_task >> load_task
