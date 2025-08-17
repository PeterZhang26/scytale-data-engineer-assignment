## GitHub Pull Request Compliance Monitoring Pipeline

This project contains a complete ETL pipeline designed to monitor GitHub pull request practices across an organization's repositories. It uses Apache Airflow to orchestrate the extraction, transformation, and loading of PR data to ensure code review and status check standards are met.

## Tech Stack

- **Orchestration**: Apache Airflow 2.11.0

- **Containerization**: Docker & Docker Compose

- **Data Processing**: Python, Pandas

- **Storage**: Local Parquet files

- **Supporting Libraries**: `requests` for API interaction, `tenacity` for retries, `jsonschema` for validation.

## Environment Setup Instructions

Follow these steps to set up and run the ETL pipeline locally.

### Prerequisites

- Docker

- Docker Compose

### 1. Clone the Repository

Clone this repository to your local machine:

```
git clone https://github.com/PeterZhang26/scytale-data-engineer-assignment.git
cd scytale-data-engineer-assignment
```

### 2. Configure GitHub Personal Access Token (PAT)

This pipeline requires a GitHub PAT to interact with the GitHub API and avoid strict rate limits.

1. Create a new file named `.env` in the root of the project directory.

2. Add your GitHub PAT to this file as follows:

   ```
   # .env
   GITHUB_PAT=your_personal_access_token_here
   ```

   _Note: The `.gitignore` file is configured to prevent this file from being committed to the repository._

### 3. Build and Launch the Environment

Run the following command from the project's root directory to build the Docker images and start the Airflow and Postgres containers:

```
docker-compose up -d --build
```

The `--build` flag ensures that all Python dependencies from `requirements.txt` are installed. The environment may take a few minutes to initialize the first time.

### 4. Access the Airflow UI

1. Once the containers are running, open your web browser and navigate to:
   `http://localhost:8080`

2. Log in with the default credentials:

- Username: `airflow`

- Password: `airflow`

### 5. Run the Pipeline

1. On the Airflow dashboard, you will see a DAG named `github_compliance_pipeline`.

2. By default, it is paused. Click the toggle switch on the left to unpause it.

3. To run the pipeline immediately, click the Play (▶️) button on the right and select "Trigger DAG".

4. You can monitor the progress of the run in the "Grid" view. A successful run will result in a new Parquet file being created in the `data/processed` directory.

## Project Structure

The repository is organized into the following structure:

```
.
├── dags/
│   └── github_compliance_dag.py   # The Airflow DAG definition
├── data/
│   ├── processed/                 # Stores final Parquet files (created at runtime)
│   └── raw/                       # Stores raw JSON files (created at runtime)
├── logs/                          # Airflow logs (created at runtime)
├── sample_outputs/
│   ├── sample_pr.json             # A sample raw JSON output file
│   └── sample_compliance.parquet  # A sample final Parquet output file
├── scripts/
│   ├── extract.py                 # Logic for the Extract task
│   ├── transform.py               # Logic for the Transform task
│   └── load.py                    # Logic for the Load task
├── .env                           # Example environment file for configuration
├── .gitignore                     # Specifies files for Git to ignore
├── docker-compose.yml             # Defines the Docker environment
├── README.md                      # Project documentation (this file)
└── requirements.txt               # Python dependencies
```

## Design Decisions

Several key decisions were made to ensure the pipeline is robust, maintainable, and production-ready.

1. **Object-Oriented Programming (OOP) for Scripts**: The logic for the extract, transform, and load steps was encapsulated into classes (`GitHubExtractor`, `GitHubTransform`, `DataLoader`). This approach improves code organization, makes the logic reusable, and simplifies testing and maintenance.

2. **Robust Airflow Configuration**: A multi-container setup with a dedicated Postgres database was chosen over the default `standalone` mode. This is the recommended configuration for Airflow as it is more stable and scalable, especially when using the `LocalExecutor`.

3. **Concurrency and Resilience in Extraction**:

   - **Concurrency**: The extract script uses a `ThreadPoolExecutor` to process multiple repositories in parallel, significantly speeding up the I/O-bound data extraction process.

   - **Resilience**: The `tenacity` library was implemented to provide exponential backoff and retries for API requests, making the pipeline resilient to transient network issues.

4. **Input Validation with JSON Schema**: The transform script validates all incoming raw JSON files against a predefined schema. This data engineering best practice ensures data quality and prevents the pipeline from failing due to unexpected or malformed data structures.

5. **Data Exchange via XComs**: The transformed Pandas DataFrame is passed from the `transform` task to the `load` task using Airflow's native XComs, which is the standard Airflow pattern for passing small to medium-sized data between tasks.

## Logging Format and Alerting

### Logging

Comprehensive logging is implemented throughout the Python scripts using Python's built-in logging module. The log format is configured to be clear and informative:

`%(asctime)s - %(levelname)s - %(message)s`

Example Log: `2025-08-17 14:30:00,123 - INFO - Starting GitHub data extraction...`

- **INFO**: Used for tracking the normal flow of the application.

- **WARNING**: Used for non-critical issues or API edge cases that are handled gracefully.

- **ERROR**: Used for critical failures that stop a process.

All logs are captured by Airflow and are accessible through the Airflow UI.

### Alerting

This pipeline does not have an explicit alerting mechanism configured. In a production environment, Airflow's built-in alerting capabilities could be leveraged to send notifications on task failure via Email or Slack integrations.
