import pandas as pd
import logging
import os
from datetime import datetime

# Configure a unified logging format for the entire script.
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)


class DataLoader:
    """
    A class to save a Pandas DataFrame to a Parquet file.

    This class handles the final step of the ETL pipeline, taking the transformed
    DataFrame and writing it to a persistent, columnar storage format (Parquet).
    """

    def __init__(self, output_dir: str):
        """
        Initializes the DataLoader.

        Args:
            output_dir (str): The directory where the Parquet file will be saved.
        """
        self.output_dir = output_dir
        # Ensure the output directory exists before attempting to save files.
        os.makedirs(self.output_dir, exist_ok=True)

    def save_to_parquet(self, df: pd.DataFrame):
        """
        Saves the DataFrame to a timestamped Parquet file.

        The Parquet format is chosen for its efficient compression and columnar storage,
        which is ideal for analytical workloads.

        Args:
            df (pd.DataFrame): The Pandas DataFrame to save.
        """
        if df.empty:
            logging.warning("DataFrame is empty. Nothing to save.")
            return

        # Technical requirement: Save with timestamp
        # A timestamp is added to each filename to ensure that each pipeline run
        # produces a unique output file, preventing data from being overwritten.
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        file_name = f"compliance_data_{timestamp}.parquet"
        file_path = os.path.join(self.output_dir, file_name)

        try:
            # The index=False argument prevents pandas from writing the DataFrame
            # index as a column in the Parquet file.
            df.to_parquet(file_path, index=False)
            logging.info(f"Successfully saved data to {file_path}")
        except Exception as e:
            # Catch potential I/O errors or issues with the Parquet library.
            logging.error(f"Failed to save DataFrame to Parquet: {e}")
            raise


def main():
    """
    An example of how to run this script standalone for testing purposes.
    In the Airflow DAG, the DataLoader class is imported and used directly.
    """
    logging.info("Running DataLoader standalone example.")

    # For testing, we create a sample DataFrame with the expected structure.
    data = {
        "pr_number": [1, 2],
        "pr_title": ["Test PR 1", "Test PR 2"],
        "author": ["testuser", "testuser"],
        "repository": ["test-repo", "test-repo"],
        "merged_at": ["2025-08-16T13:30:00Z", "2025-08-16T13:35:00Z"],
        "code_review_passed": [True, False],
        "status_checks_passed": [True, True],
        "is_compliant": [True, False],
    }
    sample_df = pd.DataFrame(data)

    PROCESSED_DATA_DIR = "/opt/airflow/data/processed"
    loader = DataLoader(output_dir=PROCESSED_DATA_DIR)
    loader.save_to_parquet(sample_df)


if __name__ == "__main__":
    # This standard Python construct ensures that main() is only called
    # when the script is executed directly.
    main()
