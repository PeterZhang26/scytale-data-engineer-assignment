import os
import json
import pandas as pd
import logging
from typing import Dict, List, Any, Optional

# Import the jsonschema library for data validation.
from jsonschema import validate, ValidationError

# Configure a unified logging format for the entire script.
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)

# Technical requirement: Predefine input using json-schema
# This schema defines the expected structure and data types of the raw JSON files.
# It acts as a contract for the data, ensuring that the transform step only processes
# data that conforms to the expected format, which prevents runtime errors.
PR_SCHEMA = {
    "type": "object",
    "properties": {
        "pr_metadata": {
            "type": "object",
            "properties": {
                "number": {"type": "integer"},
                "title": {"type": "string"},
                "user": {"type": "object", "properties": {"login": {"type": "string"}}},
                "merged_at": {"type": ["string", "null"]},
                "base": {
                    "type": "object",
                    "properties": {
                        "repo": {
                            "type": "object",
                            "properties": {"name": {"type": "string"}},
                        }
                    },
                },
            },
            "required": ["number", "title", "user", "merged_at", "base"],
        },
        "reviews": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {"state": {"type": "string"}},
                "required": ["state"],
            },
        },
        "status": {
            "type": ["object", "null"],
            "properties": {"state": {"type": "string"}},
            "required": ["state"],
        },
    },
    "required": ["pr_metadata", "reviews", "status"],
}


class GitHubTransform:
    """
    A class to transform raw GitHub PR data into a structured, compliant format.

    This class is responsible for reading the raw JSON data, validating its structure,
    applying business logic to determine compliance, and generating a clean
    Pandas DataFrame with summary statistics.
    """

    def __init__(self, raw_data_dir: str):
        """
        Initializes the GitHubTransform.

        Args:
            raw_data_dir (str): The directory where raw JSON files are stored.
        """
        self.raw_data_dir = raw_data_dir
        if not os.path.exists(self.raw_data_dir):
            raise FileNotFoundError(
                f"Raw data directory not found: {self.raw_data_dir}"
            )

    def _validate_pr_data(self, data: Dict[str, Any], file_path: str) -> bool:
        """
        Validates a single PR's data against the predefined PR_SCHEMA.

        Args:
            data (Dict[str, Any]): The loaded JSON data for a single PR.
            file_path (str): The path to the file, used for logging purposes.

        Returns:
            bool: True if the data is valid, False otherwise.
        """
        try:
            validate(instance=data, schema=PR_SCHEMA)
            return True
        except ValidationError as e:
            logging.warning(f"Schema validation failed for {file_path}: {e.message}")
            return False

    def _load_raw_data(self) -> List[Dict[str, Any]]:
        """
        Loads and validates all raw PR JSON files from the subdirectories.
        Only files that pass schema validation are returned.
        """
        all_pr_data = []
        for repo_dir in os.listdir(self.raw_data_dir):
            repo_path = os.path.join(self.raw_data_dir, repo_dir)
            if os.path.isdir(repo_path):
                for filename in os.listdir(repo_path):
                    if filename.endswith(".json"):
                        file_path = os.path.join(repo_path, filename)
                        try:
                            with open(file_path, "r") as f:
                                data = json.load(f)
                                # Validate data immediately after loading.
                                if self._validate_pr_data(data, file_path):
                                    all_pr_data.append(data)
                        except json.JSONDecodeError:
                            logging.warning(
                                f"Could not decode JSON from {file_path}. Skipping."
                            )
        return all_pr_data

    def _check_code_review_compliance(self, reviews: List[Dict[str, Any]]) -> bool:
        """
        Checks if a PR has at least one 'APPROVED' review.

        Business Logic: Code review is considered passed if there is at least one
        review with the state 'APPROVED'.
        """
        if not reviews:
            return False
        return any(review.get("state") == "APPROVED" for review in reviews)

    def _check_status_checks_compliance(self, status: Optional[Dict[str, Any]]) -> bool:
        """
        Checks if the combined status for a commit is 'success'.

        Business Logic: Status checks are considered passed if the overall 'state'
        of the combined status endpoint is 'success'.
        """
        if not status or "state" not in status:
            return False
        return status["state"] == "success"

    def transform_pr_data(self, pr_data: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """
        Transforms a single PR's raw data into a structured dictionary with compliance fields.

        Returns:
            A dictionary with the final, clean data structure, or None if processing fails.
        """
        try:
            metadata = pr_data["pr_metadata"]
            reviews = pr_data.get("reviews", [])
            status = pr_data.get("status")
            repo_name = metadata["base"]["repo"]["name"]

            # Apply business logic to determine compliance.
            code_review_passed = self._check_code_review_compliance(reviews)
            status_checks_passed = self._check_status_checks_compliance(status)
            is_compliant = code_review_passed and status_checks_passed

            # Return the data in the specified flat structure.
            return {
                "pr_number": metadata["number"],
                "pr_title": metadata["title"],
                "author": metadata["user"]["login"],
                "repository": repo_name,
                "merged_at": metadata["merged_at"],
                "code_review_passed": code_review_passed,
                "status_checks_passed": status_checks_passed,
                "is_compliant": is_compliant,
            }
        except (KeyError, TypeError) as e:
            # Catch errors from unexpectedly structured (but schema-valid) data.
            pr_number = pr_data.get("pr_metadata", {}).get("number", "Unknown")
            logging.error(f"Could not process PR #{pr_number} due to missing data: {e}")
            return None

    def calculate_summary_stats(self, df: pd.DataFrame):
        """Calculates and logs summary statistics about the compliance of all PRs."""
        if df.empty:
            logging.warning("DataFrame is empty. Cannot calculate statistics.")
            return

        total_prs = len(df)
        compliant_prs = df["is_compliant"].sum()
        compliance_rate = (compliant_prs / total_prs) * 100 if total_prs > 0 else 0
        violations_by_repo = (
            df[~df["is_compliant"]].groupby("repository").size().to_dict()
        )

        logging.info("========== Compliance Summary ==========")
        logging.info(f"Total Merged PRs Processed: {total_prs}")
        logging.info(f"Compliant PRs: {compliant_prs}")
        logging.info(f"Overall Compliance Rate: {compliance_rate:.2f}%")
        if violations_by_repo:
            logging.info("Violations by Repository:")
            for repo, count in violations_by_repo.items():
                logging.info(f"  - {repo}: {count} violation(s)")
        else:
            logging.info("No compliance violations found.")
        logging.info("======================================")

    def run(self) -> Optional[pd.DataFrame]:
        """
        Main execution method to run the entire transformation process.

        Returns:
            A Pandas DataFrame with the transformed data, or None if no data could be processed.
        """
        logging.info("Starting raw data transformation process.")
        raw_data = self._load_raw_data()

        if not raw_data:
            logging.warning("No valid raw data found to transform.")
            return None

        transformed_list = [self.transform_pr_data(pr) for pr in raw_data]
        # Filter out any PRs that failed during transformation.
        valid_transformed_list = [item for item in transformed_list if item is not None]

        if not valid_transformed_list:
            logging.warning("No data remained after transformation.")
            return None

        df = pd.DataFrame(valid_transformed_list)
        logging.info(f"Successfully transformed {len(df)} pull requests.")

        self.calculate_summary_stats(df)

        return df


if __name__ == "__main__":
    # This block allows the script to be run standalone for testing and debugging.
    RAW_DATA_DIR = "/opt/airflow/data/raw"

    transformer = GitHubTransform(raw_data_dir=RAW_DATA_DIR)
    transformed_df = transformer.run()

    if transformed_df is not None:
        # Print the head of the DataFrame to the console for quick verification.
        print("\nTransformed DataFrame Head:")
        print(transformed_df.head())
