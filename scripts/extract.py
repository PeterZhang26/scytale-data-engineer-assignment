import os
import requests
import json
import time
import logging
from typing import Dict, List, Any, Optional
from concurrent.futures import ThreadPoolExecutor, as_completed

# Import the tenacity library for robust retry logic on API calls.
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type,
)

# Configure a unified logging format for the entire script.
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)


class GitHubExtractor:
    """
    A class to extract pull request data from all repositories in a GitHub organization.

    This class encapsulates all logic related to fetching data from the GitHub API.
    It is designed to be resilient and performant, incorporating concurrency for speed
    and automatic retries for reliability.
    """

    API_BASE_URL = "https://api.github.com"

    def __init__(self, organization: str, output_dir_base: str, max_workers: int = 5):
        """
        Initializes the GitHubExtractor.

        Args:
            organization (str): The name of the GitHub organization to scan.
            output_dir_base (str): The base directory to save extracted raw data.
            max_workers (int): The number of concurrent threads to use for processing repositories.
        """
        self.organization = organization
        self.output_dir_base = output_dir_base
        self.max_workers = max_workers
        self.github_pat = os.getenv("GITHUB_PAT")

        if not self.github_pat:
            logging.error("GITHUB_PAT environment variable not set.")
            raise ValueError("GITHUB_PAT environment variable not set.")

        self.headers = {
            "Authorization": f"token {self.github_pat}",
            "Accept": "application/vnd.github.v3+json",
        }
        # Check the API rate limit on initialization to ensure we can proceed.
        self._check_rate_limit()

    def _check_rate_limit(self):
        """Checks and logs the current GitHub API rate limit status."""
        try:
            response = requests.get(
                f"{self.API_BASE_URL}/rate_limit", headers=self.headers
            )
            response.raise_for_status()
            rate_limit = response.json()["resources"]["core"]
            logging.info(
                f"Rate limit status: {rate_limit['remaining']}/{rate_limit['limit']}"
            )
        except requests.exceptions.RequestException as e:
            logging.error(f"Could not check rate limit: {e}")

    # Bonus requirement: Retry Logic with Exponential Backoff
    # The @retry decorator from the 'tenacity' library makes API calls more robust.
    # It automatically retries the function if it fails due to network or server-side errors.
    @retry(
        wait=wait_exponential(
            multiplier=1, min=4, max=10
        ),  # Waits 4s, then 8s, up to 10s between retries.
        stop=stop_after_attempt(3),  # Tries a maximum of 3 times.
        retry=retry_if_exception_type(
            requests.exceptions.RequestException
        ),  # Only retries on specific network-related exceptions.
        reraise=True,  # If all retries fail, the final exception is raised.
    )
    def _make_request(self, url: str) -> requests.Response:
        """A centralized method for making API requests, enhanced with retry logic."""
        logging.info(f"Making request to {url}")
        response = requests.get(url, headers=self.headers)
        response.raise_for_status()  # Raises an HTTPError for bad responses (4xx or 5xx)
        return response

    def _fetch_paginated_data(self, url: str) -> List[Dict[str, Any]]:
        """
        Fetches all pages of data from a paginated GitHub API endpoint.
        This method handles the 'Link' header to traverse through all result pages.
        """
        results = []
        while url:
            try:
                response = self._make_request(url)
                results.extend(response.json())

                # Check for the 'next' page link in the response headers.
                if "link" in response.headers:
                    links = response.headers["link"].split(", ")
                    url = next(
                        (
                            link[link.find("<") + 1 : link.find(">")]
                            for link in links
                            if 'rel="next"' in link
                        ),
                        None,
                    )
                else:
                    url = None  # No more pages

                # Technical requirement: Respect API Rate Limits
                # Proactively pause if the remaining API calls are low.
                if int(response.headers.get("X-RateLimit-Remaining", 10)) < 10:
                    logging.warning("Rate limit low. Pausing for 60 seconds.")
                    time.sleep(60)
            except requests.exceptions.RequestException as e:
                logging.error(f"Failed to fetch {url} after multiple retries: {e}")
                break  # Stop paginating if a request ultimately fails.
        return results

    def _fetch_single_endpoint(self, url: str) -> Optional[Dict[str, Any]]:
        """Fetches data from a single, non-paginated endpoint using the retry mechanism."""
        try:
            response = self._make_request(url)
            return response.json()
        except requests.exceptions.RequestException as e:
            logging.error(
                f"Failed to fetch single endpoint {url} after multiple retries: {e}"
            )
            return None

    def _save_data_to_json(self, data: Dict[str, Any], repo_name: str, pr_number: int):
        """Saves a dictionary to a JSON file in a repo-specific directory."""
        repo_output_dir = os.path.join(self.output_dir_base, repo_name)
        os.makedirs(repo_output_dir, exist_ok=True)
        file_path = os.path.join(repo_output_dir, f"pr_{pr_number}.json")
        try:
            with open(file_path, "w") as f:
                json.dump(data, f, indent=4)
            logging.info(
                f"Successfully saved data for PR #{pr_number} in {repo_name} to {file_path}"
            )
        except IOError as e:
            logging.error(f"Could not write to file {file_path}: {e}")

    def get_organization_repos(self) -> List[Dict[str, Any]]:
        """Fetches all repositories for the configured GitHub organization."""
        repos_url = f"{self.API_BASE_URL}/orgs/{self.organization}/repos?per_page=100"
        logging.info(f"Fetching repositories for organization: {self.organization}")
        return self._fetch_paginated_data(repos_url)

    def process_repo(self, repo: Dict[str, Any]):
        """Processes a single repository to extract its merged pull requests."""
        repo_name = repo["name"]
        logging.info(f"========== Processing Repository: {repo_name} ==========")

        prs_url = f"{self.API_BASE_URL}/repos/{self.organization}/{repo_name}/pulls?state=closed&per_page=100"
        all_prs = self._fetch_paginated_data(prs_url)
        merged_prs = [pr for pr in all_prs if pr.get("merged_at")]

        if not merged_prs:
            logging.info(f"No merged PRs found for repository {repo_name}. Skipping.")
            return

        logging.info(f"Found {len(merged_prs)} merged PRs for {repo_name}.")
        for pr in merged_prs:
            self.process_pr(pr, repo_name)

    def process_pr(self, pr: Dict[str, Any], repo_name: str):
        """
        Fetches detailed data for a single pull request and saves it.
        This method handles API edge cases where certain links may not exist in the PR data.
        """
        pr_number = pr["number"]
        logging.info(f"--- Processing PR #{pr_number} from {repo_name} ---")

        pr_details = {"pr_metadata": pr}

        # Safely get the reviews URL using .get() to avoid KeyErrors.
        reviews_url = pr.get("_links", {}).get("reviews", {}).get("href")
        if reviews_url:
            pr_details["reviews"] = self._fetch_paginated_data(reviews_url)
        else:
            logging.warning(
                f"No reviews link found for PR #{pr_number} in {repo_name}. Storing empty list."
            )
            pr_details["reviews"] = []

        # Safely get the commits URL.
        commits_url = pr.get("_links", {}).get("commits", {}).get("href")
        if commits_url:
            pr_details["commits"] = self._fetch_paginated_data(commits_url)
        else:
            logging.warning(
                f"No commits link found for PR #{pr_number} in {repo_name}. Storing empty list."
            )
            pr_details["commits"] = []

        # Safely get the head commit SHA to fetch status checks.
        commit_sha = pr.get("head", {}).get("sha")
        if commit_sha:
            status_url = f"{self.API_BASE_URL}/repos/{self.organization}/{repo_name}/commits/{commit_sha}/status"
            pr_details["status"] = self._fetch_single_endpoint(status_url)
        else:
            logging.warning(
                f"No head commit SHA found for PR #{pr_number} in {repo_name}. Storing empty dict for status."
            )
            pr_details["status"] = {}

        self._save_data_to_json(pr_details, repo_name, pr_number)

    def run(self):
        """
        The main execution method to run the entire extraction process.
        It orchestrates fetching repositories and processing them concurrently.
        """
        logging.info(
            f"Starting GitHub data extraction for organization '{self.organization}'."
        )

        all_repos = self.get_organization_repos()
        if not all_repos:
            logging.warning(
                f"No repositories found for organization {self.organization}."
            )
            return

        logging.info(
            f"Found {len(all_repos)} repositories. Processing concurrently with {self.max_workers} workers."
        )

        # Bonus requirement: Concurrent API Calls
        # A ThreadPoolExecutor is used to process multiple repositories at the same time.
        # This significantly improves performance for I/O-bound tasks like making API calls.
        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            # Submit each repository to be processed by a worker thread.
            futures = [executor.submit(self.process_repo, repo) for repo in all_repos]
            # Wait for all futures to complete and check for any exceptions.
            for future in as_completed(futures):
                try:
                    future.result()  # Calling .result() will raise any exceptions that occurred in the thread.
                except Exception as e:
                    logging.error(
                        f"An error occurred while processing a repository: {e}",
                        exc_info=True,
                    )

        logging.info("Data extraction process completed for all repositories.")


if __name__ == "__main__":
    # This block allows the script to be run standalone for testing and debugging.
    ORG_NAME = "Scytale-exercise"
    OUTPUT_DIR = "/opt/airflow/data/raw"

    extractor = GitHubExtractor(organization=ORG_NAME, output_dir_base=OUTPUT_DIR)
    extractor.run()
