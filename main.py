import os
import re
import time
import requests
import json
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Lock

# --- 日志配置 ---
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler("download.log", encoding="utf-8"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# API Configuration
DOMAIN = "https://open-api.123pan.com"
OFFLINE_DOWNLOAD_URL = f"{DOMAIN}/api/v1/offline/download"
PROCESS_URL = f"{DOMAIN}/api/v1/offline/download/process"
MKDIR_URL = f"{DOMAIN}/upload/v1/file/mkdir"

# === REQUIRED: Replace with your actual access token ===
ACCESS_TOKEN = ""

# === Task concurrency, fixed at 10 ===
MAX_WORKERS = 10

# Global variables for caching and thread safety
version_to_dir_id = {}
dir_creation_lock = Lock()
# API headers
HEADERS = {
    'Content-Type': 'application/json',
    'Platform': 'open_platform',
    'Authorization': f'Bearer {ACCESS_TOKEN}'
}


# --- Helper Functions ---
def extract_version_and_filename(url):
    """Extracts the version number and filename from a URL."""
    try:
        match = re.search(r'gradle-([\d.]+(?:-rc-[\d.]+)?)-.*', url)
        if match:
            version = match.group(1)
        else:
            version = 'other'

        file_name = url.split('/')[-1]
        return version, file_name
    except Exception as e:
        logger.error(f"Failed to parse URL: {url}, Error: {e}")
        return None, None


def create_directory(name, parent_id):
    """
    Creates a new directory via API.
    Returns the new directory's ID or None on failure.
    """
    payload = {"name": name, "parentID": parent_id}
    try:
        response = requests.post(MKDIR_URL, headers=HEADERS, data=json.dumps(payload))
        response.raise_for_status()
        data = response.json()
        if data['code'] == 0:
            dir_id = data['data']['dirID']
            logger.info(f"Successfully created directory: '{name}', ID: {dir_id}")
            return dir_id
        else:
            logger.warning(f"Failed to create directory: '{name}', Error: {data.get('message')}")
            return None
    except requests.exceptions.RequestException as e:
        logger.error(f"Request error while creating directory: {e}")
        return None


def create_download_task(url, file_name, dir_id):
    """Creates an offline download task with infinite retries."""
    payload = {
        "url": url,
        "fileName": file_name,
        "dirID": dir_id
    }
    while True:
        try:
            response = requests.post(OFFLINE_DOWNLOAD_URL, headers=HEADERS, data=json.dumps(payload))
            response.raise_for_status()
            data = response.json()
            if data['code'] == 0:
                task_id = data['data']['taskID']
                logger.info(f"Successfully created download task: '{file_name}', ID: {task_id}")
                return task_id
            else:
                logger.warning(f"Failed to create download task: '{file_name}', Error: {data.get('message')}")
                time.sleep(10)
        except requests.exceptions.RequestException as e:
            logger.error(f"Request error while creating download task: {e}")
            time.sleep(10)


def get_task_progress(task_id):
    """Gets task progress and status, handling query failures."""
    try:
        response = requests.get(PROCESS_URL, headers=HEADERS, params={'taskID': task_id})
        response.raise_for_status()
        data = response.json()
        if data['code'] == 0:
            return data['data']['process'], data['data']['status']
        else:
            return None, None
    except requests.exceptions.RequestException as e:
        logger.error(f"Request error while getting task progress for ID {task_id}: {e}")
        return None, None


def process_task(url, file_name, parent_dir_id):
    """
    Handles a full download task, including getting the correct directory ID,
    creating the task, and polling for completion with infinite retries.
    """
    version, _ = extract_version_and_filename(url)
    if not version:
        return False

    logger.info(f"\n--- Processing: {file_name}, Version: {version} ---")

    # Get directory ID from the pre-populated global cache
    dir_id = version_to_dir_id.get(version)
    if not dir_id:
        logger.warning(f"Warning: Directory ID for version '{version}' not found. Cannot proceed with download.")
        return False

    # Infinite retry for creating and polling the download task
    while True:
        task_id = create_download_task(url, file_name, dir_id)
        if not task_id:
            time.sleep(10)
            continue

        while True:
            progress, status = get_task_progress(task_id)
            if progress is None or status is None:
                time.sleep(10)
                continue

            logger.info(f"'{file_name}' Progress: {progress:.2f}%, Status: {status}")

            if status == 2:
                logger.info(f"'{file_name}' Download successful!")
                return True
            elif status == 1:
                logger.warning(f"'{file_name}' Download failed, retrying...")
                break  # Break inner loop to re-create the task

            time.sleep(10)


### Main Program ###
def main():
    logger.info("Reading urls.txt...")
    urls_to_process = []
    try:
        with open('urls.txt', 'r', encoding='utf-8') as f:
            urls_to_process = [line.strip() for line in f if line.strip()]
    except FileNotFoundError:
        logger.error("Error: urls.txt not found!")
        return

    if not urls_to_process:
        logger.warning("urls.txt is empty, nothing to download.")
        return

    logger.info("\n--- Creating parent directory 'Gradle' ---")
    gradle_dir_id = create_directory("Gradle", 0)
    if not gradle_dir_id:
        logger.warning("Warning: Failed to create 'Gradle' directory. Please check permissions or if it already exists.")
        return

    # Phase 1: Identify all unique versions and create their directories sequentially
    unique_versions = sorted(list(set(extract_version_and_filename(u)[0] for u in urls_to_process if extract_version_and_filename(u)[0])))
    logger.info("\n--- Pre-creating all version subdirectories ---")
    for version in unique_versions:
        # Check if the version is already in our cache from a previous run
        if version in version_to_dir_id:
            continue

        dir_id = create_directory(version, gradle_dir_id)
        # Use a lock to ensure thread-safe writes to the global dictionary
        if dir_id:
            with dir_creation_lock:
                version_to_dir_id[version] = dir_id
        else:
            logger.warning(f"Failed to create directory for version '{version}'. This may cause subsequent download failures.")

    # Phase 2: Submit all download tasks to the thread pool
    logger.info("\nAll directories created. Submitting download tasks with a thread pool...")
    download_items = [(url, extract_version_and_filename(url)[1], gradle_dir_id) for url in urls_to_process]

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(process_task, item[0], item[1], item[2]): item for item in download_items}

        for future in as_completed(futures):
            item = futures[future]
            try:
                result = future.result()
                if result:
                    logger.info(f"Task '{item[1]}' completed successfully.")
                else:
                    logger.warning(f"Task '{item[1]}' failed after all retries.")
            except Exception as e:
                logger.error(f"Task '{item[1]}' encountered an exception: {e}")

    logger.info("\nAll offline download tasks finished.")


if __name__ == "__main__":
    main()