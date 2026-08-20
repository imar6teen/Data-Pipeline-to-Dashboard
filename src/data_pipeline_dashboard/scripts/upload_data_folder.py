"""
    This script is used to upload folders of data to GCP Storage.
    Note : This Script only be used one time to upload the data folder.
    If there are new data on new parquet file, the parquet file will named after the date of the data
    on each folder inside GCS.
"""

from google.cloud import storage
from dotenv import load_dotenv
import os
from pathlib import Path

load_dotenv()

BUCKET_NAME = os.getenv("BUCKET_NAME")

storage_client = storage.Client()
bucket = storage_client.bucket(BUCKET_NAME)

def create_folder(folder_name):
    if not folder_name.endswith("/"):
        folder_name += "/"
    blob = bucket.blob("raw/" + folder_name)
    blob.upload_from_string("", content_type='application/x-www-form-urlencoded;charset=UTF-8')
    print(f"Folder {folder_name} created in {BUCKET_NAME}")

def upload_files(folder_name, file_name):
    if not file_name.endswith(".parquet"):
        return

    blob = bucket.blob("raw/" + folder_name + "/" + file_name)
    blob.upload_from_filename(os.path.join("./data", folder_name, file_name))
    print(f"File {file_name} uploaded to {BUCKET_NAME} in {folder_name}")

def main():
    directories = os.listdir("./data")

    directories = [i for i in directories if os.path.isdir(os.path.join("./data", i))]

    for directory in directories:
        create_folder(directory)
        for file in os.listdir(os.path.join("./data", directory)):
            upload_files(directory, file)

if __name__ == "__main__":
    main()
