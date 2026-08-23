"""
    This script is used to transform data from csv to parquet format.
    It is used for consistency upload later. If there are new data on new parquet file, the parquet file will named after the date of the data
    on each folder inside GCS.
"""

import os
from pyarrow import csv, parquet
from pathlib import Path
from tqdm import tqdm
import time
import json

def main():
    id = time.time()
    folder_batch_name = f"{str(id).replace('.', '_')}"

    os.makedirs(f"./data/{folder_batch_name}", exist_ok=True)

    tables = []
    all_csv_files = os.listdir("./data")
    for csv_file in tqdm(all_csv_files, desc="Processing CSV files"):
        if not Path(os.path.join("data", csv_file)).is_file() or not csv_file.endswith(".csv"):
            continue
        
        

        if "olist" in csv_file:
            splitted = csv_file.split("olist")[1].split("_dataset")[0][1:]
        else:
            splitted = csv_file.split(".")[0]

        parquet_name = f"{id}-{splitted}.parquet"
        dest_path = os.path.join("data", folder_batch_name, parquet_name)

        tables.append({
            "name" : splitted,
            "path" : os.path.join(folder_batch_name, parquet_name)
        })
            
        print(f"Processing {csv_file}")
        if csv_file.endswith(".csv"):
            table = csv.read_csv(f"./data/{csv_file}")
            parquet.write_table(table, dest_path)
            # os.remove(f"./data/{csv_file}")

    manifest_json = {
        "batch" : folder_batch_name,
        "tables" : tables,
        "status" : "success"
    }

    with open(os.path.join("data", folder_batch_name, "manifest.json"), "w") as f:
        json.dump(manifest_json, f)
        print(f"Manifest file saved to {os.path.join('data', folder_batch_name, 'manifest.json')}")
if __name__ == "__main__":
    main()
