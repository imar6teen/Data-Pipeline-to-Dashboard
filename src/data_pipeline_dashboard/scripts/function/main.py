"""
    This script is used in cloud run function GCP to transform data and load it into bigquery.
    It is triggered by a pub/sub message. Data is then transformed and loaded into GCS transformed folder.
"""

import functions_framework
import base64

@functions_framework.cloud_event
def main(cloud_event):
    pass