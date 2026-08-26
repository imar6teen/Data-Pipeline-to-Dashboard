# Data Pipeline Dashboard

An event-driven data pipeline that ingests the [Olist Brazilian E-commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce), stages it in Google Cloud Storage, and transforms it into a dimensional warehouse model (fact constellation) ready for [dashboard consumption using Cloud Run Function and PubSub](https://datastudio.google.com/reporting/cfdfc13d-d955-4581-b27e-81bebc4e7529).

![Architecture](architecture.png)

## How It Works

The pipeline runs in two phases: a local batch-prep phase, followed by an automated, event-driven transform phase on GCP.

### 1. Batch preparation (local)

1. Download the Olist dataset (`.csv` files) and place them in `./data` (flat, not inside folders).
2. Run `csv_to_parquet.py` — converts every CSV into Parquet inside a timestamped batch folder (`data/<unix_ts>_<id>/`) and generates a `manifest.json` describing the batch.
3. Run `upload_data_folder.py` — uploads each batch folder to `raw/` in your GCS bucket. _(Bootstrap script, intended for one-time use per batch.)_

### 2. Event-driven transformation (GCP)

1. Uploading `manifest.json` fires a GCS Object Finalize notification to a Pub/Sub topic.
2. The Pub/Sub message triggers a Cloud Run Function (`src/data_pipeline_dashboard/scripts/function/main.py`).
3. The function validates the payload with Pydantic, reads the manifest, and loads all source Parquet tables from `SOURCE_FOLDER`.
4. It builds the dimensional model, validates it, and writes the resulting tables to `DEST_FOLDER/<batch>/`.

A local version of the same transformation logic lives in `src/data_pipeline_dashboard/scripts/transform.py` for development/testing without deploying.

## Data Model

Source OLTP tables are reshaped into a fact constellation schema:

![Fact Constellation](fact_constellation.png)
![Data Relation](data_relation.png)
![Olist ERD](olist_erd.png)

| Table           | Grain                                 | Notes                                                                                                |
| --------------- | ------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| `dim_Time`      | One row per calendar date             | Surrogate `time_id` = `YYYYMMDD`; year/month/quarter/week/day attributes                             |
| `dim_Orders`    | One row per order                     | Order status                                                                                         |
| `dim_Customers` | One row per business-level customer   | PK is `customer_unique_id`                                                                           |
| `dim_Location`  | One row per ZIP prefix / city / state | Composite `location_id`                                                                              |
| `dim_Products`  | One row per product                   | Includes English category translation                                                                |
| `dim_Payments`  | One row per payment event             | `payment_id` = `order_id` + sequential                                                               |
| `fact_Sales`    | Order item × payment                  | Price/freight are proportionally allocated across payments via `allocation_ratio`, preserving totals |
| `fact_Reviews`  | Review × order item                   | ⚠️ `review_score` is **not additive** after expansion                                                |
| `fact_Delivery` | One row per order                     | Role-playing time FKs for actual vs. estimated delivery                                              |

## Project Structure

```
.
├── data/                          # Source CSVs and generated parquet batches
├── src/
│   └── data_pipeline_dashboard/
│       └── scripts/
│           ├── csv_to_parquet.py      # Local: CSV -> Parquet batches + manifest.json
│           ├── upload_data_folder.py  # Local: upload batches to GCS raw/
│           ├── transform.py           # Local/dev version of the warehouse build
│           └── function/
│               ├── main.py            # Cloud Run Function (Pub/Sub triggered)
│               └── requirements.txt   # Deploy-time dependencies
├── architecture.png
├── fact_constellation.png
├── data_relation.png
└── olist_erd.png
```

## Requirements

- Python >= 3.11
- [uv](https://docs.astral.sh/uv/) package manager
- A GCP project with:
  - A Cloud Storage bucket
  - A Pub/Sub topic wired to bucket Object Finalize notifications (`.json` uploads)
  - A Cloud Run Function deployed from `src/data_pipeline_dashboard/scripts/function`
- Service account credentials with access to the bucket

## Setup

1. Clone and sync dependencies:

   ```bash
   git clone https://github.com/imar6teen/Data-Pipeline-Dashboard.git
   cd Data-Pipeline-Dashboard
   uv sync
   ```

2. Create a `.env` file at the project root:

   ```dotenv
   GOOGLE_APPLICATION_CREDENTIALS=path/to/service-account-key.json
   BUCKET_NAME=your-bucket-name
   SOURCE_FOLDER=raw          # where batch folders are uploaded
   DEST_FOLDER=transformed    # where warehouse tables land
   ```

## Usage

From the project root, run the local phase in order:

```bash
# 1. Place Olist CSVs in ./data first, then:
uv run src/data_pipeline_dashboard/scripts/csv_to_parquet.py

# 2. Upload the generated batch folders to GCS (triggers the function)
uv run src/data_pipeline_dashboard/scripts/upload_data_folder.py
```

Once `manifest.json` lands in the bucket, the Cloud Run Function builds and validates the warehouse automatically. Progress and reconciliation output appear in the function's logs.

For a purely local dry run of the transformation against an existing batch folder:

```bash
uv run src/data_pipeline_dashboard/scripts/transform.py
# outputs to ./data/transform-example/<batch>/
```

### Deploying the Cloud Function (example)

```bash
gcloud functions deploy olist-transform \
  --gen2 \
  --runtime=python311 \
  --region=<REGION> \
  --source=src/data_pipeline_dashboard/scripts/function \
  --entry-point=main \
  --trigger-topic=<YOUR_GCS_NOTIFY_TOPIC>
```

Set `BUCKET_NAME`, `SOURCE_FOLDER`, and `DEST_FOLDER` as function environment variables.

## Built-in Validation

Before writing any table, the pipeline enforces:

- **Primary key uniqueness** on every dimension and `fact_Delivery`
- **Sales reconciliation** — total price/freight in `fact_Sales` must match the source `order_items` within tolerance
- **Foreign key checks** between facts and dimensions (orphans currently tolerated by design)

## Dataset

[Olist Brazilian E-commerce](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) — 100k orders from 2016–2018 across multiple Brazilian marketplaces, including order items, payments, reviews, customers, products, sellers, and geolocation.
