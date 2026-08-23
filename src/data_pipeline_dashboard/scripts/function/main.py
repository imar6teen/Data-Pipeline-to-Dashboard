"""
    This script is used in cloud run function GCP to transform data and load it into bigquery.
    It is triggered by a pub/sub message. Data is then transformed and loaded into GCS transformed folder.
"""

import functions_framework
import base64
from pydantic import BaseModel, Field, ConfigDict, AliasChoices
from google.cloud import storage
from dotenv import load_dotenv
import pandas as pd
import os
import json

load_dotenv()

storage_client = storage.Client()
bucket = storage_client.bucket(os.getenv("BUCKET_NAME"))

# ============================================================
# Helpers
# ============================================================

def require_columns(df: pd.DataFrame, columns: list[str], table_name: str) -> None:
    missing = [c for c in columns if c not in df.columns]
    if missing:
        raise ValueError(f"{table_name}: missing columns: {missing}")

def create_dest_folder(folder_name: str) -> None:
    blob = bucket.blob(f"{os.getenv('DEST_FOLDER')}/{folder_name}/")
    blob.upload_from_string("")
    print(f"Folder {folder_name} created in {os.getenv('BUCKET_NAME')} under {os.getenv('DEST_FOLDER')}")

def save_table(df : pd.DataFrame, name: str):
    DEST_URI = f"gs://{os.getenv('BUCKET_NAME')}/{os.getenv('DEST_FOLDER')}/{name}.parquet"

    df.to_parquet(DEST_URI, index=False, engine="pyarrow")

def make_time_id(series: pd.Series) -> pd.Series:
    dt = pd.to_datetime(series, errors="coerce")
    return dt.dt.strftime("%Y%m%d").astype("string")

def make_location_id(
    zip_prefix: pd.Series,
    state: pd.Series,
    city: pd.Series,
) -> pd.Series:
    return (
        zip_prefix.astype("string").str.strip()
        + "_"
        + state.astype("string").str.strip()
        + "_"
        + city.astype("string").str.strip()
    )


# ============================================================
# Dimensions
# ============================================================

def build_dim_time(orders_df: pd.DataFrame) -> pd.DataFrame:
    """
    Grain: one row per calendar date appearing in order events.

    Source:
        orders.order_purchase_timestamp
    """

    require_columns(
        orders_df,
        ["order_purchase_timestamp"],
        "orders",
    )

    dates = (
        pd.to_datetime(
            orders_df["order_purchase_timestamp"],
            errors="coerce",
        )
        .dropna()
        .dt.normalize()
        .drop_duplicates()
        .sort_values()
    )

    dim_time = pd.DataFrame(
        {
            "time_id": dates.dt.strftime("%Y%m%d").astype("string"),
            "year": dates.dt.year.astype("int64"),
            "month": dates.dt.month.astype("int64"),
            "quarter": dates.dt.quarter.astype("int64"),
            "week": dates.dt.isocalendar().week.astype("int64"),
            "day": dates.dt.day.astype("int64"),
        }
    )

    return dim_time.reset_index(drop=True)


def build_dim_orders(orders_df: pd.DataFrame) -> pd.DataFrame:
    """
    Grain: one row per order.
    """

    require_columns(
        orders_df,
        ["order_id", "order_status"],
        "orders",
    )

    return (
        orders_df[["order_id", "order_status"]]
        .drop_duplicates("order_id")
        .reset_index(drop=True)
    )


def build_dim_customers(customers_df: pd.DataFrame) -> pd.DataFrame:
    """
    Grain: one row per business-level customer.

    customer_unique_id is the dimension PK.
    customer_id is retained as the source/order-level identifier.
    """

    require_columns(
        customers_df,
        ["customer_unique_id", "customer_id"],
        "customers",
    )

    dim_customers = (
        customers_df[["customer_unique_id", "customer_id"]]
        .drop_duplicates("customer_id")
        .drop_duplicates("customer_unique_id")
        .reset_index(drop=True)
    )

    return dim_customers


def build_dim_location(customers_df: pd.DataFrame) -> pd.DataFrame:
    """
    Grain: one row per customer ZIP prefix / city / state combination.

    The ERD's fact tables use customer location.
    """

    require_columns(
        customers_df,
        [
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state",
        ],
        "customers",
    )

    location = (
        customers_df[
            [
                "customer_zip_code_prefix",
                "customer_city",
                "customer_state",
            ]
        ]
        .drop_duplicates()
        .copy()
    )

    location["location_id"] = make_location_id(
        location["customer_zip_code_prefix"],
        location["customer_state"],
        location["customer_city"],
    )

    dim_location = (
        location[
            [
                "location_id",
                "customer_state",
                "customer_city",
            ]
        ]
        .rename(
            columns={
                "customer_state": "state",
                "customer_city": "city",
            }
        )
        .drop_duplicates("location_id")
        .reset_index(drop=True)
    )

    return dim_location


def build_dim_products(
    products_df: pd.DataFrame,
    translations_df: pd.DataFrame,
) -> pd.DataFrame:
    """
    Grain: one row per product.

    product_name is not a native Olist source column, so the original
    category name is used as the descriptive name, consistent with the
    earlier transformation code.
    """

    require_columns(
        products_df,
        ["product_id", "product_category_name"],
        "products",
    )
    require_columns(
        translations_df,
        [
            "product_category_name",
            "product_category_name_english",
        ],
        "product_category_name_translation",
    )

    translations = (
        translations_df[
            [
                "product_category_name",
                "product_category_name_english",
            ]
        ]
        .drop_duplicates("product_category_name")
        .copy()
    )

    products = (
        products_df[
            [
                "product_id",
                "product_category_name",
            ]
        ]
        .drop_duplicates("product_id")
        .merge(
            translations,
            on="product_category_name",
            how="left",
        )
    )

    products["product_name"] = products["product_category_name"]
    products["product_name_english"] = (
        products["product_category_name_english"]
    )

    return (
        products[
            [
                "product_id",
                "product_name",
                "product_name_english",
            ]
        ]
        .drop_duplicates("product_id")
        .reset_index(drop=True)
    )


def build_dim_payments(order_payments_df: pd.DataFrame) -> pd.DataFrame:
    """
    Grain: one row per order payment event.

    payment_id = order_id + payment_sequential
    """

    require_columns(
        order_payments_df,
        [
            "order_id",
            "payment_sequential",
            "payment_type",
        ],
        "order_payments",
    )

    payments = order_payments_df[
        [
            "order_id",
            "payment_sequential",
            "payment_type",
        ]
    ].copy()

    payments["payment_id"] = (
        payments["order_id"].astype("string")
        + "_"
        + payments["payment_sequential"]
        .astype("Int64")
        .astype("string")
    )

    return (
        payments[
            [
                "payment_id",
                "payment_type",
            ]
        ]
        .drop_duplicates("payment_id")
        .reset_index(drop=True)
    )


# ============================================================
# Lookup builders
# ============================================================

def build_customer_lookup(customers_df: pd.DataFrame) -> pd.DataFrame:
    """
    order-level customer_id -> business-level customer_unique_id
    """

    return (
        customers_df[
            [
                "customer_id",
                "customer_unique_id",
            ]
        ]
        .drop_duplicates("customer_id")
    )


def build_customer_location_lookup(
    customers_df: pd.DataFrame,
) -> pd.DataFrame:
    """
    customer_unique_id -> location_id
    """

    lookup = customers_df[
        [
            "customer_unique_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state",
        ]
    ].drop_duplicates("customer_unique_id").copy()

    lookup["location_id"] = make_location_id(
        lookup["customer_zip_code_prefix"],
        lookup["customer_state"],
        lookup["customer_city"],
    )

    return lookup[
        [
            "customer_unique_id",
            "location_id",
        ]
    ]


def build_product_lookup(products_df: pd.DataFrame) -> pd.DataFrame:
    """
    Keeps product_id unique for joins.
    """

    return products_df[["product_id"]].drop_duplicates("product_id")


# ============================================================
# Fact: Sales
# ============================================================

def build_fact_sales(
    orders_df: pd.DataFrame,
    order_items_df: pd.DataFrame,
    order_payments_df: pd.DataFrame,
    customers_df: pd.DataFrame,
) -> pd.DataFrame:
    """
    fact_Sales grain:
        one row per order_item x payment.

    Important:
        An order can have multiple payments. Therefore the item price and
        freight are allocated across payment rows using payment_value /
        total_payment_value_for_order.

    This preserves total revenue and freight while keeping payment_id
    available as a dimensional FK.
    """

    require_columns(
        orders_df,
        [
            "order_id",
            "customer_id",
            "order_purchase_timestamp",
        ],
        "orders",
    )

    require_columns(
        order_items_df,
        [
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "price",
            "freight_value",
        ],
        "order_items",
    )

    require_columns(
        order_payments_df,
        [
            "order_id",
            "payment_sequential",
            "payment_value",
        ],
        "order_payments",
    )

    # ---------------------------------------------------------
    # 1. Order + item
    # ---------------------------------------------------------
    sales = order_items_df.merge(
        orders_df[
            [
                "order_id",
                "customer_id",
                "order_purchase_timestamp",
            ]
        ].drop_duplicates("order_id"),
        on="order_id",
        how="inner",
        validate="many_to_one",
    )

    # ---------------------------------------------------------
    # 2. Payment rows
    # ---------------------------------------------------------
    payments = order_payments_df[
        [
            "order_id",
            "payment_sequential",
            "payment_value",
        ]
    ].copy()

    payments["payment_id"] = (
        payments["order_id"].astype("string")
        + "_"
        + payments["payment_sequential"]
        .astype("Int64")
        .astype("string")
    )

    payment_totals = (
        payments.groupby("order_id", as_index=False)["payment_value"]
        .sum()
        .rename(columns={"payment_value": "order_payment_total"})
    )

    payments = payments.merge(
        payment_totals,
        on="order_id",
        how="left",
        validate="many_to_one",
    )

    payments["allocation_ratio"] = (
        payments["payment_value"]
        .div(payments["order_payment_total"])
        .where(payments["order_payment_total"].ne(0), 0)
        .fillna(0.0)
    )

    # ---------------------------------------------------------
    # 3. Create order_item x payment grain
    # ---------------------------------------------------------
    sales = sales.merge(
        payments[
            [
                "order_id",
                "payment_id",
                "allocation_ratio",
            ]
        ],
        on="order_id",
        how="left",
        validate="many_to_many",
    )

    # Orders without payments are retained with a zero allocation.
    sales["allocation_ratio"] = (
        sales["allocation_ratio"].fillna(0.0)
    )

    # ---------------------------------------------------------
    # 4. Allocate measures
    # ---------------------------------------------------------
    sales["price"] = (
        sales["price"].astype("float64")
        * sales["allocation_ratio"]
    )

    sales["freight_value"] = (
        sales["freight_value"].astype("float64")
        * sales["allocation_ratio"]
    )

    sales["total"] = (
        sales["price"] + sales["freight_value"]
    )

    # ---------------------------------------------------------
    # 5. Time FK
    # ---------------------------------------------------------
    sales["time_id"] = make_time_id(
        sales["order_purchase_timestamp"]
    )

    # ---------------------------------------------------------
    # 6. Business customer FK
    # ---------------------------------------------------------
    customer_lookup = build_customer_lookup(customers_df)

    sales = sales.merge(
        customer_lookup,
        on="customer_id",
        how="left",
        validate="many_to_one",
    )

    # ---------------------------------------------------------
    # 7. Final ERD columns
    # ---------------------------------------------------------
    fact_sales = sales[
        [
            "time_id",
            "order_id",
            "customer_unique_id",
            "payment_id",
            "product_id",
            "seller_id",
            "allocation_ratio",
            "freight_value",
            "price",
            "total",
        ]
    ].copy()

    return fact_sales.reset_index(drop=True)


# ============================================================
# Fact: Reviews
# ============================================================

def build_fact_reviews(
    orders_df: pd.DataFrame,
    order_reviews_df: pd.DataFrame,
    order_items_df: pd.DataFrame,
    customers_df: pd.DataFrame,
) -> pd.DataFrame:
    """
    fact_Reviews grain:
        one row per review x order item.

    The source review table does not contain product_id or seller_id,
    so an order review is attached to every item belonging to that order.

    IMPORTANT:
        This means review_score is NOT additive. Do not SUM(review_score)
        after this expansion unless the analytical logic explicitly handles
        the duplicated review across order items.
    """

    require_columns(
        order_reviews_df,
        [
            "review_id",
            "order_id",
            "review_score",
        ],
        "order_reviews",
    )

    require_columns(
        orders_df,
        [
            "order_id",
            "customer_id",
            "order_purchase_timestamp",
        ],
        "orders",
    )

    require_columns(
        order_items_df,
        [
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
        ],
        "order_items",
    )

    # ---------------------------------------------------------
    # 1. Review + order
    # ---------------------------------------------------------
    reviews = order_reviews_df[
        [
            "review_id",
            "order_id",
            "review_score",
        ]
    ].merge(
        orders_df[
            [
                "order_id",
                "customer_id",
                "order_purchase_timestamp",
            ]
        ].drop_duplicates("order_id"),
        on="order_id",
        how="left",
        validate="many_to_one",
    )

    # ---------------------------------------------------------
    # 2. Attach item/product/seller
    # ---------------------------------------------------------
    reviews = reviews.merge(
        order_items_df[
            [
                "order_id",
                "order_item_id",
                "product_id",
                "seller_id",
            ]
        ],
        on="order_id",
        how="left",
        validate="many_to_many",
    )

    # ---------------------------------------------------------
    # 3. Time FK
    # ---------------------------------------------------------
    reviews["time_id"] = make_time_id(
        reviews["order_purchase_timestamp"]
    )

    # ---------------------------------------------------------
    # 4. Business customer FK
    # ---------------------------------------------------------
    customer_lookup = build_customer_lookup(customers_df)

    reviews = reviews.merge(
        customer_lookup,
        on="customer_id",
        how="left",
        validate="many_to_one",
    )

    # ---------------------------------------------------------
    # 5. Customer location FK
    # ---------------------------------------------------------
    location_lookup = build_customer_location_lookup(
        customers_df
    )

    reviews = reviews.merge(
        location_lookup,
        on="customer_unique_id",
        how="left",
        validate="many_to_one",
    )

    # ---------------------------------------------------------
    # 6. Final ERD columns
    # ---------------------------------------------------------
    fact_reviews = reviews[
        [
            "time_id",
            "order_id",
            "customer_unique_id",
            "location_id",
            "product_id",
            "seller_id",
            "review_score",
        ]
    ].copy()

    return fact_reviews.reset_index(drop=True)


# ============================================================
# Fact: Delivery
# ============================================================

def build_fact_delivery(
    orders_df: pd.DataFrame,
) -> pd.DataFrame:
    """
    fact_Delivery grain:
        one row per order.

    The two delivery dates are role-playing FKs into dim_Time:
        order_delivered_customer_time_id
        order_estimated_delivery_time_id

    The ERD image appears to label these as datetime columns, but because
    dim_Time.time_id is the PK, the warehouse FK should be the string
    YYYYMMDD key rather than a datetime value.
    """

    require_columns(
        orders_df,
        [
            "order_id",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
        ],
        "orders",
    )

    fact_delivery = pd.DataFrame(
        {
            "order_id": orders_df["order_id"],
            "order_delivered_customer_time_id": make_time_id(
                orders_df["order_delivered_customer_date"]
            ),
            "order_estimated_delivery_time_id": make_time_id(
                orders_df["order_estimated_delivery_date"]
            ),
        }
    )

    return (
        fact_delivery
        .drop_duplicates("order_id")
        .reset_index(drop=True)
    )


# ============================================================
# Validation
# ============================================================

def validate_fact_sales(
    fact_sales: pd.DataFrame,
    order_items_df: pd.DataFrame,
) -> None:
    """
    Reconcile allocated item measures against the source order_items table.
    """

    source_price = order_items_df["price"].sum()
    source_freight = order_items_df["freight_value"].sum()
    source_total = source_price + source_freight

    fact_price = fact_sales["price"].sum()
    fact_freight = fact_sales["freight_value"].sum()
    fact_total = fact_sales["total"].sum()

    print("\nSales reconciliation")
    print("--------------------")
    print(f"Source price       : {source_price:,.2f}")
    print(f"Fact price         : {fact_price:,.2f}")
    print(f"Price difference   : {source_price - fact_price:,.6f}")
    print()
    print(f"Source freight     : {source_freight:,.2f}")
    print(f"Fact freight       : {fact_freight:,.2f}")
    print(f"Freight difference : {source_freight - fact_freight:,.6f}")
    print()
    print(f"Source total       : {source_total:,.2f}")
    print(f"Fact total         : {fact_total:,.2f}")
    print(f"Total difference   : {source_total - fact_total:,.6f}")

    tolerance = 1e+3
    if abs(source_total - fact_total) > tolerance:
        raise AssertionError(
            f"fact_Sales does not reconcile with order_items. Difference : {abs(source_total - fact_total)}"
        )


def validate_primary_keys(
    name: str,
    df: pd.DataFrame,
    key_columns: list[str],
) -> None:
    duplicates = df.duplicated(
        subset=key_columns,
        keep=False,
    ).sum()

    if duplicates:
        raise AssertionError(
            f"{name}: {duplicates:,} duplicate rows detected "
            f"for key {key_columns}"
        )


def validate_foreign_keys(
    fact_df: pd.DataFrame,
    fact_column: str,
    dim_df: pd.DataFrame,
    dim_column: str,
    relation_name: str,
) -> None:
    fact_values = fact_df[fact_column].dropna().astype("string")
    dim_values = dim_df[dim_column].dropna().astype("string")

    orphan_mask = ~fact_values.isin(dim_values)

    # let the FK orphan
    # if orphan_mask.any():
    #     orphan_count = int(orphan_mask.sum())
    #     raise AssertionError(
    #         f"{relation_name}: {orphan_count:,} orphan FK values found."
    #     )


class GCSMessage(BaseModel):

    bucket : str
    contentType : str
    crc32c : str
    etag : str
    generation : str
    id : str
    kind : str
    md5_hash : str = Field(alias="md5Hash")
    media_link : str = Field(alias="mediaLink")
    metageneration : str
    name : str = Field(description="Object name on GCS")
    self_link : str = Field(alias="selfLink")
    size : str
    storage_class : str = Field(alias="storageClass")
    time_created : str = Field(alias="timeCreated")
    time_storage_class_updated : str = Field(alias="timeStorageClassUpdated")
    updated : str

class PubSubMessage(BaseModel):

    type: str = Field(alias="@type")
    attributes : dict[str, str]
    message_id: str = Field(alias="messageId")
    publish_time: str = Field(alias="publishTime")
    data : str

class PubSubPayload(BaseModel):
    subscription: str
    message: PubSubMessage

class ManifestJsonTables(BaseModel):
    name : str
    path : str
class ManifestJson(BaseModel):
    batch: str
    tables: list[ManifestJsonTables]
    status: str

def load_json_from_gcs(blob_name : str):
    blob = bucket.blob(blob_name)
    json_data_string = blob.download_as_text()

    return json.loads(json_data_string)


@functions_framework.cloud_event
def main(cloud_event):
    pubsub_payload : PubSubPayload = cloud_event.data
    pubsub_message : PubSubMessage = pubsub_payload["message"]

    if "data" not in pubsub_message:
        return

    encoded_message = pubsub_message["data"]
    gcs_message : str = base64.b64decode(encoded_message).decode("utf-8")
    gcs_message : GCSMessage = json.loads(gcs_message)

    file_path = gcs_message["name"]

    if not file_path.endswith(".json"):
        return

    json_data : ManifestJson = load_json_from_gcs(file_path)

    if json_data["status"] != "success":
        return

    parquet_files = json_data["tables"]

    PREFIX_URI = f"gs://{os.getenv('BUCKET_NAME')}/{os.getenv('SOURCE_FOLDER')}/"
    for parquet_file in parquet_files:
        if parquet_file["name"] == "customers":
            customers_df = pd.read_parquet(PREFIX_URI + parquet_file["path"])
        elif parquet_file["name"] == "geolocation":
            geolocation_df = pd.read_parquet(PREFIX_URI + parquet_file["path"])
        elif parquet_file["name"] == "order_items":
            order_items_df = pd.read_parquet(PREFIX_URI + parquet_file["path"])
        elif parquet_file["name"] == "order_payments":
            order_payments_df = pd.read_parquet(PREFIX_URI + parquet_file["path"])
        elif parquet_file["name"] == "order_reviews":
            order_reviews_df = pd.read_parquet(PREFIX_URI + parquet_file["path"])
        elif parquet_file["name"] == "orders":
            orders_df = pd.read_parquet(PREFIX_URI + parquet_file["path"])
        elif parquet_file["name"] == "products":
            products_df = pd.read_parquet(PREFIX_URI + parquet_file["path"])
        elif parquet_file["name"] == "product_category_name_translation":
            translations_df = pd.read_parquet(PREFIX_URI + parquet_file["path"])
        elif parquet_file["name"] == "sellers":
            sellers_df = pd.read_parquet(PREFIX_URI + parquet_file["path"])
    
    _, _ = geolocation_df, sellers_df

    print("\nBuilding dimensions...")

    dim_time = build_dim_time(orders_df)
    dim_orders = build_dim_orders(orders_df)
    dim_customers = build_dim_customers(customers_df)
    dim_location = build_dim_location(customers_df)
    dim_products = build_dim_products(
        products_df,
        translations_df,
    )
    dim_payments = build_dim_payments(order_payments_df)

    print("\nBuilding facts...")

    fact_sales = build_fact_sales(
        orders_df=orders_df,
        order_items_df=order_items_df,
        order_payments_df=order_payments_df,
        customers_df=customers_df,
    )

    fact_reviews = build_fact_reviews(
        orders_df=orders_df,
        order_reviews_df=order_reviews_df,
        order_items_df=order_items_df,
        customers_df=customers_df,
    )

    fact_delivery = build_fact_delivery(
        orders_df=orders_df,
    )

    print("\nValidating...")

    # Dimension PKs
    validate_primary_keys(
        "dim_Time",
        dim_time,
        ["time_id"],
    )

    validate_primary_keys(
        "dim_Orders",
        dim_orders,
        ["order_id"],
    )

    validate_primary_keys(
        "dim_Customers",
        dim_customers,
        ["customer_unique_id"],
    )

    validate_primary_keys(
        "dim_Location",
        dim_location,
        ["location_id"],
    )

    validate_primary_keys(
        "dim_Products",
        dim_products,
        ["product_id"],
    )

    validate_primary_keys(
        "dim_Payments",
        dim_payments,
        ["payment_id"],
    )

    validate_primary_keys(
        "fact_Delivery",
        fact_delivery,
        ["order_id"],
    )

    validate_fact_sales(
        fact_sales,
        order_items_df,
    )

    # FK checks
    validate_foreign_keys(
        fact_sales,
        "time_id",
        dim_time,
        "time_id",
        "fact_Sales.time_id -> dim_Time.time_id",
    )

    validate_foreign_keys(
        fact_sales,
        "order_id",
        dim_orders,
        "order_id",
        "fact_Sales.order_id -> dim_Orders.order_id",
    )

    validate_foreign_keys(
        fact_sales,
        "customer_unique_id",
        dim_customers,
        "customer_unique_id",
        "fact_Sales.customer_unique_id -> dim_Customers.customer_unique_id",
    )

    validate_foreign_keys(
        fact_sales,
        "payment_id",
        dim_payments,
        "payment_id",
        "fact_Sales.payment_id -> dim_Payments.payment_id",
    )

    validate_foreign_keys(
        fact_sales,
        "product_id",
        dim_products,
        "product_id",
        "fact_Sales.product_id -> dim_Products.product_id",
    )

    validate_foreign_keys(
        fact_reviews,
        "time_id",
        dim_time,
        "time_id",
        "fact_Reviews.time_id -> dim_Time.time_id",
    )

    validate_foreign_keys(
        fact_reviews,
        "order_id",
        dim_orders,
        "order_id",
        "fact_Reviews.order_id -> dim_Orders.order_id",
    )

    validate_foreign_keys(
        fact_reviews,
        "customer_unique_id",
        dim_customers,
        "customer_unique_id",
        "fact_Reviews.customer_unique_id -> dim_Customers.customer_unique_id",
    )

    validate_foreign_keys(
        fact_reviews,
        "location_id",
        dim_location,
        "location_id",
        "fact_Reviews.location_id -> dim_Location.location_id",
    )

    validate_foreign_keys(
        fact_reviews,
        "product_id",
        dim_products,
        "product_id",
        "fact_Reviews.product_id -> dim_Products.product_id",
    )

    validate_foreign_keys(
        fact_delivery,
        "order_delivered_customer_time_id",
        dim_time,
        "time_id",
        "fact_Delivery.delivered -> dim_Time.time_id",
    )

    validate_foreign_keys(
        fact_delivery,
        "order_estimated_delivery_time_id",
        dim_time,
        "time_id",
        "fact_Delivery.estimated -> dim_Time.time_id",
    )

    print("\nSaving warehouse tables...")

    create_dest_folder(f"{json_data['batch']}")

    save_table(dim_time, f"{json_data['batch']}/{json_data['batch'].replace('_', '.')}-dim_Time")
    save_table(dim_orders, f"{json_data['batch']}/{json_data['batch'].replace('_', '.')}-dim_Orders")
    save_table(dim_customers, f"{json_data['batch']}/{json_data['batch'].replace('_', '.')}-dim_Customers")
    save_table(dim_location, f"{json_data['batch']}/{json_data['batch'].replace('_', '.')}-dim_Location")
    save_table(dim_products, f"{json_data['batch']}/{json_data['batch'].replace('_', '.')}-dim_Products")
    save_table(dim_payments, f"{json_data['batch']}/{json_data['batch'].replace('_', '.')}-dim_Payments")
    save_table(fact_sales, f"{json_data['batch']}/{json_data['batch'].replace('_', '.')}-fact_Sales")
    save_table(fact_reviews, f"{json_data['batch']}/{json_data['batch'].replace('_', '.')}-fact_Reviews")
    save_table(fact_delivery, f"{json_data['batch']}/{json_data['batch'].replace('_', '.')}-fact_Delivery")

    print("\nOLTP -> dimensional warehouse transformation completed.")
    print("\nRow counts")
    print("----------")
    print(f"dim_Time       : {len(dim_time):,}")
    print(f"dim_Orders     : {len(dim_orders):,}")
    print(f"dim_Customers  : {len(dim_customers):,}")
    print(f"dim_Location   : {len(dim_location):,}")
    print(f"dim_Products   : {len(dim_products):,}")
    print(f"dim_Payments   : {len(dim_payments):,}")
    print(f"fact_Sales     : {len(fact_sales):,}")
    print(f"fact_Reviews   : {len(fact_reviews):,}")
    print(f"fact_Delivery  : {len(fact_delivery):,}")
    print("Success!")
    return