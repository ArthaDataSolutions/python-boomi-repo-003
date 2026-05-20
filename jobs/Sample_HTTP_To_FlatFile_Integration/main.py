"""
Sample_HTTP_To_FlatFile_Integration.

Generated from Dell Boomi process: Sample_HTTP_To_FlatFile_Integration.

This module defines a Prefect-based integration pipeline that reads JSON data
from an HTTP endpoint, normalizes the payload into a tabular structure, and
writes the result to a flat-file CSV on disk.

The flow is composed of three primary tasks:

1. ``get_orders_http`` retrieves order data from an HTTP API.
2. ``map_orders_to_csv`` converts JSON records into a pandas ``DataFrame``.
3. ``write_orders_csv`` persists the tabular data as a CSV file.

The top-level Prefect flow, ``Sample_HTTP_To_FlatFile_Integration``, orchestrates
these tasks and supports runtime output path configuration through the
``ORDERS_OUTPUT_FILE_PATH`` environment variable.
"""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import Any

import pandas as pd
import requests
from prefect import flow, task

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


@task(name="Get_Orders_HTTP")
def get_orders_http(
    url: str = "https://api.example.com/orders",
    http_method: str = "GET",
    content_type: str = "application/json",
    timeout_seconds: int = 30,
) -> list[dict[str, Any]]:
    """Retrieve order records from an HTTP endpoint and normalize the JSON payload.

    This task issues an HTTP request to the provided endpoint, validates that the
    response body is JSON, and extracts a list of order-like records from common
    API response shapes.

    Supported payload patterns include:

    - A top-level JSON list of records.
    - A top-level JSON object containing a list under one of the keys
      ``orders``, ``data``, ``items``, or ``results``.
    - A single top-level JSON object, which is treated as one record when no
      list container key is present.

    Args:
        url: The HTTP endpoint from which to retrieve order data.
        http_method: The HTTP method to use for the request, such as ``GET``.
        content_type: The expected content type used to populate the ``Accept``
            request header.
        timeout_seconds: The request timeout, in seconds.

    Returns:
        A list of dictionaries representing order records.

    Raises:
        requests.HTTPError: If the HTTP response status indicates failure.
        requests.RequestException: If the request fails for a network-related
            reason.
        ValueError: If the response body is not valid JSON or if the decoded
            JSON payload is of an unsupported type.
    """
    headers = {"Accept": content_type}

    logger.info("Requesting orders from HTTP endpoint: %s", url)
    response = requests.request(
        method=http_method,
        url=url,
        headers=headers,
        timeout=timeout_seconds,
    )
    response.raise_for_status()

    try:
        response_payload = response.json()
    except json.JSONDecodeError as exc:
        logger.exception("HTTP response was not valid JSON")
        raise ValueError("Expected JSON response from HTTP endpoint") from exc

    # Normalize common API response patterns:
    # - list of records
    # - dict containing a list under 'orders', 'data', 'items', or 'results'
    if isinstance(response_payload, list):
        orders = response_payload
    elif isinstance(response_payload, dict):
        for candidate_key in ("orders", "data", "items", "results"):
            candidate_value = response_payload.get(candidate_key)
            if isinstance(candidate_value, list):
                orders = candidate_value
                break
        else:
            # Treat a single JSON object as one record if no list container exists
            orders = [response_payload]
    else:
        raise ValueError(f"Unsupported JSON payload type: {type(response_payload).__name__}")

    logger.info("Retrieved %d order record(s)", len(orders))
    return orders


@task(name="Map_Orders_To_CSV")
def map_orders_to_csv(order_records: list[dict[str, Any]]) -> pd.DataFrame:
    """Convert JSON order records into a flat tabular structure for CSV output.

    This task uses ``pandas.json_normalize`` to flatten nested JSON fields into
    columns. Any remaining nested dictionaries or lists are serialized to JSON
    strings so that the resulting ``DataFrame`` can be written to CSV with a
    stable, text-based representation.

    Args:
        order_records: A list of dictionaries representing order records
            retrieved from the source API.

    Returns:
        A pandas ``DataFrame`` containing the normalized order data. If no input
        records are provided, an empty ``DataFrame`` is returned.
    """
    if not order_records:
        logger.info("No order records received; returning empty DataFrame")
        return pd.DataFrame()

    orders_dataframe = pd.json_normalize(order_records)

    # Flatten nested structures that may still exist after normalization so CSV output is stable.
    for column_name in orders_dataframe.columns:
        orders_dataframe[column_name] = orders_dataframe[column_name].apply(
            lambda value: json.dumps(value, ensure_ascii=False)
            if isinstance(value, (dict, list))
            else value
        )

    logger.info(
        "Mapped JSON payload to tabular structure with %d row(s) and %d column(s)",
        len(orders_dataframe),
        len(orders_dataframe.columns),
    )
    return orders_dataframe


@task(name="Write_Orders_CSV")
def write_orders_csv(
    orders_dataframe: pd.DataFrame,
    output_file_path: str = "output/orders.csv",
) -> str:
    """Write the normalized order data to a CSV file on disk.

    This task ensures that the destination directory exists before writing the
    provided ``DataFrame`` to the specified CSV path.

    Args:
        orders_dataframe: The pandas ``DataFrame`` containing order data to
            persist.
        output_file_path: The filesystem path where the CSV file should be
            written.

    Returns:
        The absolute path to the written CSV file as a string.
    """
    output_path = Path(output_file_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    orders_dataframe.to_csv(output_path, index=False)
    logger.info("Wrote CSV output to %s", output_path.resolve())

    return str(output_path.resolve())


@flow(name="Sample_HTTP_To_FlatFile_Integration")
def Sample_HTTP_To_FlatFile_Integration() -> None:
    """Run the end-to-end HTTP-to-CSV integration flow.

    This Prefect flow orchestrates the full integration process by retrieving
    order data from an HTTP endpoint, transforming the JSON payload into a flat
    tabular structure, and writing the resulting CSV file to disk.

    The output file location can be overridden at runtime using the
    ``ORDERS_OUTPUT_FILE_PATH`` environment variable. If the variable is not
    set, the default output path ``output/orders.csv`` is used.

    Returns:
        None.
    """
    # Boomi shape: Start
    logger.info("Starting process: Sample_HTTP_To_FlatFile_Integration")

    orders = get_orders_http()

    orders_dataframe = map_orders_to_csv(orders)

    # Allow runtime override via environment variable without changing code.
    output_file_path = os.getenv("ORDERS_OUTPUT_FILE_PATH", "output/orders.csv")
    write_orders_csv(orders_dataframe, output_file_path)

    logger.info("Process completed successfully")


if __name__ == "__main__":
    Sample_HTTP_To_FlatFile_Integration()