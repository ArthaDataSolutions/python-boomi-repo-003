# Sample_HTTP_To_FlatFile_Integration

## Purpose

This module implements a simple Prefect-based integration pipeline that:

1. Calls an HTTP endpoint to retrieve order data as JSON.
2. Normalizes the JSON payload into a flat tabular structure using pandas.
3. Writes the transformed data to a CSV file on disk.

It is designed as a generated Python equivalent of a Dell Boomi process and is structured as a small, testable ETL-style workflow.

## Data Flow

The module processes data in the following sequence:

1. **HTTP extraction**
   - The `get_orders_http` task sends an HTTP request to the configured endpoint.
   - It validates the response and parses the body as JSON.
   - It normalizes common API response shapes into a list of records.

2. **Transformation to tabular data**
   - The `map_orders_to_csv` task converts the list of JSON records into a pandas `DataFrame`.
   - Nested objects and arrays that remain after normalization are serialized to JSON strings so the CSV output remains stable.

3. **Flat-file output**
   - The `write_orders_csv` task ensures the output directory exists.
   - It writes the `DataFrame` to a CSV file and returns the resolved output path.

4. **Flow orchestration**
   - The `Sample_HTTP_To_FlatFile_Integration` Prefect flow coordinates the tasks and reads the output path override from an environment variable.

## Function Reference

| Name | Type | Description | Returns |
|---|---|---|---|
| `get_orders_http` | Prefect task | Retrieves JSON data from an HTTP endpoint and normalizes it into a list of records. | `list[dict[str, Any]]` |
| `map_orders_to_csv` | Prefect task | Converts order records into a flattened pandas `DataFrame` suitable for CSV export. | `pd.DataFrame` |
| `write_orders_csv` | Prefect task | Writes the transformed `DataFrame` to a CSV file on disk. | `str` |
| `Sample_HTTP_To_FlatFile_Integration` | Prefect flow | Orchestrates the full HTTP-to-flat-file integration process. | `None` |

## Configuration and Environment Variables

### Environment Variables

| Variable | Required | Default | Description |
|---|---|---|---|
| `ORDERS_OUTPUT_FILE_PATH` | No | `output/orders.csv` | Overrides the destination path for the generated CSV file. |

### In-Code Defaults

The following runtime defaults are defined directly in the task signatures:

- **Source URL:** `https://api.example.com/orders`
- **HTTP method:** `GET`
- **Accept header / content type:** `application/json`
- **HTTP timeout:** `30` seconds
- **Output file path:** `output/orders.csv` unless overridden by `ORDERS_OUTPUT_FILE_PATH`

## Payload Handling Rules

The HTTP extraction task supports several common JSON response formats:

- A top-level list:
  - Example: `[ {"id": 1}, {"id": 2} ]`
- A top-level object containing a list under one of these keys:
  - `orders`
  - `data`
  - `items`
  - `results`
- A single top-level object:
  - Example: `{ "id": 1, "status": "new" }`
  - This is treated as a single record.

Any other top-level JSON type results in a `ValueError`.

## Logging

The module configures logging at `INFO` level and emits log messages for:

- Flow start and completion
- HTTP request initiation
- Record counts retrieved from the API
- Empty input handling during transformation
- DataFrame shape after mapping
- Final CSV output path

## Error Behavior

- HTTP failures propagate via `requests.raise_for_status()`.
- Invalid JSON responses raise `ValueError` with the original decode error chained.
- Unsupported top-level JSON payload types raise `ValueError`.
- File-writing errors from pandas or the filesystem are not suppressed and will propagate to the caller.

## Usage Example

### Run the flow directly

```python
from sample_http_to_flatfile_integration import Sample_HTTP_To_FlatFile_Integration

Sample_HTTP_To_FlatFile_Integration()
```

### Override the output path at runtime

```bash
export ORDERS_OUTPUT_FILE_PATH="output/custom_orders.csv"
python sample_http_to_flatfile_integration.py
```

### Call individual tasks in Python

```python
orders = get_orders_http(
    url="https://api.example.com/orders",
    http_method="GET",
    content_type="application/json",
    timeout_seconds=30,
)

df = map_orders_to_csv(orders)
output_path = write_orders_csv(df, "output/orders.csv")
print(output_path)
```

## Dependencies

This module depends on:

- `pandas`
- `requests`
- `prefect`

## Notes

- The flow name intentionally matches the generated Boomi process name.
- The top-level flow function uses PascalCase to preserve source process naming.
- The output path is externally configurable, but callers should validate or constrain it in production environments if arbitrary file writes are a concern.
