import importlib
import json
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest


MODULE_NAME = "sample_http_to_flatfile_integration"


@pytest.fixture
def module_under_test():
    """Import the target module under several likely names and return it."""
    candidate_names = [
        MODULE_NAME,
        "main",
        "app",
        "flow",
        "sample_http_to_flat_file_integration",
        "Sample_HTTP_To_FlatFile_Integration",
    ]

    last_error = None
    for name in candidate_names:
        try:
            if name in sys.modules:
                return importlib.reload(sys.modules[name])
            return importlib.import_module(name)
        except ModuleNotFoundError as exc:
            last_error = exc
            continue

    raise AssertionError(
        "Could not import the code under test. Expected module name like "
        f"'{MODULE_NAME}', 'main', or 'app'. Last error: {last_error}"
    )


@pytest.fixture
def sample_orders():
    """Provide representative order records for mapping and flow tests."""
    return [
        {"id": 1, "customer": "Alice", "total": 10.5},
        {"id": 2, "customer": "Bob", "total": 20.0},
    ]


def _unwrap_prefect_callable(obj):
    """Return the underlying Python function for a Prefect task/flow if wrapped."""
    return getattr(obj, "fn", obj)


def test_get_orders_http_returns_list_payload_as_is(module_under_test, sample_orders):
    """get_orders_http should return a JSON list payload unchanged."""
    func = _unwrap_prefect_callable(module_under_test.get_orders_http)

    mock_response = MagicMock()
    mock_response.json.return_value = sample_orders
    mock_response.raise_for_status.return_value = None

    with patch.object(module_under_test.requests, "request", return_value=mock_response) as mock_request:
        result = func()

    assert result == sample_orders
    mock_request.assert_called_once_with(
        method="GET",
        url="https://api.example.com/orders",
        headers={"Accept": "application/json"},
        timeout=30,
    )
    mock_response.raise_for_status.assert_called_once()
    mock_response.json.assert_called_once()


@pytest.mark.parametrize("container_key", ["orders", "data", "items", "results"])
def test_get_orders_http_extracts_list_from_supported_dict_keys(module_under_test, sample_orders, container_key):
    """get_orders_http should extract records from supported container keys in a dict payload."""
    func = _unwrap_prefect_callable(module_under_test.get_orders_http)

    mock_response = MagicMock()
    mock_response.json.return_value = {container_key: sample_orders, "meta": {"count": 2}}
    mock_response.raise_for_status.return_value = None

    with patch.object(module_under_test.requests, "request", return_value=mock_response):
        result = func(url="http://test.local/orders")

    assert result == sample_orders


def test_get_orders_http_wraps_single_dict_payload_in_list(module_under_test):
    """get_orders_http should treat a single JSON object as one order record."""
    func = _unwrap_prefect_callable(module_under_test.get_orders_http)
    payload = {"id": 99, "customer": "Solo", "total": 42}

    mock_response = MagicMock()
    mock_response.json.return_value = payload
    mock_response.raise_for_status.return_value = None

    with patch.object(module_under_test.requests, "request", return_value=mock_response):
        result = func()

    assert result == [payload]


@pytest.mark.parametrize("payload", ["not-a-json-object", 123, 12.5, True, None])
def test_get_orders_http_raises_value_error_for_unsupported_json_payload_type(module_under_test, payload):
    """get_orders_http should reject JSON payload types other than list or dict."""
    func = _unwrap_prefect_callable(module_under_test.get_orders_http)

    mock_response = MagicMock()
    mock_response.json.return_value = payload
    mock_response.raise_for_status.return_value = None

    with patch.object(module_under_test.requests, "request", return_value=mock_response):
        with pytest.raises(ValueError, match="Unsupported JSON payload type"):
            func()


def test_get_orders_http_raises_value_error_when_response_is_not_valid_json(module_under_test):
    """get_orders_http should convert JSON decoding failures into a ValueError."""
    func = _unwrap_prefect_callable(module_under_test.get_orders_http)

    mock_response = MagicMock()
    mock_response.json.side_effect = json.JSONDecodeError("bad json", "doc", 0)
    mock_response.raise_for_status.return_value = None

    with patch.object(module_under_test.requests, "request", return_value=mock_response):
        with pytest.raises(ValueError, match="Expected JSON response from HTTP endpoint"):
            func()


def test_get_orders_http_propagates_http_errors_from_raise_for_status(module_under_test):
    """get_orders_http should propagate HTTP errors raised by the response object."""
    func = _unwrap_prefect_callable(module_under_test.get_orders_http)

    mock_response = MagicMock()
    mock_response.raise_for_status.side_effect = module_under_test.requests.HTTPError("boom")

    with patch.object(module_under_test.requests, "request", return_value=mock_response):
        with pytest.raises(module_under_test.requests.HTTPError):
            func()


def test_get_orders_http_uses_custom_request_parameters(module_under_test, sample_orders):
    """get_orders_http should pass custom URL, method, content type, and timeout to requests."""
    func = _unwrap_prefect_callable(module_under_test.get_orders_http)

    mock_response = MagicMock()
    mock_response.json.return_value = sample_orders
    mock_response.raise_for_status.return_value = None

    with patch.object(module_under_test.requests, "request", return_value=mock_response) as mock_request:
        result = func(
            url="https://custom.example.com/api/orders",
            http_method="POST",
            content_type="application/vnd.api+json",
            timeout_seconds=5,
        )

    assert result == sample_orders
    mock_request.assert_called_once_with(
        method="POST",
        url="https://custom.example.com/api/orders",
        headers={"Accept": "application/vnd.api+json"},
        timeout=5,
    )


def test_map_orders_to_csv_returns_empty_dataframe_for_empty_input(module_under_test):
    """map_orders_to_csv should return an empty DataFrame when no records are provided."""
    func = _unwrap_prefect_callable(module_under_test.map_orders_to_csv)

    result = func([])

    assert isinstance(result, pd.DataFrame)
    assert result.empty
    assert list(result.columns) == []


def test_map_orders_to_csv_normalizes_flat_records_into_dataframe(module_under_test, sample_orders):
    """map_orders_to_csv should convert flat JSON records into a tabular DataFrame."""
    func = _unwrap_prefect_callable(module_under_test.map_orders_to_csv)

    result = func(sample_orders)

    assert isinstance(result, pd.DataFrame)
    assert len(result) == 2
    assert set(["id", "customer", "total"]).issubset(result.columns)
    assert result.iloc[0]["customer"] == "Alice"
    assert result.iloc[1]["total"] == 20.0


def test_map_orders_to_csv_flattens_nested_values_to_json_strings(module_under_test):
    """map_orders_to_csv should stringify nested dict and list values for stable CSV output."""
    func = _unwrap_prefect_callable(module_under_test.map_orders_to_csv)
    records = [
        {
            "id": 1,
            "tags": ["new", "priority"],
            "details": {"source": "web", "gift": False},
            "customer": {"name": "Alice", "tier": "gold"},
        }
    ]

    result = func(records)

    assert len(result) == 1
    assert result.iloc[0]["tags"] == json.dumps(["new", "priority"], ensure_ascii=False)
    assert result.iloc[0]["details.source"] == "web"
    assert result.iloc[0]["details.gift"] is False
    assert result.iloc[0]["customer.name"] == "Alice"
    assert result.iloc[0]["customer.tier"] == "gold"


def test_write_orders_csv_creates_parent_directory_writes_csv_and_returns_resolved_path(module_under_test, tmp_path):
    """write_orders_csv should create directories, write the CSV, and return the absolute output path."""
    func = _unwrap_prefect_callable(module_under_test.write_orders_csv)
    df = pd.DataFrame([{"id": 1, "customer": "Alice"}])
    output_file = tmp_path / "nested" / "orders.csv"

    result = func(df, str(output_file))

    assert Path(result).is_absolute()
    assert Path(result) == output_file.resolve()
    assert output_file.exists()
    written = pd.read_csv(output_file)
    assert written.to_dict(orient="records") == [{"id": 1, "customer": "Alice"}]


def test_write_orders_csv_writes_empty_dataframe_without_error(module_under_test, tmp_path):
    """write_orders_csv should handle an empty DataFrame and still create a CSV file."""
    func = _unwrap_prefect_callable(module_under_test.write_orders_csv)
    df = pd.DataFrame()
    output_file = tmp_path / "empty.csv"

    result = func(df, str(output_file))

    assert Path(result) == output_file.resolve()
    assert output_file.exists()
    assert output_file.read_text().strip() == ""


def test_sample_http_to_flatfile_integration_executes_tasks_with_default_output_path(module_under_test, sample_orders):
    """The flow should call each task in order and use the default output path when env var is absent."""
    flow_func = _unwrap_prefect_callable(module_under_test.Sample_HTTP_To_FlatFile_Integration)
    df = pd.DataFrame(sample_orders)

    with patch.object(module_under_test, "get_orders_http", return_value=sample_orders) as mock_get_orders, \
         patch.object(module_under_test, "map_orders_to_csv", return_value=df) as mock_map_orders, \
         patch.object(module_under_test, "write_orders_csv", return_value="/abs/output/orders.csv") as mock_write_orders, \
         patch.object(module_under_test.os, "getenv", return_value="output/orders.csv") as mock_getenv:
        result = flow_func()

    assert result is None
    mock_get_orders.assert_called_once_with()
    mock_map_orders.assert_called_once_with(sample_orders)
    mock_getenv.assert_called_once_with("ORDERS_OUTPUT_FILE_PATH", "output/orders.csv")
    mock_write_orders.assert_called_once_with(df, "output/orders.csv")


def test_sample_http_to_flatfile_integration_uses_environment_override_for_output_path(module_under_test, sample_orders):
    """The flow should honor the ORDERS_OUTPUT_FILE_PATH environment override."""
    flow_func = _unwrap_prefect_callable(module_under_test.Sample_HTTP_To_FlatFile_Integration)
    df = pd.DataFrame(sample_orders)
    custom_path = "/tmp/custom/orders.csv"

    with patch.object(module_under_test, "get_orders_http", return_value=sample_orders), \
         patch.object(module_under_test, "map_orders_to_csv", return_value=df), \
         patch.object(module_under_test, "write_orders_csv", return_value=custom_path) as mock_write_orders, \
         patch.object(module_under_test.os, "getenv", return_value=custom_path):
        flow_func()

    mock_write_orders.assert_called_once_with(df, custom_path)


def test_sample_http_to_flatfile_integration_propagates_error_from_get_orders_http(module_under_test):
    """The flow should propagate failures from the HTTP retrieval task and stop execution."""
    flow_func = _unwrap_prefect_callable(module_under_test.Sample_HTTP_To_FlatFile_Integration)

    with patch.object(module_under_test, "get_orders_http", side_effect=ValueError("fetch failed")) as mock_get_orders, \
         patch.object(module_under_test, "map_orders_to_csv") as mock_map_orders, \
         patch.object(module_under_test, "write_orders_csv") as mock_write_orders:
        with pytest.raises(ValueError, match="fetch failed"):
            flow_func()

    mock_get_orders.assert_called_once_with()
    mock_map_orders.assert_not_called()
    mock_write_orders.assert_not_called()


def test_sample_http_to_flatfile_integration_propagates_error_from_map_orders_to_csv(module_under_test, sample_orders):
    """The flow should propagate mapping failures and not attempt to write output."""
    flow_func = _unwrap_prefect_callable(module_under_test.Sample_HTTP_To_FlatFile_Integration)

    with patch.object(module_under_test, "get_orders_http", return_value=sample_orders), \
         patch.object(module_under_test, "map_orders_to_csv", side_effect=RuntimeError("mapping failed")) as mock_map_orders, \
         patch.object(module_under_test, "write_orders_csv") as mock_write_orders:
        with pytest.raises(RuntimeError, match="mapping failed"):
            flow_func()

    mock_map_orders.assert_called_once_with(sample_orders)
    mock_write_orders.assert_not_called()


def test_sample_http_to_flatfile_integration_propagates_error_from_write_orders_csv(module_under_test, sample_orders):
    """The flow should propagate write failures after successful retrieval and mapping."""
    flow_func = _unwrap_prefect_callable(module_under_test.Sample_HTTP_To_FlatFile_Integration)
    df = pd.DataFrame(sample_orders)

    with patch.object(module_under_test, "get_orders_http", return_value=sample_orders), \
         patch.object(module_under_test, "map_orders_to_csv", return_value=df), \
         patch.object(module_under_test, "write_orders_csv", side_effect=OSError("disk full")) as mock_write_orders, \
         patch.object(module_under_test.os, "getenv", return_value="output/orders.csv"):
        with pytest.raises(OSError, match="disk full"):
            flow_func()

    mock_write_orders.assert_called_once_with(df, "output/orders.csv")
