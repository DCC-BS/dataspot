import pytest
from unittest.mock import MagicMock, patch
import os
import requests

from src.ods_client import ODSClient


@pytest.fixture
def client():
    """Create an ODSClient instance for testing."""
    return ODSClient()


@pytest.fixture
def sample_dataset_response():
    """Sample response from the dataset API."""
    return {
        "dataset_id": "100349",
        "dataset_uid": "test-uid",
        "fields": [
            {
                "name": "id",
                "label": "ID",
                "type": "text",
                "semantic_type": "identifier"
            },
            {
                "name": "title",
                "label": "Title",
                "type": "text"
            },
            {
                "name": "parent_id",
                "label": "Parent ID",
                "type": "text",
                "semantic_type": "identifier"
            }
        ]
    }


@pytest.fixture
def sample_org_data_response():
    """Sample response from the organization data API."""
    return {
        "total_count": 3,
        "results": [
            {
                "id": "1",
                "title": "Organization A",
                "parent_id": None,
                "html": "https://example.com/org/1",
                "children_id": ["2", "3"]
            },
            {
                "id": "2",
                "title": "Organization B",
                "parent_id": "1",
                "html": "https://example.com/org/2",
                "children_id": []
            }
        ]
    }


def _mock_response(payload):
    mock_response = MagicMock()
    mock_response.json.return_value = payload
    return mock_response


def test_get_dataset_columns(client, sample_dataset_response):
    """Test retrieving dataset columns."""
    with patch.object(client, 'get_explore_dataset', return_value=sample_dataset_response) as mock_get:
        result = client.get_dataset_columns("100349")

        assert len(result) == 3
        assert result[0]["name"] == "id"
        assert result[0]["type"] == "identifier"  # Should convert text with identifier semantic_type
        assert result[1]["name"] == "title"
        assert result[1]["type"] == "text"

        mock_get.assert_called_once_with("100349")


def test_get_dataset_columns_missing_id(client):
    """Test error handling when dataset ID is missing."""
    with pytest.raises(SystemExit):
        client.get_dataset_columns(None)


def test_get_dataset_columns_api_error(client):
    """Test error handling for API errors."""
    with patch.object(client, 'get_explore_dataset', side_effect=requests.HTTPError("API Error")):
        with pytest.raises(requests.HTTPError):
            client.get_dataset_columns("100349")


def test_get_organization_data(client, sample_org_data_response):
    """Test retrieving organization data."""
    with patch.object(client, 'get_explore_records', return_value=sample_org_data_response) as mock_get:
        result = client._get_organization_data_batch(limit=50, offset=10)

        assert result == sample_org_data_response
        mock_get.assert_called_once_with(
            "100349",
            params={
                "select": "id,title,parent_id,html,children_id",
                "order_by": "id",
                "limit": 50,
                "offset": 10,
            },
        )


def test_get_organization_data_api_error(client):
    """Test error handling for API errors in get_organization_data."""
    with patch.object(client, 'get_explore_records', side_effect=requests.HTTPError("API Error")):
        with pytest.raises(requests.HTTPError):
            client._get_organization_data_batch()


def test_get_all_organization_data(client, sample_org_data_response):
    """Test retrieving all organization data with batching."""
    with patch.object(client, '_get_organization_data_batch') as mock_get_org:
        # First batch has data, second batch is empty (to end the loop)
        first_batch = sample_org_data_response
        empty_batch = {"results": [], "total_count": 3}

        mock_get_org.side_effect = [first_batch, empty_batch]

        # Execute the function
        result = client.get_all_organization_data(batch_size=2)

        # Verify the results
        assert len(result["results"]) == 2
        # The total_count comes from the last batch, which is the empty one in this case
        assert result["total_count"] == 3

        # Verify the API calls (two batches should have been requested)
        assert mock_get_org.call_count == 2
        assert mock_get_org.call_args_list[0][1]["limit"] == 2
        assert mock_get_org.call_args_list[0][1]["offset"] == 0
        assert mock_get_org.call_args_list[1][1]["limit"] == 2
        assert mock_get_org.call_args_list[1][1]["offset"] == 2


def test_get_all_organization_data_max_batches(client, sample_org_data_response):
    """Test limiting the number of batches in get_all_organization_data."""
    with patch.object(client, '_get_organization_data_batch') as mock_get_org:
        # Configure mock to always return data (but we'll limit to max_batches)
        mock_get_org.return_value = sample_org_data_response

        # Execute with max_batches=2
        result = client.get_all_organization_data(batch_size=10, max_batches=2)

        # Verify that only 2 batches were requested
        assert mock_get_org.call_count == 2
        assert len(result["results"]) == 4  # 2 items per batch * 2 batches


def test_get_all_organization_data_api_error(client):
    """Test error handling for API errors in get_all_organization_data."""
    with patch.object(client, '_get_organization_data_batch') as mock_get_org:
        mock_get_org.side_effect = requests.HTTPError("API Error")

        with pytest.raises(requests.HTTPError):
            client.get_all_organization_data()


def test_empty_response_handling(client):
    """Test handling of empty responses from the API."""
    with patch.object(client, 'get_explore_records', return_value={"results": []}):
        result = client._get_organization_data_batch()
        assert result == {"results": []}


def test_malformed_response_handling(client):
    """Test handling of malformed responses from the API."""
    with patch.object(client, 'get_explore_dataset', return_value={"dataset_id": "100349"}):
        result = client.get_dataset_columns("100349")
        assert result == []


def test_get_all_dataset_ids_excludes_restricted(client):
    """Test public dataset ID listing skips restricted datasets and sorts IDs."""
    first_page = _mock_response({
        "results": [
            {"dataset_id": "b", "is_restricted": False},
            {"dataset_id": "restricted", "is_restricted": True},
        ],
        "next": "https://example.test/next",
    })
    second_page = _mock_response({
        "results": [
            {"dataset_id": "a", "is_restricted": False},
        ],
        "next": None,
    })

    with patch.object(client, '_get_automation_base_url', return_value="https://example.test/api/automation/v1.0"):
        with patch.object(client, '_get', side_effect=[first_page, second_page]) as mock_get:
            with patch('src.ods_client.time.sleep'):
                result = client.get_all_dataset_ids(include_restricted=False)

    assert result == ["a", "b"]
    assert mock_get.call_count == 2
    assert mock_get.call_args_list[0].kwargs["url"].endswith("/datasets/?limit=100")
    assert mock_get.call_args_list[1].kwargs["url"] == "https://example.test/next"


def test_get_dataset_metadata(client):
    """Test resolving a dataset ID to metadata through the Automation API."""
    uid_response = _mock_response({"results": [{"uid": "da_123"}]})
    metadata_response = _mock_response({"metadata": {"default": {"title": {"value": "Title"}}}})

    with patch.object(client, '_get_automation_base_url', return_value="https://example.test/api/automation/v1.0"):
        with patch.object(client, '_get', side_effect=[uid_response, metadata_response]) as mock_get:
            result = client.get_dataset_metadata(dataset_id="100349")

    assert result == {"default": {"title": {"value": "Title"}}}
    assert mock_get.call_args_list[0].kwargs["params"] == {"dataset_id": "100349"}
    assert mock_get.call_args_list[1].kwargs["url"].endswith("/datasets/da_123")


def test_get_helper_sends_api_key_header(client):
    """Test that ODS GET requests send the API key header."""
    mock_response = MagicMock()
    with patch.dict(os.environ, {"ODS_API_KEY": "test-key"}, clear=False):
        with patch('src.ods_client.requests.get', return_value=mock_response) as mock_get:
            client._get("https://example.test/datasets/")

    mock_response.raise_for_status.assert_called_once()
    assert mock_get.call_args.kwargs["headers"]["Authorization"] == "apikey test-key"
