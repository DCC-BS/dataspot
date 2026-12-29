import logging
import os
import ssl
import time
from typing import Any, Dict, List, Optional

import requests
import urllib3
from dotenv import load_dotenv

from src.common.retry import retry


http_errors_to_handle = (
    ConnectionResetError,
    urllib3.exceptions.MaxRetryError,
    requests.exceptions.ProxyError,
    requests.exceptions.HTTPError,
    ssl.SSLCertVerificationError,
)


class ODSClient:
    """Client for interacting with the ODS API."""

    def __init__(self):
        """
        Initialize the ODS client.

        """
        load_dotenv()
        self.explore_api_version = 'v2.1'

    def _get_headers(self) -> Dict[str, str]:
        api_key = os.getenv('ODS_API_KEY')
        if not api_key:
            raise ValueError("ODS_API_KEY is not set")
        return {'Authorization': f'apikey {api_key}'}

    def _get_automation_base_url(self) -> str:
        ods_domain = os.getenv('ODS_DOMAIN')
        ods_api_type = os.getenv('ODS_API_TYPE')
        if not ods_domain:
            raise ValueError("ODS_DOMAIN is not set")
        if not ods_api_type:
            raise ValueError("ODS_API_TYPE is not set")
        return "https://" + f"{ods_domain}/api/{ods_api_type}".replace("//", "/")

    @retry(http_errors_to_handle, tries=6, delay=5, backoff=1)
    def _get(self, url: str, params: Optional[Dict[str, Any]] = None):
        response = requests.get(url=url, headers=self._get_headers(), params=params)
        response.raise_for_status()
        return response

    def get_dataset_columns(self, dataset_id: str) -> list:
        """
        Get the list of columns/fields for a dataset. Also strips leading and trailing white spaces from label and name.
        
        Args:
            dataset_id (str, optional): The dataset ID. Defaults to None.
            
        Returns:
            list: List of column configurations for the dataset
            
        Raises:
            SystemExit: If neither nor both dataset_id and dataset_uid are provided
            HTTPError: If the API request fails
        """
        if not dataset_id:
            exit("Error: dataset_id has to be specified.")
        
        # Use the Explore API v2.1 to get dataset information
        dataset_info = self.get_explore_dataset(dataset_id)
        fields = dataset_info.get('fields', [])

        column_info = []
        for field in fields:
            column_data = {
                'label': field.get('label').strip() if field.get('label') else None,
                'name': field.get('name').strip() if field.get('name') else None,
                'type': field.get('type').strip() if field.get('type') else None,
                'description': None if field.get('description') == '' else field.get('description').strip() if field.get('description') else field.get('description'),
            }
            if field.get('type') == 'text' and 'semantic_type' in field and field.get('semantic_type') == 'identifier':
                column_data['type'] = 'identifier'

            column_info.append(column_data)

        return column_info

    def get_explore_dataset(self, dataset_id: str) -> Dict[str, Any]:
        """
        Get Explore API catalog metadata for a dataset.

        Args:
            dataset_id (str): The dataset ID.

        Returns:
            dict: Explore API dataset payload
        """
        response = self._get(
            url=f"https://data.bs.ch/api/explore/{self.explore_api_version}/catalog/datasets/{dataset_id}"
        )
        return response.json()

    def get_explore_records(self, dataset_id: str, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """
        Get one page of Explore API records for a dataset.

        Args:
            dataset_id (str): The dataset ID.
            params (dict, optional): Query parameters such as where, order_by, limit, and offset.

        Returns:
            dict: Explore API records payload
        """
        response = self._get(
            url=f"https://data.bs.ch/api/explore/{self.explore_api_version}/catalog/datasets/{dataset_id}/records",
            params=params,
        )
        return response.json()

    def _get_organization_data_batch(self, limit: int = 100, offset: int = 0) -> dict:
        """
        Get organization data from a specific dataset using the Explore API.
        
        Args:
            limit (int): Maximum number of records to return. Defaults to 100.
            offset (int): Offset to start from. Defaults to 0.
            
        Returns:
            dict: JSON response containing organization data
            
        Raises:
            HTTPError: If the API request fails
        """
        params = {
            "select": "id,title,parent_id,html,children_id",
            "order_by": "id",
            "limit": limit,
            "offset": offset
        }
        
        return self.get_explore_records("100349", params=params)

    def get_all_organization_data(self, batch_size: int = 100, max_batches: int = None) -> dict:
        """
        Get all organization data from the Staatskalender dataset by retrieving multiple batches.
        
        Args:
            batch_size (int): Number of records to retrieve in each batch. Defaults to 100.
            max_batches (int, optional): Maximum number of batches to retrieve. 
                                        If None, retrieves all available data.
            
        Returns:
            dict: Combined JSON response containing all organization data with a 'results' list
            
        Raises:
            HTTPError: If any API request fails
        """
        logging.info("Fetching all organization data from ODS API...")
        all_organizations: Dict[str, Any] = {"results": []}
        batch_count = 0
        total_retrieved = 0
        
        while True:
            # Get the next batch of organization data
            offset = batch_count * batch_size
            batch_data = self._get_organization_data_batch(limit=batch_size, offset=offset)
            
            # Check if we received any results
            batch_results = batch_data.get('results', [])
            num_results = len(batch_results)
            
            if num_results == 0:
                # No more results, break out of the loop
                break
            
            # Add the batch results to our collected data
            all_organizations['results'].extend(batch_results)
            total_retrieved += num_results
            
            logging.info(f"Retrieved batch {batch_count + 1} with {num_results} organizations (total: {total_retrieved})")
            
            # Check if we've reached our batch limit
            batch_count += 1
            if max_batches is not None and batch_count >= max_batches:
                logging.info(f"Reached the maximum number of batches ({max_batches})")
                break
        
        # Set the total count in the combined data
        all_organizations['total_count'] = batch_data.get('total_count', total_retrieved)
        logging.info(f"Total organizations retrieved: {total_retrieved} (out of {all_organizations['total_count']})")
        
        return all_organizations

    def get_all_dataset_ids(
        self,
        include_restricted: bool = True,
        max_datasets: int = None,
        cooldown: float = 1.0,
    ) -> List[str]:
        """
        Retrieve all ODS dataset ids.

        Args:
            include_restricted (bool): Whether restricted datasets should be included.
                Defaults to True.
            max_datasets (int, optional): Maximum number of dataset IDs to return.
            cooldown (float): Sleep time in seconds between paginated requests. Defaults to 1.0.

        Returns:
            List[str]: Sorted dataset IDs.
        """
        base_url = self._get_automation_base_url()
        batch_size = 100
        response = self._get(url=f"{base_url}/datasets/?limit={batch_size}")

        all_ids: List[str] = []

        while True:
            results = response.json().get('results', {})
            if include_restricted:
                all_ids += [item['dataset_id'] for item in results]
            else:
                all_ids += [item['dataset_id'] for item in results if not item['is_restricted']]

            if max_datasets is not None and len(all_ids) >= max_datasets:
                all_ids = all_ids[:max_datasets]
                break

            next_request_url = response.json().get('next', None)
            if not next_request_url:
                break

            time.sleep(cooldown)
            response = self._get(url=next_request_url)

        all_ids.sort()
        logging.info(f"Retrieved {len(all_ids)} ODS dataset ids")
        return all_ids

    def get_dataset_metadata(self, dataset_id: str = None, dataset_uid: str = None) -> Dict[str, Any]:
        """
        Retrieve Automation API metadata for a dataset.

        Args:
            dataset_id (str, optional): Dataset ID. Resolved to a UID when provided.
            dataset_uid (str, optional): Dataset UID.

        Returns:
            dict: Automation API metadata dictionary.
        """
        if dataset_id is not None and dataset_uid is not None:
            exit(f"Error: dataset_id ({dataset_id}) and dataset_uid ({dataset_uid}) can't both be specified.")
        if dataset_id is None and dataset_uid is None:
            exit("Error: dataset_id or dataset_uid have to be specified.")
        if dataset_id is not None:
            dataset_uid = self._get_uid_by_id(dataset_id)

        response = self._get(url=f"{self._get_automation_base_url()}/datasets/{dataset_uid}")
        return response.json()['metadata']

    def _get_uid_by_id(self, dataset_id: str) -> str:
        response = self._get(
            url=f"{self._get_automation_base_url()}/datasets/",
            params={'dataset_id': dataset_id},
        )
        return response.json()['results'][0]['uid']

    def get_all_dataset_ids_with_restricted_flag(self, max_datasets: int = None, cooldown: float = 1.0) -> List[Dict[str, Any]]:
        """
        Retrieve all ODS dataset ids together with their is_restricted and is_published flags,
        regardless of restriction status.

        This mirrors the pagination logic of the previous get_all_dataset_ids() helper, but keeps the
        is_restricted and is_published flags per dataset instead of discarding them, since callers
        need to distinguish restricted from unrestricted datasets and skip unpublished ones that
        are absent from the Explore API. Requires an API key with permission to see restricted
        datasets.

        Args:
            max_datasets (int, optional): Maximum number of dataset entries to return. If None, all
                datasets are returned.
            cooldown (float): Sleep time in seconds between requests to avoid overloading the server.
                Defaults to 1.0.

        Returns:
            List[Dict[str, Any]]: A list of
                {'dataset_id': str, 'is_restricted': bool, 'is_published': bool} dicts, one per
                ODS dataset.

        Raises:
            HTTPError: If any API request fails
        """
        base_url = self._get_automation_base_url()

        batch_size = 100
        r = self._get(url=f"{base_url}/datasets/?limit={batch_size}")

        all_datasets: List[Dict[str, Any]] = []

        while True:
            all_datasets += [
                {
                    'dataset_id': item['dataset_id'],
                    'is_restricted': item['is_restricted'],
                    'is_published': item['is_published'],
                }
                for item in r.json().get('results', {})
            ]

            # Check if we have reached the maximum number of datasets
            if max_datasets is not None and len(all_datasets) >= max_datasets:
                all_datasets = all_datasets[:max_datasets]
                break

            next_request_url = r.json().get('next', None)

            if not next_request_url:
                break

            # Add cooldown between requests
            time.sleep(cooldown)

            r = self._get(url=next_request_url)

        all_datasets.sort(key=lambda d: d['dataset_id'])

        logging.info(f"Retrieved {len(all_datasets)} ODS dataset ids (with restricted flag)")
        return all_datasets
