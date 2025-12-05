# Master API client with all sub-clients
import httpx

from api.employees import EmployeeClient


class APIClient:
    def __init__(self, client: httpx.AsyncClient, api_key: str):
        """
        Initialize API client with all resource clients.
        
        Args:
            client: httpx AsyncClient instance
            api_key: API key for authentication
        """
        self.employees = EmployeeClient(client, "employee", api_key)