# Base class for all API resource clients
from typing import Optional
import httpx


class BaseAPIClient:
    def __init__(self, client: httpx.AsyncClient, api_key: str):
        self.client = client
        self.api_key = api_key
    
    async def _request(self, method: str, endpoint: str, action:str, body: Optional[dict] = None):
        """Internal method that adds API key to all requests."""
        if body is None:
            body = {}
        body["APIKey"] = self.api_key
        body["Action"] = action
        response = await self.client.request(method, endpoint, json=body)
        response.raise_for_status()
        results = response.json()
        is_error = results.get("isError", None)
        if is_error is None:
            raise ValueError("cannot find IsError property in response")
        if is_error:
            msg = results["Message"]
            raise Exception(f"error ocurred: {msg} for body: {body}")
        return results
    

class APISubClient(BaseAPIClient):
    def __init__(self, client: httpx.AsyncClient, sub_route:str, api_key: str):
        self.sub_route = sub_route
        client.base_url = f"{client.base_url}/{sub_route}"
        super().__init__(client, api_key)