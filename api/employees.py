# User resource client
from typing import Any

from api.base import APISubClient 
import pandas as pd


class EmployeeClient(APISubClient):

    async def get_all(self):
        body = {
            "IncludeLeavers": False
        }
        return await self._request("POST", "/", "GetAllEmployeeDetail", body)
    
    async def employees_to_csv(self, file_path:str) -> pd.DataFrame:
        response:dict[str, Any] = await self.get_all()
        employees: list[dict] = response["Result"]
        required_props = [
            "EmployeeId",
            "Title",
            "FirstName",
            "LastName",
            "EmailId"
        ]
        filtered_results = [{k:v["DisplayValue"] for k, v in emp.items() if k in required_props} for emp in employees]

        df = pd.DataFrame(filtered_results)
        df.to_csv(file_path, index=False)
        return df
        


    async def get(self, employee_id: str):
        """Get employee by ID."""
        return await self._request("POST", "/", "GetEmployeeDetailById", {"EmployeeId": employee_id})
    
    async def update(self, employee_id:str, data:dict):
        """update employee data by id"""
        body = data
        body["EmployeeId"] = employee_id
        return await self._request("POST", "/", "UpdateEmployeeDetail", body)