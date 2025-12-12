# Example usage
import asyncio
import json
import logging
import os

import httpx
import pandas
from api.api import APIClient
from api.rate_limiter import RateLimiter, Task
import aiofiles

excluded_employee_ids = [
    "697",
    "525",
    "251",
    "226",
    "701",
    "526",
    "875",
    "163",
    "902",
    "705"

]


async def main():
    logging.basicConfig(level=logging.INFO)
    limiter = RateLimiter(max_requests=30, time_window=60)
    
    # Start the queue processor
    processor_task = asyncio.create_task(limiter.process_queue())
    
    # Configure HTTP client
    async with httpx.AsyncClient(base_url="https://api.peoplehr.net") as http_client:
        tasks:list[Task] = []
        # Create master API client
        api = APIClient(http_client, os.environ["API_KEY"])

        all_employees_task = await limiter.add_request(api.employees.employees_to_csv, "employees.csv")           
        emp_df = await limiter.get_result(all_employees_task.future)

        if emp_df is not None:
            logging.info(f"{len(emp_df)} employees retrieved")
            if isinstance(emp_df, pandas.DataFrame):
                for emp in emp_df.itertuples(index=False):
                    task = (await limiter.add_request(api.employees.get, emp[0]))
                    tasks.append(task)
        future_to_task = {t.future:t for t in tasks}
        pending = set(future_to_task.keys())
        # Wait for all requests to complete
        while pending:
            done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            
            for completed_future in done:
                result = await limiter.get_result(completed_future)
                original_task = future_to_task[completed_future]
                
                async with aiofiles.open(f"./employee_data/employee_detail_{original_task.args[0]}.json", mode="w") as f:
                    await f.write(json.dumps(result, indent=2))
                logging.info(f"{original_task} completed")
    
    # Cancel the processor task
    processor_task.cancel()
    try:
        await processor_task
    except asyncio.CancelledError:
        pass

    logging.info("All requests completed!")

async def remove_all_employee_access(exclusion_list: list[str]):
    limiter = RateLimiter(max_requests=30, time_window=60)
    
    # Start the queue processor
    processor_task = asyncio.create_task(limiter.process_queue())
    async with httpx.AsyncClient(base_url="https://api.peoplehr.net") as http_client:
        tasks:list[Task] = []
        api = APIClient(http_client, os.environ["API_KEY"])
        all_employees = await api.employees.get_all()
        for emp in all_employees["Result"]:
            employee_id = emp["EmployeeId"]["DisplayValue"]
            employee_first_name = emp["FirstName"]["DisplayValue"]
            employee_last_name = emp["LastName"]["DisplayValue"]
            if emp["EmployeeId"]["DisplayValue"] in exclusion_list:
                logging.info(f"Exclduing employee: employee_id={employee_id}, name={employee_first_name} {employee_last_name}")
            else:
                logging.info(f"Processing employee: employee_id={employee_id}, name={employee_first_name} {employee_last_name}")
                task = await limiter.add_request(remove_employee_email_address, api, employee_id)
                tasks.append(task)
        future_to_task = {t.future:t for t in tasks}
        pending = set(future_to_task.keys())
        # Wait for all requests to complete
        while pending:
            done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            
            for completed_future in done:
                _ = await limiter.get_result(completed_future)
                original_task = future_to_task[completed_future]
                logging.info(f"{original_task} completed")
    
    # Cancel the processor task
    processor_task.cancel()
    try:
        await processor_task
    except asyncio.CancelledError:
        pass

    logging.info("All requests completed!")

async def update_employee_email(employee_id: str, email_address: str):
    async with httpx.AsyncClient(base_url="https://api.peoplehr.net") as http_client:
        api = APIClient(http_client, os.environ["API_KEY"])
        data = {
            "Email": email_address,
            "ReasonForChange": "adding new user email (test)"
        }
        await api.employees.update(employee_id=employee_id, data=data)
    logging.info(f"updated employee_id {employee_id} with email address {email_address}")

async def remove_employee_email_address(api: APIClient, employee_id: str):
    data = {
        "Email": "",
        "ReasonForChange": "removing user access"
    }
    await api.employees.update(employee_id=employee_id, data=data)
    logging.info(f"removed employee email address for employee_id {employee_id}")

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(remove_all_employee_access(excluded_employee_ids))