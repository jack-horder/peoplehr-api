import asyncio
from collections import deque
from dataclasses import dataclass
import logging
from time import time
from typing import Any, Callable

@dataclass
class Task:
    func: Callable
    args: tuple[Any]
    kwargs: dict[str, Any]
    future: asyncio.Future

    async def run_task(self):
        return await self.func(*self.args, **self.kwargs)
    
    def __repr__(self) -> str:
        return f"<Task(func={self.func.__name__}, args={self.args}, kwargs={self.kwargs})>"


class RateLimiter:
    def __init__(self, max_requests=30, time_window=60):
        """
        Initialize rate limiter.
        
        Args:
            max_requests: Maximum number of requests allowed
            time_window: Time window in seconds (default 60 for per-minute)
        """
        self.max_requests = max_requests
        self.time_window = time_window
        self.queue:asyncio.Queue[Task] = asyncio.Queue()
        self.timestamps = deque()
        
    async def add_request(self, func: Callable, *args, **kwargs):
        """
        Add a request to the queue.
        
        Args:
            func: The async function to call
            *args: Positional arguments for the function
            **kwargs: Keyword arguments for the function
        """
        future = asyncio.Future()
        task = Task(func=func, args=args, kwargs=kwargs, future=future)
        await self.queue.put(task)
        return task
    
    async def get_result(self, future: asyncio.Future, default=None):
        """
        Safely get result from a future, returning default if it failed.
        
        Args:
            future: The future to get result from
            default: Value to return if future raised an exception
            
        Returns:
            The result or default value
        """
        try:
            return await future
        except Exception as e:
            logging.error(f"Task failed: {e}")
            return default
    
    async def process_queue(self):
        """Process items from queue while respecting rate limit."""
        while True:
            # Wait for item in queue
            task = await self.queue.get()
            
            # Wait if necessary to respect rate limit
            await self._wait_if_needed()
            
            # Record this request timestamp
            self.timestamps.append(time())
            
            # Execute the function
            try:
                result = await task.run_task()
                task.future.set_result(result)
                logging.info(f"task completed successfully: {task}")
            except Exception as e:
                task.future.set_exception(e)
                logging.error(f"Request failed: {e}")
            
            self.queue.task_done()
    
    async def _wait_if_needed(self):
        """Wait if we've hit the rate limit."""
        now = time()
        
        # Remove timestamps outside the time window
        while self.timestamps and now - self.timestamps[0] > self.time_window:
            self.timestamps.popleft()
        
        # If at limit, wait until oldest timestamp expires
        if len(self.timestamps) >= self.max_requests:
            sleep_time = self.time_window - (now - self.timestamps[0])
            if sleep_time > 0:
                await asyncio.sleep(sleep_time)
                # Clean up again after sleeping
                now = time()
                while self.timestamps and now - self.timestamps[0] > self.time_window:
                    self.timestamps.popleft()




