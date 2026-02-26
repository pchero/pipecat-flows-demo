import asyncio
from typing import Dict
from loguru import logger


class TaskManager:
    def __init__(self):
        self._tasks: Dict[str, object] = {}
        self._lock = asyncio.Lock()

    async def add(self, id: str, task):
        async with self._lock:
            self._tasks[id] = task

    async def remove(self, id: str):
        async with self._lock:
            return self._tasks.pop(id, None)

    async def stop(self, id: str):
        # Pop task and release lock BEFORE awaiting cancel, because
        # task.cancel() triggers pipeline finally → task_manager.remove()
        # which also acquires the lock (asyncio.Lock is not reentrant).
        async with self._lock:
            task = self._tasks.pop(id, None)
        if not task:
            return False
        logger.info(f"Stopping pipeline task id='{id}'")
        try:
            await task.cancel()
            return True
        except Exception as e:
            logger.error(f"Error stopping pipeline task id='{id}': {e}")
            return False


task_manager = TaskManager()
