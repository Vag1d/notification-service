from typing import Dict, Optional
from datetime import datetime
from app.models import JobState, Event


class JobStorage:
    def __init__(self):
        self._jobs: Dict[str, JobState] = {}

    def save_or_update(self, event: Event) -> JobState:
        """Сохранение или обновление состояния задания в зависимости от события"""
        job_id = event.job_id
        
        # Создать новое или обновить существующее задание
        if job_id not in self._jobs:
            job_state = JobState(
                job_id=job_id,
                product=event.product,
                status=event.payload.get('status', 'unknown'),
                progress=event.payload.get('progress', 0),
                updated_at=event.timestamp,
                payload=event.payload
            )
        else:
            job_state = self._jobs[job_id]
            job_state.status = event.payload.get('status', job_state.status)
            job_state.progress = event.payload.get('progress', job_state.progress)
            job_state.updated_at = event.timestamp
            job_state.payload = event.payload
        
        self._jobs[job_id] = job_state
        return job_state

    def get(self, job_id: str) -> Optional[JobState]:
        """Получение задачи по id"""
        return self._jobs.get(job_id)

    def delete(self, job_id: str):
        """Удаление задачи по id"""
        if job_id in self._jobs:
            del self._jobs[job_id]


job_storage = JobStorage()