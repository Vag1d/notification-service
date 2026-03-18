from fastapi import HTTPException
from app.models import Event, EventType, JobState
from app.storage import job_storage
from app.websocket_manager import ws_manager
import logging

logger = logging.getLogger(__name__)


class EventHandler:
    async def handle_event(self, event: Event) -> JobState:
        """Обработать входящее событие"""
        logger.info(f"Обработка события: {event.type} для задачи {event.job_id}")
        
        # Проверка события
        self._validate_event(event)
        
        # Сохранение
        job_state = job_storage.save_or_update(event)
        
        # Прередача для подпичсиков
        await ws_manager.broadcast_to_job(event.job_id, job_state)
        
        return job_state

    def _validate_event(self, event: Event):
        """Проверка события"""
        if event.type == EventType.STARTED:
            # Проверка, существует ли уже данное задание
            existing = job_storage.get(event.job_id)
            if existing:
                logger.warning(f"Задача {event.job_id} уже существует, обновление")
        
        elif event.type == EventType.PROGRESS:
            existing = job_storage.get(event.job_id)
            if not existing:
                raise HTTPException(
                    status_code=404,
                    detail=f"Задача {event.job_id} не найдено"
                )
            
            # Валидация progress
            progress = event.payload.get('progress')
            if progress is not None and (progress < 0 or progress > 100):
                raise HTTPException(
                    status_code=400,
                    detail="Прогресс должен находиться в диапазоне от 0 до 100"
                )
        
        elif event.type == EventType.FINISHED:
            existing = job_storage.get(event.job_id)
            if not existing:
                raise HTTPException(
                    status_code=404,
                    detail=f"Задача {event.job_id} не найдена"
                )


event_handler = EventHandler()