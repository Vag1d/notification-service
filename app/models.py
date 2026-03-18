from pydantic import BaseModel, Field, field_validator
from datetime import datetime
from typing import Optional, Any, Dict
from enum import Enum


class EventType(str, Enum):
    STARTED = "job.started"
    PROGRESS = "job.progress"
    FINISHED = "job.finished"


class JobStatus(str, Enum):
    STARTED = "started"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"


class EventPayload(BaseModel):
    status: str
    progress: Optional[int] = Field(None, ge=0, le=100)
    download_url: Optional[str] = None


class Event(BaseModel):
    type: EventType
    product: str
    job_id: str
    timestamp: datetime
    payload: Dict[str, Any]

    @field_validator('payload')
    @classmethod
    def validate_payload(cls, v, info):
        event_type = info.data.get('type')
        
        if event_type == EventType.PROGRESS:
            if 'progress' not in v:
                raise ValueError('Поле progress обязательно для событий job.progress')
            if not isinstance(v.get('progress'), (int, float)):
                raise ValueError('Прогресс должен быть числом')
            if v.get('progress') < 0 or v.get('progress') > 100:
                raise ValueError('Прогресс должен находиться в диапазоне от 0 до 100')
        
        if event_type == EventType.FINISHED:
            if 'status' not in v:
                raise ValueError('Поле статуса обязательно для поля события job.finished')
            if v.get('status') not in ['success', 'failed']:
                raise ValueError('Статус события job.finished должен быть success или failed')
        
        return v


class JobState(BaseModel):
    job_id: str
    product: str
    status: str
    progress: Optional[int] = 0
    updated_at: datetime
    payload: Dict[str, Any] = {}


class WebSocketMessage(BaseModel):
    action: str
    job_id: str


class SubscriptionAction(str, Enum):
    SUBSCRIBE = "subscribe"
    UNSUBSCRIBE = "unsubscribe"