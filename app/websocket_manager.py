from typing import Dict, Set, Optional
from fastapi import WebSocket
import asyncio
import json
from app.models import JobState, SubscriptionAction
from app.storage import job_storage
import logging

logger = logging.getLogger(__name__)


class WebSocketManager:
    def __init__(self):
        self._job_subscriptions: Dict[str, Set[WebSocket]] = {}
        self._connection_subscriptions: Dict[WebSocket, Set[str]] = {}

    async def connect(self, websocket: WebSocket):
        """Подключение"""
        await websocket.accept()
        self._connection_subscriptions[websocket] = set()
        logger.info(f"Клиент вебсокета подключился: {websocket.client}")

    def disconnect(self, websocket: WebSocket):
        """Удаление отключенного клиента"""
        if websocket in self._connection_subscriptions:
            # Удаление всех подписок на задачи
            for job_id in self._connection_subscriptions[websocket]:
                if job_id in self._job_subscriptions:
                    self._job_subscriptions[job_id].discard(websocket)
                    if not self._job_subscriptions[job_id]:
                        del self._job_subscriptions[job_id]
            
            del self._connection_subscriptions[websocket]
            logger.info(f"Клиент вебсокета отключился: {websocket.client}")

    async def subscribe(self, websocket: WebSocket, job_id: str):
        """Подписка клиента на обновления задач"""
        if job_id not in self._job_subscriptions:
            self._job_subscriptions[job_id] = set()
        
        self._job_subscriptions[job_id].add(websocket)
        self._connection_subscriptions[websocket].add(job_id)
        
        logger.info(f"Клиент {websocket.client} подписался на задачу {job_id}")
        
        # Отправка сотояния задач если есть
        job_state = job_storage.get(job_id)
        if job_state:
            await self._send_job_state(websocket, job_state)

    async def unsubscribe(self, websocket: WebSocket, job_id: str):
        """Отписка клиента на обновления задач"""
        if job_id in self._job_subscriptions:
            self._job_subscriptions[job_id].discard(websocket)
            if not self._job_subscriptions[job_id]:
                del self._job_subscriptions[job_id]
        
        if websocket in self._connection_subscriptions:
            self._connection_subscriptions[websocket].discard(job_id)

    async def broadcast_to_job(self, job_id: str, job_state: JobState):
        """Отправика уведомление о задач всем подписчика"""
        if job_id in self._job_subscriptions:
            message = job_state.model_dump(mode='json')
            message['type'] = 'job.update'
            
            # Создание задач всем подписчика 
            tasks = []
            for websocket in self._job_subscriptions[job_id].copy():
                tasks.append(self._send_job_state(websocket, job_state))
            
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)

    async def _send_job_state(self, websocket: WebSocket, job_state: JobState):
        """Отправка состояния задачи определенному клиенту"""
        try:
            message = job_state.model_dump(mode='json')
            message['type'] = 'job.update'
            await websocket.send_json(message)
        except Exception as e:
            logger.error(f"Ошибка при отправке клиенту: {e}")            
            self.disconnect(websocket)


ws_manager = WebSocketManager()