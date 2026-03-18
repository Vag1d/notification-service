import os
from dotenv import load_dotenv
import uvicorn

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
import logging
from datetime import datetime
from typing import Dict

from app.models import Event, WebSocketMessage, SubscriptionAction
from app.event_handlers import event_handler
from app.websocket_manager import ws_manager
from app.storage import job_storage

load_dotenv()

HOST = os.getenv("HOST", "localhost")
PORT = int(os.getenv("PORT", "8000"))

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

app = FastAPI(title="Notification Service")


app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/")
async def root():
    return {
        "service": "Notification Service",
        "version": "1.0.0",
        "endpoints": {
            "POST /events": "Receive job events",
            "GET /ws": "WebSocket connection for job updates"
        }
    }


@app.post("/events")
async def receive_event(event: Event):
    """Получение события (started, progress, finished)"""

    try:
        job_state = await event_handler.handle_event(event)
        return {
            "status": "ok",
            "job_id": event.job_id,
            "updated_at": job_state.updated_at.isoformat()
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Ошибка обработки события: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    """Эндпоинт вебсокета для обновления заданий"""

    await ws_manager.connect(websocket)
    
    try:
        while True:
            # Ожидание сообщений от клиента
            data = await websocket.receive_json()
            
            try:
                message = WebSocketMessage(**data)
                
                if message.action == SubscriptionAction.SUBSCRIBE:
                    await ws_manager.subscribe(websocket, message.job_id)
                    await websocket.send_json({
                        "type": "subscription",
                        "action": "subscribed",
                        "job_id": message.job_id
                    })
                
                elif message.action == SubscriptionAction.UNSUBSCRIBE:
                    await ws_manager.unsubscribe(websocket, message.job_id)
                    await websocket.send_json({
                        "type": "subscription",
                        "action": "unsubscribed",
                        "job_id": message.job_id
                    })
                
            except Exception as e:
                await websocket.send_json({
                    "type": "error",
                    "message": f"Неверный формат сообщения: {str(e)}"
                })
    
    except WebSocketDisconnect:
        ws_manager.disconnect(websocket)
        logger.info("Клиент WebSocket отключился")
    
    except Exception as e:
        logger.error(f"WebSocket ошибка: {e}")
        ws_manager.disconnect(websocket)


@app.get("/jobs/{job_id}")
async def get_job_state(job_id: str):
    """Получение текущей статуса задачи"""

    job_state = job_storage.get(job_id)
    if not job_state:
        raise HTTPException(status_code=404, detail="Задача не найдена")
    
    return job_state.model_dump(mode='json')


@app.get("/health")
async def health_check():
    """Проверка работоспособности"""
    return {
        "status": "healthy",
        "timestamp": datetime.now().isoformat()
    }


if __name__ == "__main__":
    uvicorn.run(app, host=HOST, port=PORT)