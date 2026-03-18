import os
from dotenv import load_dotenv

import pytest
import json
import requests
import websockets
import asyncio
from datetime import datetime
import threading
import time

load_dotenv()

# Базовые URL
BASE_URL = os.getenv("BASE_URL", "http://localhost:8000")
WS_URL = os.getenv("WS_URL", "ws://localhost:8000/ws")

# Убедитесь что сервер запущен перед тестами
@pytest.fixture(scope="session", autouse=True)
def check_server():
    """Проверка что сервер запущен"""
    try:
        requests.get(f"{BASE_URL}/health", timeout=2)
    except:
        pytest.skip("Сервер не запущен. Запустите сервер сначала: python app/main.py")

def test_health_check():
    """Тест проверки здоровья"""
    response = requests.get(f"{BASE_URL}/health")
    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "healthy"

def test_receive_started_event():
    """Тест получения job.started события"""
    event = {
        "type": "job.started",
        "product": "import",
        "job_id": "123",
        "timestamp": datetime.now().isoformat(),
        "payload": {
            "status": "started"
        }
    }
    
    response = requests.post(f"{BASE_URL}/events", json=event)
    assert response.status_code == 200
    data = response.json()
    assert data["job_id"] == "123"

def test_receive_progress_event():
    """Тест получения job.progress события"""
    # Сначала создаем задачу
    started_event = {
        "type": "job.started",
        "product": "import",
        "job_id": "456",
        "timestamp": datetime.now().isoformat(),
        "payload": {"status": "started"}
    }
    requests.post(f"{BASE_URL}/events", json=started_event)
    
    # Отправляем прогресс
    progress_event = {
        "type": "job.progress",
        "product": "import",
        "job_id": "456",
        "timestamp": datetime.now().isoformat(),
        "payload": {
            "progress": 50,
            "status": "running"
        }
    }
    
    response = requests.post(f"{BASE_URL}/events", json=progress_event)
    assert response.status_code == 200
    
    # Проверяем состояние задачи
    job_response = requests.get(f"{BASE_URL}/jobs/456")
    assert job_response.status_code == 200
    job_data = job_response.json()
    assert job_data["job_id"] == "456"

def test_receive_finished_event():
    """Тест получения job.finished события"""
    # Создаем задачу
    started_event = {
        "type": "job.started",
        "product": "export",
        "job_id": "789",
        "timestamp": datetime.now().isoformat(),
        "payload": {"status": "started"}
    }
    requests.post(f"{BASE_URL}/events", json=started_event)
    
    # Завершаем задачу
    finished_event = {
        "type": "job.finished",
        "product": "export",
        "job_id": "789",
        "timestamp": datetime.now().isoformat(),
        "payload": {
            "status": "success",
            "download_url": "https://example.com/file.csv"
        }
    }
    
    response = requests.post(f"{BASE_URL}/events", json=finished_event)
    assert response.status_code == 200

def test_invalid_event():
    """Тест невалидного события"""
    invalid_event = {
        "type": "job.started",
        "job_id": "123"
        # пропущены обязательные поля
    }
    
    response = requests.post(f"{BASE_URL}/events", json=invalid_event)
    assert response.status_code == 422  # Validation error

def test_get_nonexistent_job():
    """Тест получения несуществующей задачи"""
    response = requests.get(f"{BASE_URL}/jobs/nonexistent")
    assert response.status_code == 404

@pytest.mark.asyncio
async def test_websocket_connection():
    """Тест WebSocket подключения"""
    try:
        async with websockets.connect(WS_URL) as websocket:
            # Подписываемся на задачу
            await websocket.send(json.dumps({
                "action": "subscribe",
                "job_id": "test-ws"
            }))
            
            # Ждем подтверждение
            response = await asyncio.wait_for(websocket.recv(), timeout=5)
            data = json.loads(response)
            assert data["type"] == "subscription"
            assert data["action"] == "subscribed"
            
    except (ConnectionRefusedError, websockets.exceptions.InvalidURI) as e:
        pytest.skip(f"WebSocket сервер не доступен: {e}")