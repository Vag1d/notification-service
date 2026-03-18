import os
from dotenv import load_dotenv

import pytest
import asyncio
import json
import requests
import websockets
from datetime import datetime
import time


load_dotenv()

# Базовые URL
BASE_URL = os.getenv("BASE_URL", "http://localhost:8000")
WS_URL = os.getenv("WS_URL", "ws://localhost:8000/ws")

def print_with_timestamp(*args, **kwargs):
    """Функция для печати с временной меткой"""
    timestamp = datetime.now().strftime("%H:%M:%S.%f")[:-3]
    print(f"[{timestamp}]", *args, **kwargs, flush=True)

@pytest.fixture(scope="session", autouse=True)
def setup_teardown():
    """Проверка доступности сервера перед тестами"""
    # print_with_timestamp("=" * 60)
    # print_with_timestamp("🔧 НАСТРОЙКА ТЕСТОВ")
    # print_with_timestamp("=" * 60)
    
    # Проверяем доступность сервера
    try:
        response = requests.get(f"{BASE_URL}/health", timeout=2)
        # print_with_timestamp(f"✅ Сервер доступен: {response.json()}")
    except Exception as e:
        pytest.skip(f"❌ Сервер не запущен: {e}")
    
    yield
    
    # print_with_timestamp("=" * 60)
    # print_with_timestamp("🔧 ЗАВЕРШЕНИЕ ТЕСТОВ")
    # print_with_timestamp("=" * 60)

@pytest.fixture
def ensure_job_exists():
    """Фикстура для создания задачи перед тестом"""
    def _ensure_job_exists(job_id):
        # Создаем задачу
        started_event = {
            "type": "job.started",
            "product": "test",
            "job_id": job_id,
            "timestamp": datetime.now().isoformat(),
            "payload": {"status": "started", "progress": 0}
        }
        
        response = requests.post(f"{BASE_URL}/events", json=started_event)
        print_with_timestamp(f"📝 Создание задачи {job_id}: {response.status_code} - {response.text}")
        return response.status_code == 200
    
    return _ensure_job_exists

@pytest.mark.asyncio
async def test_websocket_subscription():
    """Тест подписки через WebSocket"""
    job_id = f"test-job-{int(time.time() * 1000)}"
    print_with_timestamp(f"\n🔬 ТЕСТ: test_websocket_subscription (job_id={job_id})")
    
    async with websockets.connect(WS_URL) as websocket:
        print_with_timestamp("✅ WebSocket подключен")
        
        # Подписываемся
        await websocket.send(json.dumps({
            "action": "subscribe",
            "job_id": job_id
        }))
        print_with_timestamp("📤 Отправлена подписка")
        
        # Получаем все сообщения после подписки
        messages = []
        for _ in range(2):  # Ожидаем 2 сообщения
            try:
                msg = await asyncio.wait_for(websocket.recv(), timeout=5)
                data = json.loads(msg)
                messages.append(data)
                print_with_timestamp(f"📩 Получено: {data}")
            except asyncio.TimeoutError:
                break
        
        # Проверяем что получили сообщения
        assert len(messages) > 0, "Не получено ни одного сообщения"
        
        # Проверяем что среди сообщений есть подтверждение подписки
        subscription_msgs = [m for m in messages if m.get("type") == "subscription"]
        assert len(subscription_msgs) > 0, "Нет сообщения о подписке"
        
        print_with_timestamp("✅ Тест пройден")

@pytest.mark.asyncio
async def test_receive_updates(ensure_job_exists):
    """Тест получения обновлений через WebSocket"""
    job_id = f"test-updates-{int(time.time() * 1000)}"
    print_with_timestamp(f"\n🔬 ТЕСТ: test_receive_updates (job_id={job_id})")
    
    # Создаем задачу
    assert ensure_job_exists(job_id), "Не удалось создать задачу"
    
    async with websockets.connect(WS_URL) as websocket:
        print_with_timestamp("✅ WebSocket подключен")
        
        # Подписываемся
        await websocket.send(json.dumps({
            "action": "subscribe",
            "job_id": job_id
        }))
        print_with_timestamp("📤 Отправлена подписка")
        
        # Получаем начальное состояние и подтверждение подписки
        initial_messages = []
        for _ in range(2):
            try:
                msg = await asyncio.wait_for(websocket.recv(), timeout=5)
                data = json.loads(msg)
                initial_messages.append(data)
                print_with_timestamp(f"📩 Начальное сообщение: {data}")
            except asyncio.TimeoutError:
                break
        
        # Отправляем событие прогресса
        progress_event = {
            "type": "job.progress",
            "product": "test",
            "job_id": job_id,
            "timestamp": datetime.now().isoformat(),
            "payload": {"progress": 50, "status": "running"}
        }
        
        print_with_timestamp(f"📤 Отправка HTTP POST на {BASE_URL}/events")
        response = requests.post(f"{BASE_URL}/events", json=progress_event)
        print_with_timestamp(f"📥 HTTP ответ: {response.status_code} - {response.text}")
        assert response.status_code == 200
        
        # Ждем обновление через WebSocket
        print_with_timestamp("⏳ Ожидание обновления через WebSocket...")
        
        # Получаем следующие сообщения (должно быть обновление)
        update_found = False
        for _ in range(3):  # Проверяем несколько сообщений
            try:
                update = await asyncio.wait_for(websocket.recv(), timeout=5)
                data = json.loads(update)
                print_with_timestamp(f"📩 Получено: {data}")
                
                # Проверяем что это обновление задачи
                if data.get("type") == "job.update":
                    assert data.get("job_id") == job_id
                    update_found = True
                    break
            except asyncio.TimeoutError:
                break
        
        assert update_found, "Не получено обновление задачи"
        print_with_timestamp("✅ Тест пройден")

@pytest.mark.asyncio
async def test_multiple_subscriptions(ensure_job_exists):
    """Тест множественных подписок"""
    job_id = f"test-multi-{int(time.time() * 1000)}"
    print_with_timestamp(f"\n🔬 ТЕСТ: test_multiple_subscriptions (job_id={job_id})")
    
    # Создаем задачу
    assert ensure_job_exists(job_id), "Не удалось создать задачу"
    
    # Создаем два WebSocket подключения
    async with websockets.connect(WS_URL) as ws1, \
               websockets.connect(WS_URL) as ws2:
        print_with_timestamp("✅ Два WebSocket подключения созданы")
        
        # Оба подписываются и собирают начальные сообщения
        for i, ws in enumerate([ws1, ws2]):
            await ws.send(json.dumps({
                "action": "subscribe",
                "job_id": job_id
            }))
            print_with_timestamp(f"📤 Клиент {i} отправил подписку")
            
            # Получаем начальные сообщения (состояние + подтверждение)
            for _ in range(2):
                try:
                    msg = await asyncio.wait_for(ws.recv(), timeout=5)
                    print_with_timestamp(f"📩 Клиент {i} получил: {msg}")
                except asyncio.TimeoutError:
                    pass
        
        # Отправляем событие прогресса
        progress_event = {
            "type": "job.progress",
            "product": "test",
            "job_id": job_id,
            "timestamp": datetime.now().isoformat(),
            "payload": {"progress": 75, "status": "running"}
        }
        
        print_with_timestamp(f"📤 Отправка HTTP POST на {BASE_URL}/events")
        response = requests.post(f"{BASE_URL}/events", json=progress_event)
        print_with_timestamp(f"📥 HTTP ответ: {response.status_code} - {response.text}")
        assert response.status_code == 200
        
        # Оба должны получить обновление
        for i, ws in enumerate([ws1, ws2]):
            update_found = False
            for _ in range(3):
                try:
                    update = await asyncio.wait_for(ws.recv(), timeout=5)
                    data = json.loads(update)
                    print_with_timestamp(f"📩 Клиент {i} получил: {update}")
                    
                    if data.get("type") == "job.update":
                        assert data.get("job_id") == job_id
                        update_found = True
                        break
                except asyncio.TimeoutError:
                    break
            
            assert update_found, f"Клиент {i} не получил обновление"
        
        print_with_timestamp("✅ Тест пройден")

@pytest.mark.asyncio
async def test_unsubscribe(ensure_job_exists):
    """Тест отписки от обновлений"""
    job_id = f"test-unsub-{int(time.time() * 1000)}"
    print_with_timestamp(f"\n🔬 ТЕСТ: test_unsubscribe (job_id={job_id})")
    
    # Создаем задачу
    assert ensure_job_exists(job_id), "Не удалось создать задачу"
    
    async with websockets.connect(WS_URL) as websocket:
        print_with_timestamp("✅ WebSocket подключен")
        
        # Подписываемся
        await websocket.send(json.dumps({
            "action": "subscribe",
            "job_id": job_id
        }))
        print_with_timestamp("📤 Отправлена подписка")
        
        # Получаем начальные сообщения
        for _ in range(2):
            try:
                await asyncio.wait_for(websocket.recv(), timeout=5)
            except asyncio.TimeoutError:
                pass
        
        # Отписываемся
        await websocket.send(json.dumps({
            "action": "unsubscribe",
            "job_id": job_id
        }))
        print_with_timestamp("📤 Отправлена отписка")
        
        # Получаем подтверждение отписки
        try:
            unsub_response = await asyncio.wait_for(websocket.recv(), timeout=5)
            data = json.loads(unsub_response)
            print_with_timestamp(f"📩 Подтверждение отписки: {data}")
            assert data.get("type") == "subscription"
            assert data.get("action") == "unsubscribed"
        except asyncio.TimeoutError:
            print_with_timestamp("⚠️ Нет подтверждения отписки")
        
        # Отправляем событие прогресса
        progress_event = {
            "type": "job.progress",
            "product": "test",
            "job_id": job_id,
            "timestamp": datetime.now().isoformat(),
            "payload": {"progress": 90, "status": "running"}
        }
        
        response = requests.post(f"{BASE_URL}/events", json=progress_event)
        print_with_timestamp(f"📤 HTTP POST: {response.status_code}")
        
        # Проверяем что сообщение НЕ пришло
        try:
            unexpected = await asyncio.wait_for(websocket.recv(), timeout=2)
            print_with_timestamp(f"⚠️ Неожиданно получено: {unexpected}")
            # Проверяем что это не обновление задачи
            data = json.loads(unexpected)
            assert data.get("type") != "job.update", "Получено обновление после отписки"
        except asyncio.TimeoutError:
            print_with_timestamp("✅ Сообщение не пришло (ожидаемо)")
        
        print_with_timestamp("✅ Тест пройден")