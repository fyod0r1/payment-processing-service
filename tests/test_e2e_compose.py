import json
import os
import queue
import socket
import threading
import time
import uuid
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx
import pytest

pytestmark = pytest.mark.e2e


def _e2e_api_url() -> str:
    if os.getenv("RUN_E2E_TESTS") != "1":
        pytest.skip("set RUN_E2E_TESTS=1 to run docker compose e2e tests")
    return os.getenv("E2E_API_URL", "http://localhost:8000")


def test_payment_is_accepted_processed_and_webhook_is_sent():
    api_url = _e2e_api_url()
    api_key = os.getenv("E2E_API_KEY", "change-me")

    with _webhook_server() as receiver:
        idempotency_key = f"e2e-{uuid.uuid4()}"
        response = httpx.post(
            f"{api_url}/api/v1/payments",
            headers={
                "X-API-Key": api_key,
                "Idempotency-Key": idempotency_key,
            },
            json={
                "amount": "42.50",
                "currency": "USD",
                "description": "E2E order",
                "metadata": {"case": "compose-e2e"},
                "webhook_url": receiver.container_url,
            },
            timeout=10,
        )
        assert response.status_code == 202
        payment_id = response.json()["payment_id"]

        webhook_payload = receiver.next_payload(timeout=30)
        assert webhook_payload["payment_id"] == payment_id
        assert webhook_payload["status"] in {"succeeded", "failed"}
        assert webhook_payload["metadata"] == {"case": "compose-e2e"}
        assert webhook_payload["processed_at"] is not None

        detail = _eventually_get_final_payment(api_url, api_key, payment_id)
        assert detail["status"] == webhook_payload["status"]
        assert _parse_datetime(detail["processed_at"]) == _parse_datetime(
            webhook_payload["processed_at"]
        )


def _eventually_get_final_payment(api_url: str, api_key: str, payment_id: str) -> dict:
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        response = httpx.get(
            f"{api_url}/api/v1/payments/{payment_id}",
            headers={"X-API-Key": api_key},
            timeout=5,
        )
        response.raise_for_status()
        payload = response.json()
        if payload["status"] in {"succeeded", "failed"}:
            return payload
        time.sleep(0.5)
    raise AssertionError(f"payment {payment_id} did not reach a final status")


class _WebhookReceiver:
    def __init__(self):
        self.payloads: queue.Queue[dict] = queue.Queue()
        self.host_port = _free_port()
        self.container_host = os.getenv("E2E_WEBHOOK_HOST_FOR_CONTAINERS", "host.docker.internal")
        self.container_url = f"http://{self.container_host}:{self.host_port}/webhook"
        self._server = ThreadingHTTPServer(("0.0.0.0", self.host_port), self._handler())
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, exc_type, exc, tb):
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)

    def next_payload(self, timeout: float) -> dict:
        return self.payloads.get(timeout=timeout)

    def _handler(self):
        payloads = self.payloads

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                content_length = int(self.headers.get("Content-Length", "0"))
                raw_body = self.rfile.read(content_length)
                payloads.put(json.loads(raw_body.decode("utf-8")))
                self.send_response(204)
                self.end_headers()

            def log_message(self, _format, *_args):
                return

        return Handler


def _webhook_server() -> _WebhookReceiver:
    return _WebhookReceiver()


def _parse_datetime(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])
