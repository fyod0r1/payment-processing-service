import argparse
import asyncio
import json
import queue
import socket
import statistics
import threading
import time
import uuid
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import httpx


@dataclass(frozen=True)
class Result:
    status_code: int | None
    latency_ms: float
    payment_id: str | None
    error: str | None


async def main() -> None:
    args = _parse_args()
    sink = _WebhookSink(args.webhook_port) if args.webhook_url is None else None

    if sink is not None:
        sink.start()

    webhook_url = args.webhook_url or (
        f"http://{args.webhook_host_for_containers}:{sink.port}/webhook"
    )

    try:
        results = await _run_create_load(args, webhook_url)
        final_counts: dict[str, int] = {}
        if args.poll_final:
            final_counts = await _poll_final_statuses(
                args,
                [result.payment_id for result in results if result.payment_id],
            )
        _print_summary(results, final_counts, sink)
    finally:
        if sink is not None:
            sink.stop()


async def _run_create_load(args: argparse.Namespace, webhook_url: str) -> list[Result]:
    semaphore = asyncio.Semaphore(args.concurrency)
    started_at = time.perf_counter()
    timeout = httpx.Timeout(args.timeout_seconds)

    async with httpx.AsyncClient(base_url=args.api_url, timeout=timeout) as client:
        tasks = [
            _create_payment(client, semaphore, args, webhook_url, index)
            for index in range(args.requests)
        ]
        results = await asyncio.gather(*tasks)

    elapsed = time.perf_counter() - started_at
    print(f"elapsed_seconds={elapsed:.3f}")
    return list(results)


async def _create_payment(
    client: httpx.AsyncClient,
    semaphore: asyncio.Semaphore,
    args: argparse.Namespace,
    webhook_url: str,
    index: int,
) -> Result:
    idempotency_key = f"{args.idempotency_prefix}-{uuid.uuid4()}-{index}"
    payload = {
        "amount": "10.00",
        "currency": "USD",
        "description": f"Load test payment {index}",
        "metadata": {"load_test": True, "index": index},
        "webhook_url": webhook_url,
    }

    async with semaphore:
        started_at = time.perf_counter()
        try:
            response = await client.post(
                "/api/v1/payments",
                headers={
                    "X-API-Key": args.api_key,
                    "Idempotency-Key": idempotency_key,
                },
                json=payload,
            )
            latency_ms = (time.perf_counter() - started_at) * 1000
            payment_id = None
            if response.headers.get("content-type", "").startswith("application/json"):
                payment_id = response.json().get("payment_id")
            return Result(response.status_code, latency_ms, payment_id, None)
        except Exception as exc:
            latency_ms = (time.perf_counter() - started_at) * 1000
            return Result(None, latency_ms, None, str(exc))


async def _poll_final_statuses(args: argparse.Namespace, payment_ids: list[str]) -> dict[str, int]:
    deadline = time.monotonic() + args.poll_timeout_seconds
    remaining = set(payment_ids)
    counts = {"pending": 0, "succeeded": 0, "failed": 0, "missing": 0}

    async with httpx.AsyncClient(
        base_url=args.api_url,
        timeout=args.timeout_seconds,
    ) as client:
        while remaining and time.monotonic() < deadline:
            for payment_id in list(remaining):
                response = await client.get(
                    f"/api/v1/payments/{payment_id}",
                    headers={"X-API-Key": args.api_key},
                )
                if response.status_code == 404:
                    remaining.remove(payment_id)
                    counts["missing"] += 1
                    continue
                response.raise_for_status()
                status = response.json()["status"]
                if status in {"succeeded", "failed"}:
                    remaining.remove(payment_id)
                    counts[status] += 1
            if remaining:
                await asyncio.sleep(0.5)

    counts["pending"] = len(remaining)
    return counts


def _print_summary(
    results: list[Result],
    final_counts: dict[str, int],
    sink: "_WebhookSink | None",
) -> None:
    status_counts: dict[str, int] = {}
    for result in results:
        key = str(result.status_code) if result.status_code is not None else "error"
        status_counts[key] = status_counts.get(key, 0) + 1

    latencies = sorted(result.latency_ms for result in results)
    successful_latencies = [result.latency_ms for result in results if result.status_code == 202]
    print(f"requests={len(results)}")
    print(f"status_counts={json.dumps(status_counts, sort_keys=True)}")
    print(f"latency_ms_min={min(latencies):.2f}")
    print(f"latency_ms_avg={statistics.fmean(latencies):.2f}")
    print(f"latency_ms_p50={_percentile(latencies, 50):.2f}")
    print(f"latency_ms_p95={_percentile(latencies, 95):.2f}")
    print(f"latency_ms_max={max(latencies):.2f}")
    if successful_latencies:
        print(f"accepted_avg_ms={statistics.fmean(successful_latencies):.2f}")
    if final_counts:
        print(f"final_status_counts={json.dumps(final_counts, sort_keys=True)}")
    if sink is not None:
        print(f"webhooks_received={sink.count()}")


def _percentile(values: list[float], percentile: int) -> float:
    if not values:
        return 0.0
    index = min(len(values) - 1, round((percentile / 100) * (len(values) - 1)))
    return values[index]


class _WebhookSink:
    def __init__(self, requested_port: int):
        self.payloads: queue.Queue[dict[str, Any]] = queue.Queue()
        self.port = requested_port or _free_port()
        self._server = ThreadingHTTPServer(("0.0.0.0", self.port), self._handler())
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)

    def count(self) -> int:
        return self.payloads.qsize()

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


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Load test payment creation API")
    parser.add_argument("--api-url", default="http://localhost:8000")
    parser.add_argument("--api-key", default="change-me")
    parser.add_argument("--requests", type=int, default=50)
    parser.add_argument("--concurrency", type=int, default=10)
    parser.add_argument("--timeout-seconds", type=float, default=10)
    parser.add_argument("--webhook-url")
    parser.add_argument("--webhook-port", type=int, default=0)
    parser.add_argument("--webhook-host-for-containers", default="host.docker.internal")
    parser.add_argument("--idempotency-prefix", default="load")
    parser.add_argument("--poll-final", action="store_true")
    parser.add_argument("--poll-timeout-seconds", type=float, default=90)
    return parser.parse_args()


if __name__ == "__main__":
    asyncio.run(main())
