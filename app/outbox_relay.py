import asyncio
import signal

import redis.asyncio as redis
import app.db.models
from app.core.config import get_settings
from app.core.logger import log
from app.db.database import engine
from app.modules.order.tasks import process_outbox_event, expire_stale_payment_intents


class OutboxRelay:
    def __init__(
        self,
        redis_client: redis.Redis,
        batch_size: int = 200,
        poll_interval: float = 0.5,
    ) -> None:
        self.redis = redis_client
        self.batch_size = batch_size
        self.poll_interval = poll_interval
        self._stop_event = asyncio.Event()

    async def run(self) -> None:
        log.info(
            "Outbox relay started",
            batch_size=self.batch_size,
            poll_interval=self.poll_interval,
        )
        while not self._stop_event.is_set():
            try:
                processed = await process_outbox_event(
                    self.redis,
                    batch_size=self.batch_size,
                )
                if processed >= self.batch_size:
                    continue
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.exception("Outbox relay cycle failed", error=str(exc))

            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=self.poll_interval)
            except asyncio.TimeoutError:
                pass
        log.info("Outbox relay stopped")

    async def run_expiration_loop(
        self,
        interval_seconds: float = 60.0,
        batch_size: int = 500,
    ) -> None:
        log.info(
            "Expiration reaper started",
            batch_size=batch_size,
            interval_seconds=interval_seconds,
        )
        while not self._stop_event.is_set():
            try:
                expired = await expire_stale_payment_intents(
                    self.redis,
                    batch_size=batch_size,
                )
                if expired >= batch_size:
                    continue
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.exception("Expiration cycle failed", error=str(exc))

            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=interval_seconds)
            except asyncio.TimeoutError:
                pass
        log.info("Expiration reaper stopped")

    def stop(self) -> None:
        self._stop_event.set()


async def main() -> None:
    settings = get_settings()
    redis_client = redis.Redis(
        host=settings.REDIS_HOST,
        port=settings.REDIS_PORT,
        db=0,
        decode_responses=True,
    )
    relay = OutboxRelay(redis_client=redis_client)

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, relay.stop)

    try:
        await asyncio.gather(
            relay.run(),
            relay.run_expiration_loop(interval_seconds=60.0),
        )
    finally:
        await redis_client.aclose()
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())