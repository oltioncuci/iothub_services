import asyncio
import logging
import signal

from aiohttp import web
# from prometheus_client import start_http_server
from prometheus_client import start_http_server, generate_latest, CONTENT_TYPE_LATEST

from config import load_settings
from db import DB
from kafka_consumer import DeadLetterProducer, MeasurementConsumer
from observe import configure_logging
from processor import SensorLookupCache


def build_health_app(db: DB, is_consumer_running) -> web.Application:
    async def healthz(request: web.Request) -> web.Response:
        return web.json_response({"status": "ok"})

    async def readyz(request: web.Request) -> web.Response:
        if not is_consumer_running():
            return web.json_response({"status": "not_ready", "reason": "consumer_not_running"}, status=503)
        if not await db.health_check():
            return web.json_response({"status": "not_ready", "reason": "db_unreachable"}, status=503)
        return web.json_response({"status": "ready"})

    async def metrics(request: web.Request) -> web.Response:
        return web.Response(
            body=generate_latest(),
            content_type="text/plain",
            charset="utf-8"
        )

    app = web.Application()
    app.add_routes([
        web.get("/healthz", healthz), 
        web.get("/readyz", readyz),
        web.get("/metrics", metrics) 
    ])
    return app


async def run() -> None:
    settings = load_settings()
    logger = configure_logging(settings.log_level)
    logger.info("starting_measurement_service")

    db = DB(
        host=settings.pg_host,
        port=settings.pg_port,
        database=settings.pg_database,
        user=settings.pg_user,
        password=settings.pg_password,
        min_size=settings.pg_pool_min_size,
        max_size=settings.pg_pool_max_size,
        conn_timeout_s=settings.pg_conn_timeout_s,
    )
    await db.open()

    dlq = DeadLetterProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic=settings.kafka_dlq_topic,
        security_protocol=settings.kafka_security_protocol,
        sasl_mechanism=settings.kafka_sasl_mechanism,
        sasl_plain_username=settings.kafka_username,
        sasl_plain_password=settings.kafka_password,
    )
    await dlq.start()

    sensor_cache = SensorLookupCache(ttl_seconds=settings.sensor_cache_ttl_s)

    consumer = MeasurementConsumer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic_pattern=settings.kafka_topic_pattern,
        group_id=settings.kafka_group_id,
        max_poll_records=settings.kafka_max_poll_records,
        metadata_max_age_ms=settings.kafka_metadata_max_age_ms,
        security_protocol=settings.kafka_security_protocol,
        sasl_mechanism=settings.kafka_sasl_mechanism,
        sasl_plain_username=settings.kafka_username,
        sasl_plain_password=settings.kafka_password,
        db=db,
        dlq=dlq,
        sensor_cache=sensor_cache,
        ignored_deveuis=settings.ignored_deveuis,
    )
    await consumer.start()

    # start_http_server(settings.metrics_port)
    # logger.info("metrics_server_started", extra={"port": settings.metrics_port})

    health_app = build_health_app(db, consumer.is_running)
    health_runner = web.AppRunner(health_app, access_log=None)
    await health_runner.setup()
    health_site = web.TCPSite(health_runner, host="0.0.0.0", port=settings.health_port)
    await health_site.start()
    logger.info("health_server_started", extra={"port": settings.health_port})

    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()

    def _on_signal(sig_name: str) -> None:
        logger.info("shutdown_signal_received", extra={"signal": sig_name})
        stop_event.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, _on_signal, sig.name)

    consumer_task = asyncio.create_task(consumer.run())
    stop_task = asyncio.create_task(stop_event.wait())

    done, pending = await asyncio.wait(
        {consumer_task, stop_task}, return_when=asyncio.FIRST_COMPLETED
    )

    crashed = False
    if consumer_task in done and not stop_event.is_set():
        crashed = True
        exc = consumer_task.exception()
        logger.error("consumer_task_crashed", exc_info=exc)

    try:
        logger.info("shutting_down")
        for task in pending:
            task.cancel()
        if consumer_task in pending:
            try:
                await consumer_task
            except asyncio.CancelledError:
                pass

        await consumer.stop()
        await health_runner.cleanup()
        await dlq.stop()
        await db.stop()
        logger.info("shutdown_complete")
    finally:
        if crashed:
            raise SystemExit(1)

def main() -> None:
    asyncio.run(run())

if __name__ == "__main__":
    main()