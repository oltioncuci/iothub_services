import asyncio
import logging
import signal

from aiohttp import web
from prometheus_client import start_http_server

from config import load_settings
from influxdb import InfluxDB, ProfileMapping
from kafka_consumer import KafkaConsumer
from observe import configure_logging
from processor import DeadLetterProducer, Processor


def build_health_app(consumer: KafkaConsumer, influx: InfluxDB) -> web.Application:
    async def healthz(request: web.Request) -> web.Response:
        return web.json_response({"status": "ok"})

    async def readyz(request: web.Request) -> web.Response:
        if not consumer.is_running():
            return web.json_response({"status": "not_ready", "reason": "consumer_not_running"}, status=503)
        if not await influx.health_check():
            return web.json_response({"status": "not_ready", "reason": "influxdb_unreachable"}, status=503)
        return web.json_response({"status": "ready"})

    app = web.Application()
    app.add_routes([web.get("/healthz", healthz), web.get("/readyz", readyz)])
    return app


async def run() -> None:
    settings = load_settings()
    logger = configure_logging(settings.log_level)
    logger.info("starting_influx_service")

    influx = InfluxDB(settings.influx_url, settings.influx_token, settings.influx_org)
    await influx.initialize()

    dlq = DeadLetterProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic=settings.dlq_topic,
        security_protocol=settings.security_protocol,
        sasl_mechanism=settings.sasl_mechanism,
        sasl_plain_username=settings.kafka_username,
        sasl_plain_password=settings.kafka_password,
    )
    await dlq.start()

    profile_mapping = ProfileMapping(path=settings.profile_mapping_path)

    processor = Processor(
        influx=influx,
        dlq=dlq,
        profile_mapping=profile_mapping,
        max_write_retries=settings.max_write_retries,
        retry_backoff_base_s=settings.retry_backoff_base_s,
    )

    consumer = KafkaConsumer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic_pattern=settings.source_topic_pattern,
        group_id=settings.group_id,
        auto_offset_reset=settings.auto_offset_reset,
        security_protocol=settings.security_protocol,
        sasl_mechanism=settings.sasl_mechanism,
        username=settings.kafka_username,
        password=settings.kafka_password,
        processor=processor,
    )
    await consumer.start()

    start_http_server(settings.metrics_port)
    logger.info("metrics_server_started", extra={"port": settings.metrics_port})

    health_app = build_health_app(consumer, influx)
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
    
    done, pending = await asyncio.wait({consumer_task, stop_task}, return_when=asyncio.FIRST_COMPLETED)

    crashed = False
    if consumer_task in done and not stop_event.is_set():
        crashed = True
        logger.error("consumer_task_crashed", exc_info=consumer_task.exception())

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
        await influx.close()
        logger.info("shutdown_complete")
    finally:
        if crashed:
            raise SystemExit(1)


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()