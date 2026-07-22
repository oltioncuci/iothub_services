"""
Router entrypoint.
"""
import asyncio
import logging
import signal

from aiohttp import web
from prometheus_client import start_http_server

from config import load_settings
from dlq import DeadLetterProducer
from observe import configure_logging
from router import Router


def build_health_app(router: Router) -> web.Application:
    async def healthz(request: web.Request) -> web.Response:
        return web.json_response({"status": "ok"})

    async def readyz(request: web.Request) -> web.Response:
        if not router.is_running():
            return web.json_response({"status": "not_ready"}, status=503)
        return web.json_response({"status": "ready"})

    app = web.Application()
    app.add_routes([web.get("/healthz", healthz), web.get("/readyz", readyz)])
    return app


async def run() -> None:
    settings = load_settings()
    logger = configure_logging(settings.log_level)
    logger.info("starting_router")

    dlq = DeadLetterProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic=settings.raw_ingest_dlq_topic,
        # security_protocol=settings.security_protocol,
        # sasl_mechanism=settings.sasl_mechanism,
        # sasl_plain_username=settings.kafka_user_pro,
        # sasl_plain_password=settings.kafka_pw_pro,
    )
    await dlq.start()

    router = Router(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        source_topic=settings.source_topic,
        group_id=settings.group_id,
        # security_protocol=settings.security_protocol,
        # sasl_mechanism=settings.sasl_mechanism,
        # kafka_user_con=settings.kafka_user_con,
        # kafka_pw_con=settings.kafka_pw_con,
        # kafka_user_pro=settings.kafka_user_pro,
        # kafka_pw_pro=settings.kafka_pw_pro,
        dlq=dlq,
        tenant_topic_suffix=settings.tenant_topic_suffix,
        max_send_retries=settings.max_send_retries,
        retry_backoff_base_s=settings.retry_backoff_base_s,
    )
    await router.start()

    start_http_server(settings.metrics_port)
    logger.info("metrics_server_started", extra={"port": settings.metrics_port})

    health_app = build_health_app(router)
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

    router_task = asyncio.create_task(router.run())
    stop_task = asyncio.create_task(stop_event.wait())

    done, pending = await asyncio.wait({router_task, stop_task}, return_when=asyncio.FIRST_COMPLETED)

    crashed = False
    if router_task in done and not stop_event.is_set():
        crashed = True
        logger.error("router_task_crashed", exc_info=router_task.exception())

    try:
        logger.info("shutting_down")
        for task in pending:
            task.cancel()
        if router_task in pending:
            try:
                await router_task
            except asyncio.CancelledError:
                pass

        await router.stop()
        await health_runner.cleanup()
        await dlq.stop()
        logger.info("shutdown_complete")
    finally:
        if crashed:
            raise SystemExit(1)


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()