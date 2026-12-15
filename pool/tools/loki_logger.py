import logging
import os
import logging_loki
from multiprocessing import Queue
import socket
from typing import Dict
# Loki uses debug for logging, which creates a spamming log loop.  This hack disables it.
logging.getLogger('urllib3').setLevel(logging.INFO)


def enable_logging(pool_config: str, hostname: str, job: str, mode: str):
    password = os.getenv("GGPOOL_LOKI_PASSWORD") or pool_config.get("loki_user_pass")
    if not password:
        return

    # Enable coloring scheme for logs in Grafana.
    logging_loki.emitter.LokiEmitter.level_tag = "level"  # Enable coloring scheme in Grafana.
    # Queue logs in seperate thread so we don't wait for making Loki requests.
    handler = logging_loki.LokiQueueHandler(
        Queue(-1),
        url=pool_config["loki_api_url"],
        tags={
            "mode": mode,
            "vm": hostname,
            "job": job
        },
        auth=(pool_config["loki_user_login"], password),
        version="1",
    )
    logging.basicConfig()
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    root.addHandler(handler)
    logging.info("Loki logging enabled.")


def stop_logger():
    """Flush any pending logs in queue.

    Specifically called at the end of program to avoid threading exception.
    """
    logger = logging.getLogger()
    for handler in logger.handlers:
        if type(handler) is logging_loki.LokiQueueHandler:
            handler.flush()
            handler.listener.stop()
    logger.handlers = []
