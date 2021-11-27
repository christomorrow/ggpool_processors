import logging
import logging_loki
from multiprocessing import Queue
import socket
from typing import Dict


def enable_logging(pool_config: str, hostname: str, job: str, mode: str):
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
        auth=(pool_config["loki_user_login"],
              pool_config["loki_user_pass"]),
        version="1",
    )
    logging.basicConfig()
    logger = logging.getLogger("loki")
    logger.setLevel(logging.INFO)
    logger.addHandler(handler)
    logger.info("Loki logging enabled.")


def stop_logger():
    """Flush any pending logs in queue.

    Specifically called at the end of program to avoid threading exception.
    """
    logger = logging.getLogger("loki")
    for handler in logger.handlers:
        if type(handler) is logging_loki.LokiQueueHandler:
            handler.flush()
            handler.listener.stop()
    logger.handlers = []
