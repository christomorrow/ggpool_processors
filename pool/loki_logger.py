import logging
import logging_loki
from multiprocessing import Queue
import socket
from typing import Dict


def enable_logging(config: Dict, job: str):
    # Enable coloring scheme for logs in Grafana.
    logging_loki.emitter.LokiEmitter.level_tag = "level"  # Enable coloring scheme in Grafana.
    # Queue logs in seperate thread so we don't wait for making Loki requests.
    handler = logging_loki.LokiQueueHandler(
        Queue(-1),
        url=config["loki_api_url"],
        tags={
            "host": socket.gethostname(),
            "job": job
        },
        auth=(config["loki_user_login"], config["loki_user_pass"]),
        version="1",
    )
    logging.basicConfig()
    logger = logging.getLogger()
    logger.addHandler(handler)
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
