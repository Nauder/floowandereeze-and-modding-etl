"""Run CPU-heavy Unity parsing outside the GUI process."""

import logging
from concurrent.futures import ProcessPoolExecutor
from contextlib import contextmanager
from logging.handlers import QueueHandler, QueueListener
from multiprocessing import get_context
from typing import Tuple

from util import IdsData

from .game_service import GameService

AssetDirectory = Tuple[str, bool, str, bool]


def scan_directory(directory: AssetDirectory) -> IdsData:
    """Read one directory without passing GUI objects or locks to a worker."""
    return GameService().get_dir_data(*directory)


def configure_worker_logging(log_queue) -> None:
    """Forward worker progress and warnings to the parent GUI or CLI."""
    root = logging.getLogger()
    root.handlers = [QueueHandler(log_queue)]
    root.setLevel(logging.INFO)


@contextmanager
def scan_executor(max_workers: int):
    """Spawn safely from a GUI thread and keep logging in the parent process."""
    context = get_context("spawn")
    log_queue = context.Queue()
    listener = QueueListener(
        log_queue, *logging.getLogger().handlers, respect_handler_level=True
    )
    listener.start()
    try:
        with ProcessPoolExecutor(
            max_workers=max_workers,
            mp_context=context,
            initializer=configure_worker_logging,
            initargs=(log_queue,),
        ) as executor:
            yield executor
    finally:
        listener.stop()
        log_queue.close()
        log_queue.join_thread()
