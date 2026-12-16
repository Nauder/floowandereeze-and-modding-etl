"""Process workers must work from a GUI thread and preserve progress logs."""

import logging
from concurrent.futures import ThreadPoolExecutor

from services.scan_service import scan_directory, scan_executor
from util import IdsData


def _scan_with_log(directory):
    logging.getLogger("GameService").info("Worker scan started")
    return scan_directory(directory)


def test_spawn_from_background_thread_forwards_logs(tmp_path, caplog):
    """Use real spawn workers without requiring game files or a Tk display."""

    def scan():
        with scan_executor(1) as executor:
            return executor.submit(
                _scan_with_log, ("00", False, str(tmp_path), False)
            ).result(timeout=30)

    with caplog.at_level(logging.INFO), ThreadPoolExecutor(max_workers=1) as thread:
        assert thread.submit(scan).result(timeout=40) == IdsData()
    assert "Worker scan started" in caplog.text
