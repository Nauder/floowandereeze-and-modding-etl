"""GUI logging works without starting a Tk window."""

import logging
import queue
from unittest.mock import MagicMock

from gui_main import ETLGUI


def test_service_progress_and_warnings_reach_gui_queue():
    """Backend messages must appear alongside the GUI's own step messages."""
    gui = ETLGUI.__new__(ETLGUI)
    gui.output_text = MagicMock()
    gui.queue = queue.Queue()
    root = logging.getLogger()
    old_handlers = list(root.handlers)
    old_level = root.level
    gui_logger = logging.getLogger("gui_main")
    old_gui_level = gui_logger.level
    try:
        gui.setup_logging()
        logging.getLogger("DataService").info("Asset directories completed: 1/256")
        logging.getLogger("GameService").info("Reading bundle 10/200")
        logging.getLogger("services.summon_animation").warning("Unreadable metadata")
        gui.logger.info("Getting ids...")
        messages = []
        while not gui.queue.empty():
            messages.append(gui.queue.get_nowait())
        output = "".join(messages)
        for expected in (
            "Asset directories completed: 1/256",
            "Reading bundle 10/200",
            "Unreadable metadata",
            "Getting ids...",
        ):
            assert output.count(expected) == 1
    finally:
        for handler in list(root.handlers):
            if handler not in old_handlers:
                root.removeHandler(handler)
                handler.close()
        root.setLevel(old_level)
        gui_logger.setLevel(old_gui_level)
