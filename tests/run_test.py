import logging
from unittest import mock

from backuppy.run import setup_logging


def test_log_file_unicode_filenames(tmp_path):
    log_file = tmp_path / "backup.log"
    logger = logging.RootLogger(logging.WARNING)
    # Simulate the Windows default encoding without changing the process locale.
    with (
        mock.patch("io.text_encoding", side_effect=lambda encoding: encoding or "cp1252"),
        mock.patch("logging.root", logger),
        mock.patch("backuppy.run.ROTATING_LOG_FILE_MAX_BYTES", 1),
    ):
        setup_logging("info", str(log_file), "debug")

    try:
        logger.debug("%s is up to date!", "ƥingvellir.jpg")
        logger.debug("%s is up to date!", "写真.jpg")
        assert "ƥingvellir.jpg" in (tmp_path / "backup.log.1").read_text(encoding="utf-8")
        assert "写真.jpg" in log_file.read_text(encoding="utf-8")
    finally:
        for handler in logger.handlers:
            handler.close()
