import logging

import pytest

from de_fomc_media_stocks_databricks.logging_setup import configure_logging


@pytest.mark.usefixtures("restore_root_logger")
def test_sets_root_level_and_format(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("WARNING")

    assert logging.getLogger().level == logging.WARNING
    logging.getLogger("demo").warning("hello")
    assert "WARNING demo: hello" in capsys.readouterr().err
