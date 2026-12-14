
import logging

from orchestration.pipeline_config import PIPELINE_LOG_DIR


def create_pipeline_logger():

    PIPELINE_LOG_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    logger = logging.getLogger("SupplyChain360Pipeline")

    logger.setLevel(logging.INFO)
    logger.handlers.clear()

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )

    console_handler = logging.StreamHandler()

    console_handler.setFormatter(formatter)

    logger.addHandler(console_handler)

    return logger


def get_layer_log_path(layer_name):

    PIPELINE_LOG_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    return PIPELINE_LOG_DIR / f"{layer_name.lower()}.log"
