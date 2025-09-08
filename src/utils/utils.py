import logging


def create_file_logger(name: str, log_level: int = logging.INFO) -> logging.Logger:
    """
    Create/configure a logger.
    If root logging isn't configured elsewhere, this sets a simple formatter.
    """
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(
            logging.Formatter("%(asctime)s %(levelname)s %(name)s - %(message)s")
        )
        logger.addHandler(handler)
    logger.setLevel(log_level)
    logger.propagate = False
    return logger
