import logging


def setup_logging(level: int = logging.INFO) -> None:
    """Configura o logging básico para a aplicação.

    Esta função estabelece um formato padrão
    e um nível de log para a execução do script, enviando as
    mensagens para o console (saída padrão).

    Args:
        level (int, optional): O nível mínimo de log a ser exibido,
            usando as constantes do módulo logging (ex: logging.INFO,
            logging.DEBUG). O padrão é logging.INFO.

    Returns:
        None
    """
    logging.basicConfig(
        level=level,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
