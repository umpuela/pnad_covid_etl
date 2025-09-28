import logging
import sys

import yaml


def load_config(path: str = "config.yaml") -> dict:
    """Carrega e valida um arquivo de configuração no formato YAML
    a partir de um caminho local.

    Esta função carrega configurações dos arquivos do PNAD-Covid19.
    Ela é projetada para falhar de forma explícita e encerrar o programa
    se o arquivo de configuração essencial não for encontrado ou estiver malformado.

    Args:
        path (str, optional): O caminho para o arquivo de configuração.
            O padrão é "config.yaml".

    Returns:
        dict: O conteúdo do arquivo YAML parseado como um dicionário Python.

    Raises:
        SystemExit: Se o arquivo especificado em 'path' não for encontrado
            ou se houver um erro de sintaxe no arquivo YAML.
    """
    try:
        with open(path, "r", encoding="utf-8") as f:
            return yaml.safe_load(f)
    except FileNotFoundError:
        logging.critical(f"Arquivo de configuração {path} não encontrado.")
        sys.exit(1)
    except yaml.YAMLError as e:
        logging.critical(f"Erro ao ler o arquivo YAML: {e}")
        sys.exit(1)
