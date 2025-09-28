import argparse
import logging
import os
import sys
from urllib.parse import urljoin

import boto3
import requests
from botocore.exceptions import ClientError
from dotenv import load_dotenv
from mypy_boto3_s3.client import S3Client
from requests.sessions import Session

from src.common.config_utils import load_config
from src.common.logging_utils import setup_logging

load_dotenv()


def download_file_to_memory(url: str, session: Session) -> bytes | None:
    """Baixa o conteúdo de uma URL e o retorna como um objeto bytes.

    Utiliza uma sessão de 'requests' para performance otimizada em múltiplas chamadas.
    A função é resiliente a erros de HTTP e de conexão.

    Args:
        url (str): A URL do arquivo a ser baixado.
        session (Session): O objeto de sessão 'requests.Session' a ser utilizado.

    Returns:
        Optional[bytes]: O conteúdo do arquivo como um objeto bytes em caso de
            sucesso, ou None em caso de falha no download.
    """
    try:
        with session.get(url, timeout=60) as response:
            response.raise_for_status()
            return response.content
    except requests.exceptions.HTTPError as e:
        logging.error(
            f"HTTP {e.response.status_code}: Falha ao baixar {url}", exc_info=True
        )
        return None
    except requests.exceptions.RequestException as e:
        logging.error(f"Erro de rede ao baixar {url}: {e}", exc_info=True)
        return None
    except Exception as e:
        logging.error(f"Erro inesperado durante download de {url}: {e}", exc_info=True)
        return None


def upload_bytes_to_s3(
    file_bytes: bytes, bucket: str, s3_key: str, s3_client: S3Client
) -> bool:
    """Faz o upload de um objeto em bytes para uma chave específica no AWS S3.

    Args:
        file_bytes (bytes): O conteúdo do arquivo a ser enviado.
        bucket (str): O nome do bucket S3 de destino.
        s3_key (str): O caminho completo (chave) onde o objeto será salvo no S3.
        s3_client (S3Client): O cliente boto3 S3 já inicializado.

    Returns:
        bool: True se o upload for bem-sucedido, False caso contrário.
    """
    try:
        s3_client.put_object(Bucket=bucket, Key=s3_key, Body=file_bytes)
        return True
    except ClientError as e:
        logging.error(f"Erro da AWS ao enviar {s3_key}: {e}", exc_info=True)
        return False
    except Exception as e:
        logging.error(f"Erro inesperado durante upload de {s3_key}: {e}", exc_info=True)
        return False


def process_month(
    year: str,
    month: str,
    s3_client: S3Client,
    s3_bucket: str,
    session: Session,
    config: dict,
) -> None:
    """Orquestra o processo de ingestão para um único mês.

    Constrói as URLs de origem e as chaves S3 de destino a partir da configuração,
    chama as funções de download e upload para cada tipo de arquivo (microdados e glossário).

    Args:
        year (str): O ano a ser processado (ex: "2020").
        month (str): O mês a ser processado (ex: "07").
        s3_client (S3Client): O cliente boto3 S3 já inicializado.
        s3_bucket (str): O nome do bucket S3.
        session (Session): O objeto 'requests.Session' para os downloads.
        config (dict): O dicionário de configuração carregado do config.yaml.

    Returns:
        None
    """
    base_url = config["source_data"]["ibge_base_url"]

    logging.info(f"Processando mês: {month}/{year}")

    for file_type, settings in config["source_data"]["file_types"].items():
        filename = settings["filename_template"].format(year=year, month=month)
        source_path = settings["source_path_template"].format(filename=filename)
        source_url = urljoin(base_url, source_path)

        base_s3_path = config["s3_paths"]["bronze_base"]
        s3_key_template = settings["s3_key_template"].format(
            year=year, month=month, filename=filename
        )
        s3_key = urljoin(base_s3_path, s3_key_template)

        if file_bytes := download_file_to_memory(source_url, session):
            if upload_bytes_to_s3(file_bytes, s3_bucket, s3_key, s3_client):
                logging.info(f"Upload de {file_type} '{filename}' concluído.")


def main() -> None:
    """Ponto de entrada principal do pipeline de ingestão para a camada Bronze"""
    setup_logging()
    config = load_config()

    parser = argparse.ArgumentParser(
        description="Pipeline de ingestão da PNAD COVID-19 para camada Bronze do S3."
    )
    parser.add_argument(
        "--years",
        nargs="+",
        required=True,
        help="Ano(s) para processar (ex: 2020 2021).",
    )
    parser.add_argument(
        "--months",
        nargs="+",
        required=True,
        help="Mês(es) para processar no formato MM (ex: 07 08 09).",
    )
    args = parser.parse_args()

    s3_bucket = os.getenv("S3_BUCKET_NAME")
    aws_region = os.getenv("AWS_REGION")

    if not s3_bucket or not aws_region:
        logging.critical(
            "Variáveis de ambiente 'S3_BUCKET_NAME' e 'AWS_REGION' devem ser definidas."
        )
        sys.exit(1)

    s3_client = boto3.client("s3", region_name=aws_region)

    with requests.Session() as session:
        logging.info("Iniciando pipeline de ingestão...")
        for year in args.years:
            for month in args.months:
                process_month(year, month, s3_client, s3_bucket, session, config)

    logging.info("Pipeline concluído com sucesso.")


if __name__ == "__main__":
    main()
