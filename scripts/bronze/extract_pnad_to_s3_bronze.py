import argparse
import logging
import os
import sys
from urllib.parse import urljoin

import boto3
import requests
from dotenv import load_dotenv
from mypy_boto3_s3.client import S3Client
from requests.sessions import Session

from scripts.common.logging_utils import setup_logging
from scripts.common.s3_utils import load_yaml_from_s3, write_file_content_to_s3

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


def process_month(
    year: str,
    month: str,
    session: Session,
    config: dict,
    s3_bucket: str,
    s3_client: S3Client,
) -> None:
    """Orquestra o processo de ingestão para um único mês.

    Constrói as URLs de origem e as chaves S3 de destino a partir da configuração,
    chama as funções de download e upload para cada tipo de arquivo (microdados e glossário).

    Args:
        year (str): O ano a ser processado (ex: "2020").
        month (str): O mês a ser processado (ex: "07").
        session (Session): O objeto 'requests.Session' para os downloads.
        config (dict): O dicionário de configuração carregado do config.yaml.
        s3_bucket (str): O nome do bucket S3.
        s3_client (S3Client): O cliente boto3 S3 já inicializado.

    Returns:
        None
    """
    base_url = config["source_data"]["ibge_base_url"]
    bronze_base_path = config["data_lake"]["bronze"]["base"]

    logging.info(f"Processando mês: {month}/{year}")

    for file_type, settings in config["source_data"]["file_types"].items():
        filename = settings["filename_template"].format(year=year, month=month)
        source_path = settings["source_path_template"].format(filename=filename)
        source_url = urljoin(base_url, source_path)

        s3_key = f"{bronze_base_path}{file_type}/year={year}/month={month}/{filename}"

        if file_bytes := download_file_to_memory(source_url, session):
            try:
                write_file_content_to_s3(
                    bucket=s3_bucket,
                    key=s3_key,
                    s3_client=s3_client,
                    content=file_bytes,
                )
                logging.info(f"Sucesso na ingestão de '{filename}'")
            except Exception as e:
                logging.error(f"Falha na ingestão de '{filename}': {e}")


def main() -> None:
    """Ponto de entrada principal do pipeline de ingestão para a camada Bronze"""
    setup_logging()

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
    parser.add_argument(
        "--config",
        type=str,
        required=True,
        help="Caminho do arquivo YAML de configuração no S3.",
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
    config = load_yaml_from_s3(s3_bucket, args.config, s3_client)

    with requests.Session() as session:
        logging.info("Iniciando pipeline de ingestão...")
        for year in args.years:
            for month in args.months:
                process_month(
                    year=year,
                    month=month,
                    session=session,
                    config=config,
                    s3_bucket=s3_bucket,
                    s3_client=s3_client,
                )

    logging.info("Pipeline concluído com sucesso.")


if __name__ == "__main__":
    main()
