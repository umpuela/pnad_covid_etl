import io
import json
import logging

import pandas as pd
import yaml
from mypy_boto3_s3.client import S3Client


def read_s3_file_content(bucket: str, key: str, s3_client: S3Client) -> bytes:
    """Lê o conteúdo binário de um arquivo a partir de um bucket e chave S3.

    Args:
        bucket (str): O nome do bucket S3 de onde ler o arquivo.
        key (str): A chave (caminho completo) do arquivo dentro do bucket.
        s3_client (S3Client): Uma instância do cliente Boto3 S3 já inicializada.

    Returns:
        bytes: O conteúdo binário do arquivo.

    Raises:
        Exception: Relança qualquer exceção que ocorra durante a chamada à API da AWS.
    """
    logging.info(f"Lendo conteúdo de: s3://{bucket}/{key}")
    try:
        obj = s3_client.get_object(Bucket=bucket, Key=key)
        return obj["Body"].read()
    except Exception as e:
        logging.error(f"Falha ao ler o arquivo s3://{bucket}/{key}")
        raise e


def write_file_content_to_s3(
    bucket: str,
    key: str,
    content: bytes,
    s3_client: S3Client,
    content_type: str = "application/octet-stream",
) -> None:
    """Escreve conteúdo binário (bytes) em uma chave específica no S3.

    Args:
        bucket (str): O nome do bucket S3 onde o arquivo será escrito.
        key (str): A chave (caminho completo) para o novo arquivo.
        content (bytes): O conteúdo binário a ser salvo.
        s3_client (S3Client): Uma instância do cliente Boto3 S3.
        content_type (str, optional): O tipo de conteúdo (MIME type) do arquivo.
            O padrão é "application/octet-stream".

    Returns:
        None

    Raises:
        Exception: Relança qualquer exceção que ocorra durante a chamada à API da AWS.
    """
    logging.info(f"Escrevendo conteúdo em: s3://{bucket}/{key}")
    try:
        s3_client.put_object(
            Bucket=bucket, Key=key, Body=content, ContentType=content_type
        )
    except Exception as e:
        logging.error(f"Falha ao escrever o arquivo s3://{bucket}/{key}")
        raise e


def load_yaml_from_s3(bucket: str, key: str, s3_client: S3Client) -> dict:
    """Carrega e parseia um arquivo YAML a partir do S3.

    A função lê o conteúdo de um arquivo no S3 e utiliza a biblioteca PyYAML
    para convertê-lo em um dicionário Python.

    Args:
        bucket (str): O nome do bucket S3 que contém o arquivo.
        key (str): A chave (caminho completo) do arquivo YAML.
        s3_client (S3Client): Uma instância do cliente Boto3 S3.

    Returns:
        dict: Um dicionário Python representando o conteúdo do arquivo YAML.
    """
    content_bytes = read_s3_file_content(bucket, key, s3_client)
    return yaml.safe_load(content_bytes)


def load_sql_from_s3(bucket: str, key: str, s3_client: S3Client) -> str:
    """Carrega o conteúdo de um arquivo SQL a partir do S3 como uma string.

    Args:
        bucket (str): O nome do bucket S3 que contém o arquivo.
        key (str): A chave (caminho completo) do arquivo SQL.
        s3_client (S3Client): Uma instância do cliente Boto3 S3.

    Returns:
        str: O conteúdo do arquivo decodificado como uma string UTF-8.
    """
    content_bytes = read_s3_file_content(bucket, key, s3_client)
    return content_bytes.decode("utf-8")


def load_json_from_s3(bucket: str, key: str, s3_client: S3Client) -> dict:
    """Carrega e parseia um arquivo JSON a partir do S3.

    A função lê o conteúdo de um arquivo no S3, o decodifica de UTF-8 e o
    converte de uma string JSON para um dicionário Python.

    Args:
        bucket (str): O nome do bucket S3 que contém o arquivo.
        key (str): A chave (caminho completo) do arquivo JSON.
        s3_client (S3Client): Uma instância do cliente Boto3 S3.

    Returns:
        dict: Um dicionário Python representando o conteúdo do arquivo JSON.
    """
    content_bytes = read_s3_file_content(bucket, key, s3_client)
    return json.loads(content_bytes.decode("utf-8"))


def save_json_to_s3(data: dict, bucket: str, key: str, s3_client: S3Client) -> None:
    """Converte um dicionário para JSON e o salva no S3.

    A função serializa um dicionário Python para uma string JSON formatada,
    a codifica para bytes em UTF-8 e a escreve em um local no S3.

    Args:
        data (dict): O dicionário Python a ser salvo.
        bucket (str): O nome do bucket S3 de destino.
        key (str): A chave (caminho completo) do arquivo a ser criado.
        s3_client (S3Client): Uma instância do cliente Boto3 S3.

    Returns:
        None
    """
    json_bytes = json.dumps(data, indent=2, ensure_ascii=False).encode("utf-8")
    write_file_content_to_s3(
        bucket, key, json_bytes, s3_client, content_type="application/json"
    )


def read_excel_from_s3(
    bucket: str, key: str, s3_client: S3Client, **kwargs
) -> pd.DataFrame:
    """Lê um arquivo Excel do S3 e o carrega em um DataFrame do Pandas.

    Esta função lida com o download do conteúdo do Excel para a memória e o
    carrega diretamente em um DataFrame, evitando a necessidade de salvar
    um arquivo temporário.

    Args:
        bucket (str): O nome do bucket S3 que contém o arquivo.
        key (str): A chave (caminho completo) do arquivo Excel (.xls, .xlsx).
        s3_client (S3Client): Uma instância do cliente Boto3 S3.
        **kwargs: Argumentos opcionais a serem passados para a função `pandas.read_excel`
            (ex: sheet_name="Aba1", skiprows=2, header=None).

    Returns:
        pd.DataFrame: Um DataFrame do Pandas com os dados do arquivo Excel.
    """
    excel_bytes = read_s3_file_content(bucket, key, s3_client)
    return pd.read_excel(io.BytesIO(excel_bytes), **kwargs)


def list_files_in_s3(
    bucket: str, prefix: str, s3_client: S3Client, suffix: str = ""
) -> list[str]:
    """Lista as chaves de arquivos em um prefixo S3 que terminam com um sufixo.

    A função utiliza o paginador do Boto3 para lidar eficientemente com um
    grande número de objetos, retornando uma lista de caminhos S3 completos.

    Args:
        bucket (str): O nome do bucket S3 a ser pesquisado.
        prefix (str): O prefixo (caminho da pasta) a ser listado.
        s3_client (S3Client): Uma instância do cliente Boto3 S3.
        suffix (str, optional): Um sufixo de arquivo opcional para filtrar os
            resultados (ex: ".csv", ".json"). A verificação é case-insensitive.
            Se vazio, lista todos os arquivos.

    Returns:
        list[str]: Uma lista de caminhos S3 completos (ex: "s3://bucket/key")
            para os arquivos encontrados.
    """
    paginator = s3_client.get_paginator("list_objects_v2")
    pages = paginator.paginate(Bucket=bucket, Prefix=prefix)

    all_keys = [
        obj.get("Key", "")
        for page in pages
        for obj in page.get("Contents", [])
        if obj.get("Key", "").lower().endswith(suffix.lower())
    ]
    return [key for key in all_keys]


def construct_s3_path(bucket: str, key: str | None = None, protocol: str = "s3") -> str:
    """
    Constrói um caminho S3 completo a partir de um bucket e uma chave.

    Args:
        bucket (str): O nome do bucket S3.
        key (str, optional): A chave (caminho completo) do objeto dentro do bucket.
            Se None, retorna apenas o caminho do bucket.
        protocol (str, optional): O protocolo a ser usado (ex: 's3', 's3a').
            O padrão é 's3'.

    Returns:
        str: O caminho S3 completo e formatado.
             Exemplo: "s3://meu-bucket/minha-chave"
    """
    if not bucket:
        raise ValueError("O parâmetro 'bucket' não pode ser vazio.")

    clean_bucket = bucket.strip("/")
    if key:
        clean_key = key.strip("/")
        return f"{protocol}://{clean_bucket}/{clean_key}"
    return f"{protocol}://{clean_bucket}"
