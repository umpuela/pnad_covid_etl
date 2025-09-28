import io
import json
import logging
import os
import sys

import boto3
import pandas as pd
from botocore.exceptions import ClientError
from dotenv import load_dotenv
from mypy_boto3_s3.client import S3Client

from src.common.config_utils import load_config
from src.common.glossary_definitions import derived_variables
from src.common.logging_utils import setup_logging
from src.common.models import GlossaryEntry

load_dotenv()


def list_glossary_files(s3_client: S3Client, bucket: str, prefix: str) -> list[str]:
    """Lista as chaves de todos os arquivos de glossário na camada Bronze do S3.

    Args:
        s3_client (S3Client): O cliente boto3 S3 já inicializado.
        bucket (str): O nome do bucket S3.
        prefix (str): O prefixo (caminho) onde os arquivos de glossário estão.

    Returns:
        list[str]: Uma lista de chaves S3 correspondentes a arquivos .xls.
    """
    response = s3_client.list_objects_v2(Bucket=bucket, Prefix=prefix)
    if "Contents" not in response:
        logging.warning(
            f"Nenhum arquivo de glossário encontrado em s3://{bucket}/{prefix}"
        )
        return []

    return [
        obj.get("Key", "")
        for obj in response.get("Contents", [])
        if obj.get("Key", "").lower().endswith(".xls")
    ]


def expand_range_months(
    df: pd.DataFrame, month_map: dict[int, str], var_code_month: str = "V1013"
) -> pd.DataFrame:
    """Expande faixas de valores de meses (ex: '01 a 12') em mapeamentos individuais.

    Esta função procura por variáveis que descrevem meses como uma faixa e as substitui
    por linhas individuais para cada mês, tornando o glossário mais útil em junções.

    Args:
        df (pd.DataFrame): O DataFrame do glossário a ser processado.
        month_map (dict[int, str]): Um dicionário mapeando o número do mês ao nome.
        var_code_month (str): O código da variável de mês a ser procurada.

    Returns:
        pd.DataFrame: O DataFrame com as linhas de faixa substituídas pelas linhas individuais.
    """
    month_range_row = df[df["original_variable_code"] == var_code_month]

    if not month_range_row.empty:
        row_index_to_drop = month_range_row.index
        question_desc = month_range_row.iloc[0]["question_description"]

        new_rows = [
            {
                "original_variable_code": var_code_month,
                "question_description": question_desc,
                "value_code": str(month_num),
                "value_description": month_name,
            }
            for month_num, month_name in month_map.items()
        ]

        df_new_rows = pd.DataFrame(new_rows)
        df = df.drop(row_index_to_drop)
        df = pd.concat([df, df_new_rows], ignore_index=True)

    return df


def parse_glossary_dataframe(
    df: pd.DataFrame, column_rename_map: dict[str, str]
) -> dict[str, GlossaryEntry]:
    """Converte um DataFrame de glossário limpo em um dicionário estruturado.

    Esta função agrupa o DataFrame por variável, cria um dicionário aninhado
    para os mapeamentos de valores e enriquece com o novo nome da variável.

    Args:
        df (pd.DataFrame): O DataFrame já limpo e pré-processado.
        column_rename_map (dict[str, str]): Dicionário para mapear códigos
            de variáveis originais para os novos nomes em inglês.

    Returns:
        dict[str, GlossaryEntry]: O dicionário final do glossário,
            pronto para ser convertido para JSON.
    """
    logging.info("Agrupando o DataFrame para criar a estrutura JSON.")

    df_not_applicable = df[df["value_code"].isna()].copy()
    df_remaining = df[df["value_code"].notna()].copy()
    df_remaining["numeric_code"] = pd.to_numeric(
        df_remaining["value_code"], errors="coerce"
    )
    df_valid_mappings = df_remaining.dropna(
        subset=["numeric_code", "value_description"]
    )
    df_valid_mappings.loc[:, "value_code"] = (
        df_valid_mappings["numeric_code"].astype(int).astype(str)
    )

    df_final = pd.concat([df_valid_mappings, df_not_applicable], ignore_index=True)

    value_mappings = (
        df_final.dropna(subset="value_description")
        .groupby("original_variable_code")[["value_code", "value_description"]]
        .apply(lambda x: x.set_index("value_code")["value_description"].to_dict())
        .rename("values")
    )

    variable_descriptions = (
        df[["original_variable_code", "question_description"]]
        .drop_duplicates()
        .set_index("original_variable_code")
    )

    df_merged = variable_descriptions.join(value_mappings)

    glossary_dict: dict[str, GlossaryEntry] = {}
    for var_code, row in df_merged.iterrows():
        var_code = str(var_code)
        new_name = column_rename_map.get(var_code, None)
        glossary_dict[var_code] = {
            "description": row["question_description"],
            "data_layer": "Bronze",
            "new_variable_name": new_name,
            "source_columns": [],
            "values": row["values"] if isinstance(row["values"], dict) else {},
        }

    return glossary_dict


def process_glossary_file(
    s3_client: S3Client,
    bucket: str,
    key: str,
    excel_sheet_name: str,
    selected_columns: list[str],
    column_rename_map: dict[str, str],
    month_map: dict[int, str],
) -> dict[str, GlossaryEntry]:
    """Orquestra o processo completo para um único arquivo de glossário: download, limpeza e parse.

    Args:
        s3_client (S3Client): O cliente boto3 S3.
        bucket (str): Nome do bucket S3.
        key (str): Chave do arquivo de glossário a ser processado.
        excel_sheet_name (str): Nome da aba na planilha Excel a ser lida.
        selected_columns (list[str]): Lista de códigos de variáveis a serem mantidos.
        column_rename_map (dict[str, str]): Mapa para enriquecer com os novos nomes.
        month_map (dict[str, str]): Mapa para expandir a variável de meses.

    Returns:
        dict[str, GlossaryEntry]: O dicionário de glossário processado a partir do arquivo.
    """
    obj = s3_client.get_object(Bucket=bucket, Key=key)
    df = pd.read_excel(
        io.BytesIO(obj["Body"].read()), sheet_name=excel_sheet_name, skiprows=2
    )

    df.columns = [
        "size",
        "original_variable_code",
        "question_number",
        "question_description",
        "value_code",
        "value_description",
    ]

    cols_to_check_null = [col for col in df.columns if col != "size"]
    mask_part = (df["size"].notna()) & (df[cols_to_check_null].isnull().all(axis=1))
    df_filtered = df[~mask_part].copy()

    df_filtered = df_filtered.drop(["size", "question_number"], axis=1)
    df_filled = df_filtered.assign(
        original_variable_code=df_filtered["original_variable_code"].ffill(),
        question_description=df_filtered["question_description"].ffill(),
    )
    df_trimmed = df_filled.copy()

    for c in df_trimmed[
        ["original_variable_code", "question_description", "value_description"]
    ]:
        df_trimmed[c] = df_trimmed[c].str.strip()

    df_selected = df_trimmed[
        df_trimmed["original_variable_code"].isin(selected_columns)
    ]

    df_expanded = expand_range_months(df_selected, month_map)
    return parse_glossary_dataframe(df_expanded, column_rename_map)


def merge_glossaries(
    master: dict[str, GlossaryEntry], new: dict[str, GlossaryEntry]
) -> dict[str, GlossaryEntry]:
    """Mescla um glossário mensal em um único glossário mestre.

    Adiciona novas variáveis e atualiza os mapeamentos de valores de variáveis
    existentes sem sobrescrever a entrada inteira.

    Args:
        master (dict): O dicionário de glossário mestre que está sendo construído.
        new (dict): O novo dicionário de glossário mensal a ser mesclado.

    Returns:
        dict: O dicionário mestre atualizado.
    """
    for var_code, details in new.items():
        if var_code not in master:
            master[var_code] = details
        elif details.get("values"):
            master[var_code]["values"].update(details["values"])
    return master


def main() -> None:
    """Ponto de entrada principal para o ETL de consolidação do glossário.

    Este script lista todos os glossários da camada Bronze, processa cada um,
    consolida-os em um dicionário mestre e salva o resultado como um único
    arquivo JSON na camada Silver.
    """
    setup_logging()
    config = load_config()

    bronze_prefix = f"{config['s3_paths']['bronze_base']}glossary/"
    excel_sheet_name = config["source_data"]["file_types"]["glossary"][
        "source_sheet_name"
    ]
    silver_glossary_key = config["s3_paths"]["silver_glossary_master"]
    column_rename_map = config["pnad_variables"]["rename_mapping"]
    selected_columns = config["pnad_variables"]["select_raw_columns"]
    month_map = config["month_map"]

    s3_bucket = os.getenv("S3_BUCKET_NAME")
    aws_region = os.getenv("AWS_REGION")

    if not s3_bucket or not aws_region:
        logging.critical(
            "Variáveis de ambiente 'S3_BUCKET_NAME' e 'AWS_REGION' devem ser definidas."
        )
        sys.exit(1)

    s3_client: S3Client = boto3.client("s3", region_name=aws_region)
    logging.info("Iniciando o ETL do glossário.")

    master_glossary_from_ibge: dict[str, GlossaryEntry] = {}

    try:
        glossary_keys = list_glossary_files(s3_client, s3_bucket, bronze_prefix)
        logging.info(
            f"Encontrados {len(glossary_keys)} arquivos de glossário para processar."
        )

        for key in glossary_keys:
            logging.info(f"Processando arquivo: {key}")
            monthly_glossary = process_glossary_file(
                s3_client,
                s3_bucket,
                key,
                excel_sheet_name,
                selected_columns,
                column_rename_map,
                month_map,
            )
            master_glossary_from_ibge = merge_glossaries(
                master_glossary_from_ibge, monthly_glossary
            )

        logging.info("Carregando definições de colunas de engenharia de atributos...")
        final_master_glossary = master_glossary_from_ibge
        final_master_glossary.update(derived_variables)

        if not final_master_glossary:
            logging.warning("Glossário mestre está vazio. Nenhum arquivo será salvo.")
            return

        logging.info(
            f"Enviando glossário JSON para s3://{s3_bucket}/{silver_glossary_key}"
        )
        s3_client.put_object(
            Bucket=s3_bucket,
            Key=silver_glossary_key,
            Body=json.dumps(final_master_glossary, indent=2, ensure_ascii=False),
            ContentType="application/json",
        )
        logging.info("ETL do glossário concluído com sucesso!")

    except ClientError as e:
        logging.error(f"Erro da AWS: {e}", exc_info=True)
        sys.exit(1)
    except Exception as e:
        logging.error(f"Ocorreu um erro inesperado: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
