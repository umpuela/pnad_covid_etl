# Este script é projetado para ser executado em um ambiente AWS Glue (PySpark)

# =============================================================
# IMPORTAÇÕES
# =============================================================

import logging
import unicodedata

import boto3
from common.glue_utils import (
    init_glue,
    read_from_catalog,
    write_dataframe_to_rds,
    write_spark_dataframe,
)
from common.logging_utils import setup_logging
from common.s3_utils import (
    construct_s3_path,
    load_json_from_s3,
    load_sql_from_s3,
    load_yaml_from_s3,
)
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, concat, expr, lpad, udf
from pyspark.sql.types import StringType

# =============================================================
# FUNÇÕES AUXILIARES
# =============================================================


def create_temp_view(df: DataFrame, view_name: str = "pnad_silver_view") -> None:
    """
    Cria uma visualização temporária a partir de um DataFrame
    para que possa ser consultada com Spark SQL.

    Args:
        df (DataFrame): O DataFrame a ser registrado como uma view.
        view_name (str): O nome da view a ser criada. Por padrão, será "pnad_silver_view".
    """
    df.createOrReplaceTempView(view_name)


def run_sql_query(query: str, spark_session: SparkSession) -> DataFrame:
    """Executa uma query SQL e retorna um DataFrame.

    Args:
        query (str): A consulta SQL a ser executada.
    """
    return spark_session.sql(query)


def remove_accent(text: str) -> str | None:
    """Remove acentos de uma string, normalizando-a.

    Args:
        text (str): A string de entrada que pode conter acentos.

    Returns:
        str: A string resultante sem acentuação, ou None se a entrada
            for None.
    """
    if text is None:
        return None

    nfkd_form = unicodedata.normalize("NFD", text)

    return "".join([c for c in nfkd_form if not unicodedata.combining(c)])


def create_label_map(
    glossary: dict, name_prefix: str, description_prefix: str
) -> dict[str, str]:
    """
    Cria um dicionário de mapeamento de nomes de colunas para rótulos legíveis.

    A função itera sobre o glossário, filtra as variáveis com base no prefixo
    do nome da coluna e na camada de origem (Bronze), e limpa a descrição para
    criar um rótulo amigável.

    Args:
        glossary (dict): O dicionário de glossário mestre.
        name_prefix (str): O prefixo do nome da nova variável (ex: 'symptom_').
        description_prefix (str): O prefixo de texto a ser removido da descrição.

    Returns:
        dict[str, str]: Um dicionário mapeando o nome da coluna para seu rótulo limpo.
    """
    label_map = {}
    for details in glossary.values():
        new_name = details.get("new_variable_name")
        description = details.get("description", "")

        if (
            new_name
            and new_name.startswith(name_prefix)
            and details.get("data_layer") == "Bronze"
        ):
            label = (
                description.replace(description_prefix, "")
                .replace("?", "")
                .strip()
                .capitalize()
            )
            label_map[new_name] = label

    return label_map


def create_summary_table(
    df: DataFrame, label_map: dict, dimensions: list[str], spark_session: SparkSession
) -> DataFrame:
    """
    Executa uma transformação 'unpivot' para criar uma tabela de resumo.

    Args:
        df (DataFrame): O DataFrame da camada Silver.
        label_map (dict): Um dicionário mapeando nomes de colunas para rótulos legíveis.
        dimensions (list[str]): Lista de colunas de dimensão para agrupar (ex: ['year', 'month', 'region']).
        spark_session (SparkSession): A sessão Spark atual.

    Returns:
        DataFrame: Uma tabela agregada com as chaves e as dimensões.
    """
    cols_to_unpivot = list(label_map.keys())
    df_subset = df.select(*dimensions, *cols_to_unpivot)

    stack_expr_parts = [f"'{col_name}', `{col_name}`" for col_name in cols_to_unpivot]
    stack_expr = f"stack({len(cols_to_unpivot)}, {', '.join(stack_expr_parts)}) as (variable_name, value)"

    df_long = df_subset.select(*dimensions, expr(stack_expr))

    df_agg = (
        df_long.filter(col("value") == "Sim")
        .groupBy(*dimensions, "variable_name")
        .count()
    )

    map_df = spark_session.createDataFrame(
        list(label_map.items()), ["variable_name", "description"]
    )
    df_with_desc = df_agg.join(map_df, "variable_name")

    remove_accent_udf = udf(remove_accent, StringType())
    df_with_keys = df_with_desc.withColumn(
        "month_key", concat(col("year"), lpad(col("month"), 2, "0"))
    ).withColumn("location_key", remove_accent_udf(col("state")))

    final_cols = ["month_key", "location_key"] + dimensions + ["description", "count"]

    return df_with_keys.select(*final_cols)


# =============================================================
# FUNÇÃO PRINCIPAL
# =============================================================


def main() -> None:
    """
    Ponto de entrada principal e orquestrador do Job ETL Silver para Gold.
    """
    setup_logging()
    logging.info("Iniciando Job de transformação PNAD Silver para Gold.")

    _, glue_context, args, spark, job = init_glue(
        "S3_BUCKET_NAME", "CONFIG_FILE_KEY", "SQL_FILE_KEY"
    )

    s3_bucket = args["S3_BUCKET_NAME"]
    config_file_key = args["CONFIG_FILE_KEY"]
    sql_file_key = args["SQL_FILE_KEY"]

    s3_client = boto3.client("s3", region_name=args.get("REGION"))
    config = load_yaml_from_s3(s3_bucket, config_file_key, s3_client)
    sql_query = load_sql_from_s3(s3_bucket, sql_file_key, s3_client)

    gold_path_reports = construct_s3_path(
        s3_bucket, config["data_lake"]["gold"]["reports"]
    )
    db_glue_catalog = config["glue"]["database"]
    table_glue_catalog = config["glue"]["silver_table"]
    db_sql_server = config["serving_layer"]["database"]
    table_month = config["serving_layer"]["table_month"]
    table_symptoms = config["serving_layer"]["table_symptoms"]
    table_action = config["serving_layer"]["table_action"]
    table_location = config["serving_layer"]["table_location"]
    table_dim_time = config["serving_layer"]["table_dim_time"]
    table_dim_location = config["serving_layer"]["table_dim_location"]
    glue_connection_name = config["serving_layer"]["rds_connection"]

    silver_key_glossary = config["data_lake"]["silver"]["glossary_filename"]
    glossary = load_json_from_s3(s3_bucket, silver_key_glossary, s3_client)

    logging.info("Lendo tabelas da camada Silver do Data Catalog.")
    df_silver = read_from_catalog(
        glue_context=glue_context,
        database=db_glue_catalog,
        table_name=table_glue_catalog,
    )

    logging.info("Preparando mapas de rótulos a partir do glossário.")
    symptom_label_map = create_label_map(
        glossary=glossary,
        name_prefix="symptom_",
        description_prefix="Na semana passada teve ",
    )

    action_label_map = create_label_map(
        glossary=glossary,
        name_prefix="action_",
        description_prefix="Providência tomada para recuperar dos sintomas foi ",
    )

    location_label_map = create_label_map(
        glossary=glossary,
        name_prefix="location_",
        description_prefix="Local que buscou atendimento foi ",
    )

    logging.info("Gerando tabelas agregadas.")
    dimensions_to_group_by = ["year", "month", "month_name", "region", "state"]
    df_gold_symptoms = create_summary_table(
        df=df_silver,
        label_map=symptom_label_map,
        dimensions=dimensions_to_group_by,
        spark_session=spark,
    )
    df_gold_actions = create_summary_table(
        df=df_silver,
        label_map=action_label_map,
        dimensions=dimensions_to_group_by,
        spark_session=spark,
    )
    df_gold_locations = create_summary_table(
        df=df_silver,
        label_map=location_label_map,
        dimensions=dimensions_to_group_by,
        spark_session=spark,
    )

    create_temp_view(df_silver)
    df_gold_overview = run_sql_query(sql_query, spark_session=spark)
    remove_accent_udf = udf(remove_accent, StringType())
    df_gold_overview = df_gold_overview.withColumn(
        "month_key", concat(col("year"), lpad(col("month"), 2, "0"))
    ).withColumn("location_key", remove_accent_udf(col("state")))

    logging.info("Criando tabelas de dimensão.")
    dim_time = df_silver.select("year", "month", "month_name").distinct()
    dim_time = dim_time.withColumn(
        "month_key", concat(col("year"), lpad(col("month"), 2, "0"))
    ).orderBy("year", "month")

    dim_location = df_silver.select("region", "state").distinct()
    dim_location = dim_location.withColumn(
        "location_key", remove_accent_udf(col("state"))
    )

    logging.info("Escrevendo as tabelas na camada Gold e no SQL Server.")
    write_spark_dataframe(
        df=dim_time,
        path=f"{gold_path_reports}/dim_time",
        mode="overwrite",
        file_format="parquet",
        num_output_files=1,
    )

    write_spark_dataframe(
        df=dim_location,
        path=f"{gold_path_reports}/dim_location",
        mode="overwrite",
        file_format="parquet",
        num_output_files=1,
    )

    write_spark_dataframe(
        df=df_gold_overview,
        path=f"{gold_path_reports}/monthly_summary/",
        mode="overwrite",
        file_format="parquet",
        num_output_files=1,
    )

    write_spark_dataframe(
        df=df_gold_symptoms,
        path=f"{gold_path_reports}/symptom_summary/",
        mode="overwrite",
        file_format="parquet",
        num_output_files=1,
    )

    write_spark_dataframe(
        df=df_gold_actions,
        path=f"{gold_path_reports}/action_summary/",
        mode="overwrite",
        file_format="parquet",
        num_output_files=1,
    )

    write_spark_dataframe(
        df=df_gold_locations,
        path=f"{gold_path_reports}/location_summary/",
        mode="overwrite",
        file_format="parquet",
        num_output_files=1,
    )

    write_dataframe_to_rds(
        glue_context=glue_context,
        df=dim_time,
        db_name=db_sql_server,
        table_name=table_dim_time,
        connection_name=glue_connection_name,
    )

    write_dataframe_to_rds(
        glue_context=glue_context,
        df=dim_location,
        db_name=db_sql_server,
        table_name=table_dim_location,
        connection_name=glue_connection_name,
    )

    write_dataframe_to_rds(
        glue_context=glue_context,
        df=df_gold_overview,
        db_name=db_sql_server,
        table_name=table_month,
        connection_name=glue_connection_name,
    )

    write_dataframe_to_rds(
        glue_context=glue_context,
        df=df_gold_symptoms,
        db_name=db_sql_server,
        table_name=table_symptoms,
        connection_name=glue_connection_name,
    )

    write_dataframe_to_rds(
        glue_context=glue_context,
        df=df_gold_actions,
        db_name=db_sql_server,
        table_name=table_action,
        connection_name=glue_connection_name,
    )

    write_dataframe_to_rds(
        glue_context=glue_context,
        df=df_gold_locations,
        db_name=db_sql_server,
        table_name=table_location,
        connection_name=glue_connection_name,
    )

    logging.info("Job concluído com sucesso.")
    job.commit()


if __name__ == "__main__":
    main()
