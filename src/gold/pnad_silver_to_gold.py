# Este script é projetado para ser executado em um ambiente AWS Glue (PySpark)

# =============================================================
# IMPORTAÇÕES
# =============================================================

import logging
import sys

import boto3
from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import DataFrame, SparkSession

from common.config_utils import load_config
from common.logging_utils import setup_logging

# =============================================================
# VARIÁVEIS GLOBAIS
# =============================================================

SQL_QUERY = """
WITH base_flags AS (
    SELECT
        year,
        month,
        month_name,
        region,
        state,
        household_location_type,
        gender,
        race,
        income_bracket,
        education_level,
        age_group,
        contact_restriction_level,
        has_covid,
        
        CASE
            WHEN has_any_symptom = TRUE
            THEN 1
            ELSE 0
        END AS has_symptom_flag,
        CASE
            WHEN is_risk_group = TRUE
            THEN 1
            ELSE 0
        END AS is_risk_group_flag,
        CASE
            WHEN has_any_symptom = TRUE AND sought_healthcare = 'Sim'
            THEN 1
            ELSE 0
        END AS sought_healthcare_flag,
        CASE
            WHEN was_tested_for_covid = 'Sim'
            THEN 1
            ELSE 0
        END AS was_tested_for_covid_flag,
        CASE
            WHEN has_covid = TRUE
            THEN 1
            ELSE 0
        END AS has_covid_flag,
        CASE
            WHEN received_emergency_aid = 'Sim'
            THEN 1
            ELSE 0
        END AS received_emergency_aid_flag,
        CASE
            WHEN worked_last_week = 'Sim'
            THEN 1
            ELSE 0
        END AS worked_last_week_flag,
        CASE
            WHEN is_remote_work = 'Sim'
            THEN 1
            ELSE 0
        END AS is_remote_work_flag,
        CASE
            WHEN has_health_insurance = 'Sim'
            THEN 1
            ELSE 0
        END AS has_health_insurance_flag,
        CASE
            WHEN was_away_from_work = 'Sim'
            THEN 1
            ELSE 0
        END AS was_away_from_work_flag,
        symptom_count
    FROM
        pnad_silver_view
)

SELECT
    year,
    month,
    month_name,
    region,
    state,
    household_location_type,
    gender,
    race,
    income_bracket,
    education_level,
    age_group,
    contact_restriction_level,
    has_covid,

    COUNT(*) AS total_interviewed,
    SUM(has_symptom_flag) AS symptomatic_count,
    SUM(is_risk_group_flag) AS is_risk_group_count,
    SUM(sought_healthcare_flag) AS sought_healthcare_count,
    SUM(has_health_insurance_flag) AS has_health_insurance_count,
    SUM(symptom_count) AS total_symptoms_in_group,
    SUM(was_tested_for_covid_flag) AS was_tested_for_covid_count,
    SUM(has_covid_flag) AS has_covid_count,
    SUM(received_emergency_aid_flag) AS received_emergency_aid_count,
    SUM(worked_last_week_flag) AS worked_last_week_count,
    SUM(is_remote_work_flag) AS is_remote_work_count,
    SUM(was_away_from_work_flag) AS was_away_from_work_count
FROM
    base_flags
GROUP BY
    year, month, month_name, region, state, household_location_type, gender, race, income_bracket, education_level, age_group, contact_restriction_level, has_covid;
"""

# =============================================================
# FUNÇÕES AUXILIARES
# =============================================================


def read_silver_microdata(
    glue_context: GlueContext, database_name: str, table_name: str
) -> DataFrame:
    """
    Lê uma tabela da camada Silver a partir do AWS Glue Data Catalog.

    Args:
        database_name (str): O nome do banco de dados no Glue Data Catalog.
        table_name (str): O nome da tabela no Glue Data Catalog.

    Returns:
        DataFrame: Um DataFrame Spark contendo os dados da tabela, incluindo
            as colunas de partição.
    """
    dyf_silver = glue_context.create_dynamic_frame.from_catalog(
        database=database_name,
        table_name=table_name,
        transformation_ctx=f"load_{table_name}",
    )

    return dyf_silver.toDF()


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


def write_data_to_s3(df: DataFrame, path: str, mode: str) -> None:
    """Escreve um DataFrame em formato Parquet no S3.

    Função utilitária genérica para encapsular a lógica de escrita de dados,
    permitindo a especificação do modo de escrita.

    Args:
        df (DataFrame): O DataFrame a ser salvo.
        path (str): O caminho de destino no S3.
        mode (str): O modo de escrita do Spark (ex: 'overwrite', 'append').
    """
    df.write.mode(mode).parquet(path)


def write_dataframe_to_rds(
    glue_context: GlueContext,
    df: DataFrame,
    db_name: str,
    table_name: str,
    connection_name: str,
) -> None:
    """
    Converte um DataFrame Spark para um DynamicFrame e o escreve em um
    banco de dados relacional usando uma Conexão do Glue.

    Args:
        glue_context (GlueContext): O contexto do Glue da execução do job.
        df (DataFrame): O DataFrame final da camada Gold a ser salvo.
        db_name (str): O nome do banco de dados dentro da instância do PostgreSQL.
        table_name (str): O nome da tabela de destino.
        connection_name (str): O nome da Conexão do Glue criada no console.
    """
    if df.rdd.isEmpty():
        logging.warning(
            f"O DataFrame para a tabela '{table_name}' está vazio. Escrita ignorada."
        )
        return

    dynamic_frame = DynamicFrame.fromDF(df, glue_context, "dynamic_frame")

    glue_context.write_dynamic_frame.from_jdbc_conf(
        frame=dynamic_frame,
        catalog_connection=connection_name,
        connection_options={"database": db_name, "dbtable": table_name},
        transformation_ctx="write_to_rds",
    )


# =============================================================
# FUNÇÕES PRINCIPAL
# =============================================================


def main() -> None:
    """
    Ponto de entrada principal e orquestrador do Job ETL Silver para Gold.
    """
    logging.info("Iniciando Job de transformação PNAD Silver para Gold.")

    # inicialização do glue e spark
    args = getResolvedOptions(
        sys.argv, ["JOB_NAME", "S3_BUCKET_NAME", "CONFIG_FILE_KEY"]
    )
    sc = SparkContext()
    glueContext = GlueContext(sc)
    spark = glueContext.spark_session
    job = Job(glueContext)
    job.init(args["JOB_NAME"], args)

    s3_bucket = args["S3_BUCKET_NAME"]
    config_file_key = args["CONFIG_FILE_KEY"]

    # Baixa o arquivo de configuração do S3 para o ambiente temporário do Glue
    s3 = boto3.client("s3")
    local_config_path = "/tmp/config.yaml"
    s3.download_file(s3_bucket, config_file_key, local_config_path)

    # Carrega a configuração a partir do arquivo local que acabamos de baixar
    config = load_config(local_config_path)
    setup_logging()

    db_glue_catalog = config["gold_pipeline"]["glue_catalog_db"]
    table_glue_catalog = config["gold_pipeline"]["glue_catalog_table"]
    gold_path_reports = f"s3://{s3_bucket}/{config['s3_paths']['gold_reports']}"
    db_sql_server = config["gold_pipeline"]["serving_layer"]["db_name"]
    table_sql_server = config["gold_pipeline"]["serving_layer"]["table_name"]
    glue_connection_name = config["gold_pipeline"]["serving_layer"][
        "glue_connection_name"
    ]

    df_silver = read_silver_microdata(
        glue_context=glueContext,
        database_name=db_glue_catalog,
        table_name=table_glue_catalog,
    )

    create_temp_view(df_silver)

    df_gold_overview = run_sql_query(SQL_QUERY, spark_session=spark)

    logging.info("Escrevendo as tabelas agregadas na camada Gold e no PostgreSQL.")
    write_data_to_s3(
        df=df_gold_overview,
        path=f"{gold_path_reports}/monthly_overview/",
        mode="overwrite",
    )

    write_dataframe_to_rds(
        glue_context=glueContext,
        df=df_gold_overview,
        db_name=db_sql_server,
        table_name=table_sql_server,
        connection_name=glue_connection_name,
    )

    job.commit()
    logging.info("Job concluído com sucesso.")


if __name__ == "__main__":
    main()
