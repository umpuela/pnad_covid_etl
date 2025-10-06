import logging
import sys

from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.errors.exceptions.base import AnalysisException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType


def init_glue(
    *required_args: str,
) -> tuple[SparkContext, GlueContext, dict, SparkSession, Job]:
    """Inicializa e configura os objetos essenciais para um job AWS Glue.

    Esta função encapsula o código boilerplate padrão para iniciar um job PySpark
    no ambiente AWS Glue. Ela lê os parâmetros do job passados na execução,
    cria os contextos do Spark e do Glue, inicializa a sessão do Spark e o
    objeto do job do Glue.

    Args:
        *required_args (str): Uma sequência de strings, onde cada uma é o
            nome de um parâmetro de job necessário para a execução.

    Returns:
        tuple: Uma tupla contendo os seguintes objetos inicializados:
            - sc (SparkContext): O contexto principal do Spark.
            - args (dict): Um dicionário com os parâmetros do job resolvidos.
            - spark (SparkSession): A sessão do Spark, ponto de entrada para o DataFrame API.
            - job (Job): O objeto do job do Glue, usado para commits e métricas.
    """
    default_args = ["JOB_NAME"]
    all_required_args = list(set(default_args + list(required_args)))

    try:
        args = getResolvedOptions(sys.argv, all_required_args)
    except Exception as e:
        logging.error(
            "Parâmetros necessários não foram fornecidos. Verifique a configuração do Job."
        )
        raise e

    sc = SparkContext()
    glueContext = GlueContext(sc)
    spark = glueContext.spark_session
    job = Job(glueContext)
    job.init(args["JOB_NAME"], args)
    return sc, glueContext, args, spark, job


def read_from_catalog(
    glue_context: GlueContext,
    database: str,
    table_name: str,
    push_down_predicate: str = "",
) -> DataFrame:
    """
    Lê dados de uma tabela AWS Glue Data Catalog e retorna um Spark DataFrame.

    Args:
        glue_context (GlueContext): O GlueContext ativo.
        database (str): O nome do banco de dados no catálogo.
        table_name (str): O nome da tabela no catálogo.
        push_down_predicate (str, optional): Um predicado para filtrar partições na
            fonte, otimizando a leitura (ex: "year='2025' AND month='09'").

    Returns:
        DataFrame: Um DataFrame Spark contendo os dados da tabela.
    """
    df = glue_context.create_dynamic_frame.from_catalog(
        database=database,
        table_name=table_name,
        push_down_predicate=push_down_predicate,
        transformation_ctx=f"read_{table_name}",
    )

    return df.toDF()


def read_spark_dataframe(
    spark_session: SparkSession,
    path: str,
    file_format: str,
    options: dict | None = None,
    schema: StructType | None = None,
) -> DataFrame:
    """
    Lê dados de um caminho especificado em um DataFrame Spark, com opções avançadas.

    Args:
        spark_session (SparkSession): A sessão Spark ativa.
        path (str): O caminho de origem dos dados (ex: "s3://bucket/bronze/").
        file_format (str): O formato do arquivo a ser lido (ex: 'parquet', 'csv', 'binaryFile').
        options (dict | None, optional): Dicionário de opções específicas do leitor
            (ex: {'header': 'true', 'pathGlobFilter': '*.zip'}). O padrão é None.
        schema (StructType | None, optional): Um schema explícito a ser usado na
            leitura. O padrão é None.

    Returns:
        DataFrame: O DataFrame Spark lido a partir da fonte. Retorna um DataFrame
                   vazio se o caminho não for encontrado.
    """
    try:
        reader = spark_session.read

        if schema:
            reader = reader.schema(schema)

        if options:
            reader = reader.options(**options)

        df = reader.format(file_format).load(path)
        return df

    except AnalysisException as e:
        if "Path does not exist" in str(e):
            logging.warning(
                f"Caminho não encontrado: {path}. Retornando DataFrame vazio."
            )
            if schema:
                return spark_session.createDataFrame([], schema)
            else:
                return spark_session.createDataFrame([], StructType([]))
        else:
            logging.error(f"Erro de análise do Spark ao ler o caminho: {path}")
            raise e


def write_spark_dataframe(
    df: DataFrame,
    path: str,
    mode: str,
    file_format: str,
    options: dict | None = None,
    partition_cols: list[str] | None = None,
    num_output_files: int | None = None,
) -> None:
    """
    Escreve um DataFrame Spark em um formato especificado, com opções avançadas.

    Args:
        df (DataFrame): O DataFrame a ser salvo.
        path (str): O caminho de destino (ex: "s3://bucket/silver/tabela/").
        mode (str): O modo de escrita (ex: 'overwrite', 'append').
        file_format (str): O formato do arquivo (ex: 'parquet', 'csv', 'delta', 'json').
        options (dict | None, optional): Um dicionário de opções específicas do formato
            (ex: {'header': 'true', 'sep': ';'}). O padrão é None.
        partition_cols (list[str] | None, optional): Uma lista de colunas para
            particionar os dados. O padrão é None.
        num_output_files (int | None, optional): O número de arquivos de saída
            desejado. O padrão é None.
    """
    if df.rdd.isEmpty():
        logging.warning(
            f"O DataFrame está vazio. Nenhuma escrita será realizada em '{path}'."
        )
        return

    df_to_write = df
    if num_output_files:
        df_to_write = df.coalesce(num_output_files)

    writer = df_to_write.write.mode(mode)

    if partition_cols:
        writer = writer.partitionBy(*partition_cols)

    if options:
        writer = writer.options(**options)

    writer.format(file_format).save(path)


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
        db_name (str): O nome do banco de dados.
        table_name (str): O nome da tabela de destino.
        connection_name (str): O nome da Conexão do Glue criada no console.

    Returns
        None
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
