# Este script é projetado para ser executado em um ambiente AWS Glue (PySpark)

# =============================================================
# IMPORTAÇÕES
# =============================================================

import io
import json
import logging
import sys
import zipfile
from functools import reduce
from itertools import chain
from operator import add, or_

import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    array,
    col,
    concat,
    concat_ws,
    create_map,
    current_timestamp,
    lit,
    size,
    when,
)
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from common.config_utils import load_config
from common.logging_utils import setup_logging

# =============================================================
# VARIÁVEIS GLOBAIS
# =============================================================

SILVER_SCHEMA = StructType(
    [
        # ---- Colunas de ID ----
        StructField("household_id", StringType(), False),
        StructField("person_id", StringType(), False),
        # ---- Colunas de Contexto e Localização ----
        StructField("year", StringType(), True),
        StructField("month", StringType(), True),
        StructField("month_name", StringType(), True),
        StructField("state", StringType(), True),
        StructField("region", StringType(), True),
        StructField("household_location_type", StringType(), True),
        # ---- Colunas Demográficas ----
        StructField("age_group", StringType(), True),
        StructField("gender", StringType(), True),
        StructField("race", StringType(), True),
        StructField("education_level", StringType(), True),
        StructField("is_risk_group", BooleanType(), True),
        # ---- Colunas de Sintomas ----
        StructField("symptom_fever", StringType(), True),
        StructField("symptom_cough", StringType(), True),
        StructField("symptom_sore_throat", StringType(), True),
        StructField("symptom_difficulty_breathing", StringType(), True),
        StructField("symptom_headache", StringType(), True),
        StructField("symptom_chest_pain", StringType(), True),
        StructField("symptom_nausea", StringType(), True),
        StructField("symptom_runny_nose", StringType(), True),
        StructField("symptom_fatigue", StringType(), True),
        StructField("symptom_eye_pain", StringType(), True),
        StructField("symptom_loss_of_smell_or_taste", StringType(), True),
        StructField("symptom_muscle_pain", StringType(), True),
        StructField("symptom_diarrhea", StringType(), True),
        StructField("symptom_count", IntegerType(), True),
        StructField("has_any_symptom", BooleanType(), True),
        StructField("has_covid", BooleanType(), True),
        # ---- Colunas de Comportamento ----
        StructField("sought_healthcare", StringType(), True),
        StructField("action_stayed_home", StringType(), True),
        StructField("action_self_medication", StringType(), True),
        StructField("action_prescribed_medication", StringType(), True),
        StructField("action_received_home_visit", StringType(), True),
        StructField("action_called_professional", StringType(), True),
        StructField("action_used_telemedicine", StringType(), True),
        StructField("action_other", StringType(), True),
        StructField("location_basic_health_unit", StringType(), True),
        StructField("location_public_emergency", StringType(), True),
        StructField("location_public_hospital", StringType(), True),
        StructField("location_private_clinic", StringType(), True),
        StructField("location_private_hospital", StringType(), True),
        StructField("location_pharmacy", StringType(), True),
        StructField("has_health_insurance", StringType(), True),
        StructField("was_tested_for_covid", StringType(), True),
        StructField("test_type_swab", StringType(), True),
        StructField("test_type_rapid_blood_prick", StringType(), True),
        StructField("test_type_blood_vein", StringType(), True),
        StructField("test_result_blood_vein", StringType(), True),
        StructField("test_result_swab", StringType(), True),
        StructField("test_result_rapid_blood_prick", StringType(), True),
        StructField("contact_restriction_level", StringType(), True),
        # ---- Colunas de Trabalho e Renda ----
        StructField("worked_last_week", StringType(), True),
        StructField("was_away_from_work", StringType(), True),
        StructField("reason_for_work_absence", StringType(), True),
        StructField("employment_type", StringType(), True),
        StructField("is_remote_work", StringType(), True),
        StructField("income_bracket", StringType(), True),
        StructField("received_emergency_aid", StringType(), True),
    ]
)


# =============================================================
# DEFINIÇÕES DE FUNÇÕES
# =============================================================


def load_glossary(bucket: str, glossary_path: str) -> dict:
    """Carrega o glossário de dados em formato JSON a partir do S3.

    Esta função lê o arquivo de metadados consolidado da camada Silver, que serve
    como a fonte única da verdade para a estrutura, nomes e mapeamentos de valores
    de todas as variáveis do pipeline.

    Args:
        bucket (str): O nome do bucket S3 onde o glossário está localizado.
        glossary_path (str): O caminho completo (key) para o arquivo glossary.json no S3.

    Returns:
        dict: O conteúdo do glossário como um dicionário Python.
    """
    s3 = boto3.client("s3")
    obj = s3.get_object(Bucket=bucket, Key=glossary_path.replace(f"s3://{bucket}/", ""))
    return json.loads(obj["Body"].read().decode("utf-8"))


def unzip_and_extract_csv(zip_content: bytes) -> str:
    """Descompacta um arquivo ZIP em memória e extrai o conteúdo do primeiro CSV.

    Projetada para ser usada em uma transformação RDD/map do Spark, esta função
    recebe o conteúdo binário de um arquivo ZIP, encontra o primeiro arquivo .csv
    em seu interior e retorna seu conteúdo como uma única string decodificada em UTF-8.

    Args:
        zip_content (bytes): O conteúdo binário bruto de um arquivo .zip.

    Returns:
        str: O conteúdo do arquivo CSV como uma string. Retorna uma string vazia
             se nenhum arquivo .csv for encontrado ou se ocorrer um erro.
    """
    try:
        with io.BytesIO(zip_content) as buffer:
            with zipfile.ZipFile(buffer, "r") as zf:
                csv_filename = next(
                    (n for n in zf.namelist() if n.lower().endswith(".csv")), None
                )
                if csv_filename:
                    return zf.read(csv_filename).decode("utf-8")
        logging.warning("Nenhum arquivo .csv encontrado dentro de um arquivo ZIP.")
        return ""
    except Exception as e:
        logging.error(f"Falha ao descompactar um arquivo ZIP: {e}", exc_info=True)
        return ""


def read_bronze_microdata(
    path: str, spark_session: SparkSession, spark_context: SparkContext
) -> DataFrame:
    """Lê múltiplos arquivos ZIP da camada Bronze e os une em um único DataFrame.

    Lê os arquivos ZIP com o Spark, descompacta cada um individualmente na memória
    do driver, e une os DataFrames resultantes.

    Args:
        path (str): O caminho S3 para o diretório raiz contendo
            os arquivos ZIP de microdados.

    Returns:
        DataFrame: Um único DataFrame Spark contendo os dados combinados de todos
            os arquivos CSV encontrados.
    """
    df_binary = (
        spark_session.read.format("binaryFile")
        .option("pathGlobFilter", "*.zip")
        .load(path)
    )
    zip_contents = df_binary.select("content").collect()

    if not zip_contents:
        logging.warning("Nenhum arquivo ZIP encontrado no caminho especificado.")
        return spark_session.createDataFrame([], StructType([]))

    list_of_dfs = []
    for zip_row in zip_contents:
        zip_content = zip_row.content
        csv_string_data = unzip_and_extract_csv(zip_content)

        if csv_string_data:
            rdd_lines = spark_context.parallelize(csv_string_data.splitlines())
            df_monthly = spark_session.read.csv(
                rdd_lines, header=True, inferSchema=False
            )
            list_of_dfs.append(df_monthly)

    if not list_of_dfs:
        logging.warning(
            "Nenhum arquivo CSV foi extraído dos ZIPs. Retornando DataFrame vazio."
        )
        return spark_session.createDataFrame([], StructType([]))

    return reduce(
        lambda df1, df2: df1.unionByName(df2, allowMissingColumns=True), list_of_dfs
    )


def preprocess_bronze_data(df: DataFrame, glossary: dict) -> DataFrame:
    """Pré-processa os dados brutos da camada Bronze.

    Esta função utiliza o glossário como um "mapa" para executar as etapas
    iniciais de transformação:
    1.  Seleciona apenas as colunas de interesse definidas no glossário.
    2.  Garante a consistência do schema, adicionando colunas faltantes como nulas.
    3.  Renomeia as colunas para o padrão limpo e legível da camada Silver.
    4.  Aplica uma conversão de tipo inicial nas colunas.

    Args:
        df (DataFrame): O DataFrame Spark de entrada, lido da camada Bronze,
            com os nomes de coluna originais (ex: 'A002', 'V1013').
        glossary (dict): O dicionário de glossário mestre, que contém as
            regras de seleção e os novos nomes das variáveis.

    Returns:
        DataFrame: Um novo DataFrame pré-processado, pronto para as etapas de
            enriquecimento e engenharia de atributos.
    """
    selected_columns_raw = [
        var_code
        for var_code, details in glossary.items()
        if details.get("data_layer") == "Bronze"
    ]
    column_rename_mapping = {
        var_code: details["new_variable_name"]
        for var_code, details in glossary.items()
        if details.get("new_variable_name") and details.get("data_layer") == "Bronze"
    }

    available_columns = df.columns
    columns_to_select = list(set(selected_columns_raw) & set(available_columns))
    df_selected = df.select(*columns_to_select)

    df_consistent = df_selected
    for col_name in selected_columns_raw:
        if col_name not in df_consistent.columns:
            df_consistent = df_consistent.withColumn(
                col_name, lit(None).cast(StringType())
            )

    df_renamed = df_consistent
    for old_name, new_name in column_rename_mapping.items():
        if old_name in df_renamed.columns:
            df_renamed = df_renamed.withColumnRenamed(old_name, new_name)

    df_typed = df_renamed
    for c in df_renamed.columns:
        if c != "month":
            df_typed = df_typed.withColumn(c, col(c).cast(IntegerType()))

    return df_typed


def validate_data_quality(
    df: DataFrame, glossary: dict, job_name: str
) -> tuple[DataFrame, DataFrame]:
    """
    Aplica um conjunto de regras de validação a um DataFrame e o divide em
    registros válidos e inválidos. Os registros inválidos são
    enriquecidos com metadados sobre a falha.

    Args:
        df (DataFrame): O DataFrame a ser validado.
        glossary (dict): O dicionário de glossário mestre, que contém as
            regras de seleção e os novos nomes das variáveis.
        job_name (str): O nome do Job do Glue, para fins de log.

    Returns:
        tuple[DataFrame, DataFrame]: Uma tupla contendo (df_validos, df_quarentena).
    """

    states_value_map = glossary.get("UF", {}).get("values", {})
    valid_states = [int(key) for key in states_value_map.keys() if states_value_map]

    allowed_null_cols = [
        details.get("new_variable_name")
        for details in glossary.values()
        if details.get("new_variable_name")
        and (
            "NaN" in details.get("values")
            or details.get("new_variable_name").startswith("test_type_")
        )
    ]
    forbidden_null_cols = [c for c in df.columns if c not in allowed_null_cols]
    unexpected_null_condition = reduce(
        or_, [col(c).isNull() for c in forbidden_null_cols]
    )
    error_message_nulls = concat_ws(
        ", ", *[when(col(c).isNull(), lit(c)) for c in forbidden_null_cols]
    )

    df_with_errors = df.withColumn(
        "validation_errors",
        concat(
            when(
                ~(col("age").between(0, 130)),
                array(lit("Idade fora do intervalo [0-130]")),
            ).otherwise(array()),
            when(
                ~(col("state").isin(valid_states)),
                array(lit("Estado (UF) não é válido")),
            ).otherwise(array()),
            when(
                (col("primary_work_income") < 0),
                array(lit("Renda não pode ser negativa")),
            ).otherwise(array()),
            when(
                unexpected_null_condition,
                array(
                    concat(lit("Nulos inesperados nas colunas: "), error_message_nulls)
                ),
            ).otherwise(array()),
        ),
    )

    df_valid = df_with_errors.filter(size(col("validation_errors")) == 0).drop(
        "validation_errors"
    )

    df_invalid = df_with_errors.filter(size(col("validation_errors")) > 0)
    df_quarantine = (
        df_invalid.withColumn("failure_reason", col("validation_errors"))
        .withColumn("failure_timestamp", current_timestamp())
        .withColumn("job_name", lit(job_name))
        .drop("validation_errors")
    )

    return df_valid, df_quarantine


def transform_feature_engineering(df: DataFrame, minimum_wage: int) -> DataFrame:
    """Cria novas colunas de alto valor (features) a partir de dados existentes.

    Esta função contém a lógica de negócio para derivar novos atributos que
    serão usados na análise. Inclui a criação de faixas (idade, renda),
    indicadores compostos (contagem de sintomas) e flags de negócio (grupo de risco).

    Args:
        df (DataFrame): O DataFrame com dados válidos.
        minimum_wage (int): O valor do salário mínimo a ser usado como
            parâmetro para o cálculo das faixas de renda.

    Returns:
        DataFrame: O DataFrame com as novas colunas de engenharia de atributos adicionadas.
    """
    has_covid_condition = (col("was_tested_for_covid") == 1) & (
        (col("test_result_swab") == 1)
        | (col("test_result_rapid_blood_prick") == 1)
        | (col("test_result_blood_vein") == 1)
    )

    df_features = df.withColumns(
        {
            "household_id": concat_ws(
                "_", col("primary_sampling_unit"), col("household_index")
            ),
            "person_id": concat_ws(
                "_",
                col("primary_sampling_unit"),
                col("household_index"),
                col("person_index"),
            ),
            "has_covid": when(has_covid_condition, True).otherwise(False),
            "age_group": when(col("age") <= 17, "0-17")
            .when((col("age") >= 18) & (col("age") <= 29), "18-29")
            .when((col("age") >= 30) & (col("age") <= 39), "30-39")
            .when((col("age") >= 40) & (col("age") <= 49), "40-49")
            .when((col("age") >= 50) & (col("age") <= 59), "50-59")
            .when(col("age") >= 60, "60+")
            .otherwise("Não informado"),
            "income_bracket": when(col("primary_work_income").isNull(), "Não aplicável")
            .when(col("primary_work_income") == 0, "Sem renda")
            .when(col("primary_work_income") <= minimum_wage, "Até 1 SM")
            .when(
                (col("primary_work_income") > minimum_wage)
                & (col("primary_work_income") <= 2 * minimum_wage),
                "De 1 a 2 SM",
            )
            .when(
                (col("primary_work_income") > 2 * minimum_wage)
                & (col("primary_work_income") <= 5 * minimum_wage),
                "De 2 a 5 SM",
            )
            .when(col("primary_work_income") > 5 * minimum_wage, "Acima de 5 SM")
            .otherwise("Não aplicável"),
            "is_risk_group": (
                (col("age") >= 60)
                | (col("has_diabetes") == 1)
                | (col("has_hypertension") == 1)
                | (col("has_lung_disease") == 1)
                | (col("has_heart_disease") == 1)
                | (col("has_cancer") == 1)
            ).cast(BooleanType()),
            "region": when(col("state").isin([35, 33, 31, 32]), "Sudeste")
            .when(col("state").isin([41, 42, 43]), "Sul")
            .when(col("state").isin([53, 52, 51, 50]), "Centro-Oeste")
            .when(
                col("state").isin([29, 28, 26, 27, 25, 24, 23, 22, 21]),
                "Nordeste",
            )
            .when(col("state").isin([13, 15, 12, 11, 14, 16, 17]), "Norte")
            .otherwise("Não identificado"),
        }
    )

    symptom_cols = [c for c in df_features.columns if c.startswith("symptom_")]
    df_symptoms = df_features.withColumn(
        "symptom_count",
        reduce(add, [when(col(c) == 1, 1).otherwise(0) for c in symptom_cols]),
    ).withColumn("has_any_symptom", (col("symptom_count") > 0).cast(BooleanType()))

    return df_symptoms


def enrich_with_glossary(df: DataFrame, glossary: dict) -> DataFrame:
    """Enriquece as colunas categóricas traduzindo códigos para rótulos de texto.

    Esta função utiliza o glossário para encontrar variáveis originárias
    da camada Bronze que possuem um mapa de valores. Para cada uma,
    substitui os códigos numéricos (ex: '1', '2') pelas suas descrições
    textuais (ex: 'Homem', 'Mulher'), tornando os dados mais legíveis.

    Args:
        df (DataFrame): O DataFrame a ser enriquecido, com valores ainda em formato de código.
        glossary (dict): O dicionário de glossário carregado do JSON.

    Returns:
        DataFrame: O DataFrame com as colunas categóricas traduzidas para texto.
    """
    df_enriched = df
    for _, details in glossary.items():
        new_name = details.get("new_variable_name")
        value_map = details.get("values")
        data_layer = details.get("data_layer")

        if new_name == "month" and new_name in df_enriched.columns and value_map:
            mapping_expr = create_map([lit(x) for x in chain(*value_map.items())])
            df_enriched = df_enriched.withColumn(
                "month_name", mapping_expr[col("month").cast(IntegerType())]
            )

        elif (
            new_name != "month"
            and new_name in df_enriched.columns
            and value_map
            and data_layer == "Bronze"
        ):
            mapping_expr = create_map([lit(x) for x in chain(*value_map.items())])
            df_enriched = df_enriched.withColumn(new_name, mapping_expr[col(new_name)])

    return df_enriched.fillna("Não aplicável")


def apply_schema(df: DataFrame, schema: StructType) -> DataFrame:
    """Garante que o DataFrame final se conforme a um schema explícito.

    Atua como o portão final de qualidade de dados, garantindo que a saída para a
    camada Silver tenha a estrutura e os tipos de dados exatos definidos no
    contrato de dados. A função seleciona as colunas na ordem
    correta e converte cada uma para seu tipo de dado final.

    Args:
        df (DataFrame): O DataFrame válido após todas as transformações e engenharia de atributos.
        schema (StructType): O objeto de schema do PySpark que define a estrutura
            e os tipos de dados da tabela final.

    Returns:
        DataFrame: O DataFrame final, limpo e com o schema corretamente aplicado.
    """
    final_columns = [field.name for field in SILVER_SCHEMA.fields]
    df_cleaned = df.select(*final_columns)

    for field in schema.fields:
        if field.name in df_cleaned.columns:
            df_cleaned = df_cleaned.withColumn(
                field.name, col(field.name).cast(field.dataType)
            )
    return df_cleaned


def write_partitioned_data(
    df: DataFrame,
    path: str,
    mode: str,
    partition_cols: list[str],
    num_output_files: int = 5,
) -> None:
    """Escreve um DataFrame em formato Parquet de forma particionada no S3.

    Função utilitária genérica para encapsular a lógica de escrita de dados,
    permitindo a especificação do modo de escrita e das colunas de partição.

    Args:
        df (DataFrame): O DataFrame a ser salvo.
        path (str): O caminho de destino no S3.
        mode (str): O modo de escrita do Spark (ex: 'overwrite', 'append').
        partition_cols (list[str]): Uma lista de nomes de colunas a serem usadas
            para o particionamento.
        num_output_files (int): Número de arquivos de saída desejado por partição. Por padrão, 5.
    """
    df.coalesce(num_output_files).write.mode(mode).partitionBy(*partition_cols).parquet(
        path
    )


# =============================================================
# FUNÇÕES PRINCIPAL
# =============================================================


def main() -> None:
    """
    Ponto de entrada principal e orquestrador do Job ETL Bronze para Silver.
    """

    logging.info("Iniciando Job de transformação PNAD Bronze para Silver.")

    args = getResolvedOptions(
        sys.argv, ["JOB_NAME", "S3_BUCKET_NAME", "CONFIG_FILE_KEY", "MINIMUM_WAGE"]
    )
    sc = SparkContext()
    glueContext = GlueContext(sc)
    spark = glueContext.spark_session
    job = Job(glueContext)
    job.init(args["JOB_NAME"], args)

    s3_bucket = args["S3_BUCKET_NAME"]
    config_file_key = args["CONFIG_FILE_KEY"]
    minimum_wage = int(args["MINIMUM_WAGE"])
    job_name = args["JOB_NAME"]

    s3 = boto3.client("s3")
    local_config_path = "/tmp/config.yaml"
    s3.download_file(s3_bucket, config_file_key, local_config_path)

    config = load_config(local_config_path)
    setup_logging()

    bronze_path_microdata = (
        f"s3://{s3_bucket}/{config['s3_paths']['bronze_base']}microdata/"
    )
    silver_path_glossary = (
        f"s3://{s3_bucket}/{config['s3_paths']['silver_glossary_master']}"
    )
    silver_path_pnad = (
        f"s3://{s3_bucket}/{config['s3_paths']['silver_base']}/pnad_covid/"
    )
    quarantine_path_pnad = f"s3://{s3_bucket}/{config['s3_paths']['quarantine']}"

    logging.info("Carregando glossário da camada Silver.")
    glossary = load_glossary(s3_bucket, silver_path_glossary)

    logging.info("Lendo microdados da camada Bronze.")
    df_bronze = read_bronze_microdata(
        bronze_path_microdata, spark_session=spark, spark_context=sc
    )

    logging.info("Aplicando pré-processamento e verificando qualidade dos dados.")
    df_preprocessed = preprocess_bronze_data(df_bronze, glossary)
    df_valid, df_quarantine = validate_data_quality(df_preprocessed, glossary, job_name)

    logging.info(
        "Aplicando engenharia de atributos e enriquecimento nos dados válidos."
    )
    df_transformed = transform_feature_engineering(df_valid, minimum_wage)
    df_enriched = enrich_with_glossary(df_transformed, glossary)
    df_final = apply_schema(df_enriched, SILVER_SCHEMA)

    logging.info("Escrevendo dados válidos na camada Silver.")
    partition_columns = ["year", "month"]
    write_partitioned_data(
        df=df_final,
        path=silver_path_pnad,
        mode="overwrite",
        partition_cols=partition_columns,
    )

    quarantine_count = df_quarantine.count()
    if quarantine_count > 0:
        logging.warning(
            f"{quarantine_count} registros foram movidos para a quarentena."
        )
        write_partitioned_data(
            df=df_quarantine,
            path=quarantine_path_pnad,
            mode="append",
            partition_cols=partition_columns,
        )

    job.commit()
    logging.info("Job concluído com sucesso.")


if __name__ == "__main__":
    main()
