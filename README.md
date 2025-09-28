# ETL da PNAD-COVID19 para análise hospitalar

Este projeto implementa um pipeline de Extração, Transformação e Carga (ETL) para processar os microdados da pesquisa Pesquisa Nacional por Amostra de Domicílios (PNAD-COVID19), disponibilizada pelo Instituto Brasileiro de Geografia e Estatística (IBGE). O objetivo final é estruturar os dados de forma a gerar _insights_ para o planejamento estratégico de um grande hospital, para que seja possível entender o comportamento da população durante a pandemia da COVID-19 e se preparar caso haja futuros surtos da doença.

## 🏛️ Arquitetura do pipeline

![Arquitetura da solução](reports/project_architecture.png)

O pipeline segue a arquitetura de Data Lake com 3 camadas principais, utilizando a nuvem da AWS:

1.  **Fonte de Dados:** FTP público do IBGE.
2.  **Camada Bronze (S3):** Armazena os dados brutos (`.zip` e `.xls`) exatamente como vieram da fonte, garantindo uma cópia fiel e imutável.
3.  **Camada Silver (S3):** Contém os dados limpos, tipados, enriquecidos e convertidos para um formato colunar de alta performance (Apache Parquet).
4.  **Camada Gold (S3):** Apresenta os dados agregados e sumarizados, prontos para o consumo por ferramentas de Business Intelligence (BI) e análises.

### Ferramentas utilizadas

- **Linguagem:** Python
- **Orquestração e Ingestão:** Scripts Python locais.
- **Armazenamento:** Amazon S3 e Amazon RDS com Microsoft SQl Server
- **Transformação:** AWS Glue (utilizando PySpark)
- **Consumo e Análise:** Amazon Athena, Jupyter Notebooks e Microsoft Power BI.

## ⚙️ Pré-requisitos

Antes de começar, garanta que você tenha os seguintes pré-requisitos instalados e configurados:

- **Python 3.13+:** Verifique sua versão com o comando `python --version` ou `python3 --version`.
- **UV** (ou `pip` + `venv`): para gerenciamento de pacotes e ambientes virtuais.
- **Git:** Necessário para clonar o repositório do projeto.
- **Conta na AWS:** Uma conta AWS com permissões para criar e gerenciar recursos nos serviços S3, Glue, RDS e IAM (uma conta do AWS Academy é suficiente).
- **AWS CLI:** A Interface de Linha de Comando da AWS. É crucial para configurar suas credenciais de acesso de forma segura.
  - [Guia de Instalação do AWS CLI](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html)
  - Após instalar, execute `aws configure` no seu terminal para inserir suas credenciais (Access Key ID e Secret Access Key).
- **Docker Desktop:** Utilizado para rodar uma instância de banco de dados localmente para desenvolvimento e testes, simulando a camada de servir.
  - [Guia de Instalação do Docker Desktop](https://docs.docker.com/desktop/)

## 🚀 Setup do Projeto Local

Siga os passos abaixo para configurar o ambiente de desenvolvimento na sua máquina.

1.  **Clone o repositório:**

    ```bash
    git clone [URL_DO_SEU_REPOSITORIO]
    cd pnad_covid_etl
    ```

2.  **Crie e ative o ambiente virtual:**

    ```bash
    uv venv
    # Para Linux/macOS
    source .venv/bin/activate
    # Para Windows
    .venv\Scripts\activate
    ```

3.  **Instalar as dependências:**

    ```bash
    uv sync
    ```

4.  **Configure os arquivos:**

    - **Variáveis de ambiente**: Crie o arquivo `.env` a partir do `.env-example` e preencha com suas credenciais da AWS e o nome do bucket S3.
    - **Configuração da aplicação**: O arquivo `config.yaml` controla os templates de URL e caminhos. Edite este arquivo apenas se os padrões do IBGE mudarem no futuro.

5.  **Iniciar o Banco de Dados Local (Opcional, para Testes):**
    - Garanta que o Docker Desktop esteja rodando.
    - Execute o comando abaixo no terminal para iniciar um contêiner do SQL Server:
      ```bash
      docker run --name pnad-sqlserver -e "ACCEPT_EULA=Y" -e "MSSQL_SA_PASSWORD=yourStrong(!)Password" -p 1433:1433 -d [mcr.microsoft.com/mssql/server:2022-latest](https://mcr.microsoft.com/mssql/server:2022-latest)
      ```
    - Conecte-se a este banco de dados via VS Code (extensão `mssql`) e execute `CREATE DATABASE pnad_dashboard_db;` para preparar a camada de servir local.

## ☁️ Setup da Infraestrutura na AWS (Manual)

Como este projeto não utiliza automação de infraestrutura (Terraform), os recursos na AWS precisam ser criados manualmente.

Os seguintes recursos precisam ser criados manualmente no console da AWS para a primeira execução do pipeline.

1.  **Bucket S3:** Crie um bucket S3 para servir como nosso Data Lake. Lembre-se que o nome deve ser globalmente único. Crie as pastas iniciais, como `bronze/`, `silver/`, `gold/`, `quarantine/`, e `glue-scripts/`.
2.  **Credenciais do RDS no Secrets Manager:** Armazene a senha do seu banco de dados de produção no AWS Secrets Manager para um acesso seguro.
3.  **Banco de Dados RDS (SQL Server):** Crie uma instância RDS usando SQL Server (a versão Express Edition é elegível no Free Tier). Configure-a com acesso público e crie uma regra no seu Security Group para permitir acesso na porta `1433` a partir do seu IP (`My IP`) para conexão com o Power BI.
4.  **VPC Endpoints:** Para permitir que o AWS Glue se comunique com outros serviços da AWS de dentro de uma rede privada, crie VPC Endpoints para `STS`, `S3 (Gateway)`, `Secrets Manager` e `Glue`.
5.  **IAM Role para o Glue:** Crie uma IAM Role para os Jobs do Glue com as políticas `AWSGlueServiceRole` e permissões de leitura/escrita para o seu bucket S3 e de leitura para o seu segredo no Secrets Manager.
6.  **Conexões do Glue:** Crie as "Conexões" no console do Glue, uma para o seu banco de dados RDS, associando-a ao segredo criado anteriormente.
7.  **Jobs do Glue:** Crie os "Jobs" no Glue (ex: `pnad_bronze_to_silver`, `pnad_silver_to_gold`), aponte para os scripts correspondentes no S3 e anexe a IAM Role e as Conexões necessárias.
8.  **Crawlers:** Crie os Crawlers `pnad_silver_crawler` e `pnad_gold_crawler`, apontando para as respectivas pastas no S3 e configurando-os para popular bancos de dados lógicos (ex: `db_pnad_silver`, `db_pnad_gold`).

## ▶️ Como Executar o Pipeline

O pipeline é executado em duas etapas principais.

### Passo 1: Ingestão para a Camada Bronze (Execução Local)

Este passo baixa os dados do IBGE e os deposita na camada Bronze do bucket S3. O script aceita argumentos para definir o período a ser processado.

- No seu terminal, com o ambiente virtual ativado, execute o comando especificando os anos e meses desejados:

  ```bash
  # Exemplo para processar julho, agosto e setembro de 2020
  uv run python -m src.bronze.extract_ibge_to_s3_bronze --years 2020 --months 07 08 09
  ```

Após toda a configuração, o pipeline é executado em uma sequência lógica.

### Passo 1: Fazer Upload dos Artefatos para o S3

- Faça o upload dos seus scripts Python (`glossary_etl.py`, `pnad_silver_etl.py`, etc.) para a pasta `glue-scripts/` no S3.
- Faça o upload do seu `config.yaml`, `glossary_definitions.yaml`, e da pasta `sql/` para uma pasta de configurações no S3 (ex: `glue-scripts/configs/`).
- Empacote a pasta `common/` em um `common_utils.zip` e faça o upload para `glue-scripts/`.

### Passo 2: Executar o ETL de Ingestão para a Camada Bronze (execução local)

Este passo baixa os dados do IBGE e os deposita na camada Bronze do bucket S3. O script aceita argumentos para definir o período a ser processado.

- No seu terminal, com o ambiente virtual ativado, execute o comando especificando os anos e meses desejados:

  ```bash
  # Exemplo para processar julho, agosto e setembro de 2020
  uv run python -m src.bronze.extract_ibge_to_s3_bronze --years 2020 --months 07 08 09
  ```

Ao final, os arquivos `.zip` e `.xls` estarão no seu bucket S3, dentro da pasta `bronze/`.

### Passo 3: Executar o ETL de Metadados do Glossário (execução local)

- No seu terminal, com o ambiente virtual ativado, execute o comando
  ```bash
  uv run python -m src.silver.glossary_bronze_to_silver
  ```

Isso criará o `glossary.json` no seu bucket S3, dentro da pasta `silver/glossary/`.

### Passo 4: Executar os Jobs do Glue (Silver e Gold)

- Vá para o console do **AWS Glue > Jobs**.
- Execute o job `pnad_bronze_to_silver` primeiro. Monitore sua execução na aba "Runs".
- Após o sucesso, execute o job `pnad_silver_to_gold`.

### Passo 5: Atualizar o Catálogo de Dados

- Vá para o console do **AWS Glue > Crawlers**
- Execute o `pnad_silver_crawler` para catalogar a camada Silver.
- Após o sucesso, execute o `pnad_gold_crawler` para catalogar a camada Gold.

### Passo 6: Consumir os Dados

- Com as tabelas agora disponíveis no Athena e os dados na camada de servir (RDS), você pode conectar o **Power BI** ao seu RDS SQL Server para criar os dashboards.
- Use o **Amazon Athena** para consultas `ad-hoc` e análises exploratórias.

## 📁 Estrutura do Projeto

```
.
├── .env                                    # Configurações de ambiente e segredos
├── notebooks/                              # Jupyter Notebooks para análise e exploração
├── reports/                                # Documentação de desenho de arquitetura e relatório de análise dos dados
└── src/
    ├── common/                             # Scripts utilizatários comuns
    ├── bronze/                             # Scripts Python para a ingestão na camada Bronze (local)
    ├── silver/                             # Scripts Python e PySpark para as transformações locais e no Glue (nuvem)
    └── gold/                               # Scripts PySpark para as transformações no Glue (nuvem)
```
