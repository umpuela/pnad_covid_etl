# ETL da PNAD-COVID19 para análise hospitalar

Este projeto implementa um pipeline de Extração, Transformação e Carga (ETL) para processar os microdados da pesquisa Pesquisa Nacional por Amostra de Domicílios (PNAD-COVID19), disponibilizada pelo Instituto Brasileiro de Geografia e Estatística (IBGE). O objetivo final é estruturar os dados de forma a gerar _insights_ para o planejamento estratégico de um grande hospital, para que seja possível entender o comportamento da população durante a pandemia da COVID-19 e se preparar caso haja futuros surtos da doença.

## 🏛️ Arquitetura do pipeline

![Arquitetura da solução](reports/project_architecture.png)

O pipeline segue a arquitetura de Data Lake com 3 camadas principais, utilizando a nuvem da AWS:

1.  **Fonte de Dados:** FTP público do IBGE.
2.  **Camada Bronze:** Armazena os dados brutos (`.zip` e `.xls`) exatamente como vieram da fonte, garantindo uma cópia fiel e imutável.
3.  **Camada Silver:** Contém os dados limpos, tipados, enriquecidos e convertidos para um formato colunar de alta performance (Apache Parquet).
4.  **Camada Gold:** Apresenta os dados agregados e sumarizados, prontos para o consumo por ferramentas de Business Intelligence (BI) e análises.

As ferramentas utilizadas nesse pipeline são:

- **Linguagem:** Python
- **Orquestração e Ingestão:** Scripts Python locais.
- **Armazenamento:** Amazon S3 e Amazon RDS com Microsoft SQL Server
- **Transformação:** AWS Glue (utilizando PySpark)
- **Consumo e Análise:** Amazon Athena, Jupyter Notebooks e Microsoft Power BI.

## 📁 Estrutura do Projeto

O repositório está organizado da seguinte forma para garantir a separação de responsabilidades entre configuração, código-fonte, scripts de banco de dados e notebooks de análise:

```
.
├── .env-example                            # Exemplo de configurações de ambiente e segredos
├── pyproject.toml                          # Definição do projeto Python e suas dependências
│
├── configs/                                # Pasta central para todos os arquivos de configuração (ambiente, metadados e schemas)
├── notebooks/                              # Jupyter Notebooks para análise e exploração
├── reports/                                # Documentação de desenho de arquitetura e relatório de análise dos dados
│
├── scripts/                                # Código-fonte principal da aplicação e dos pipelines
│   │
│   ├── common/                             # Módulos com código utilitário compartilhado entre os scripts
│   ├── bronze/                             # Pasta com scripts Python para a ingestão na camada Bronze (local)
│   ├── silver/                             # Pasta com scripts PySpark para o Job Glue de transformação Bronze -> Silver (nuvem)
│   └── gold/                               # Pasta com scripts PySpark para o Job Glue de transformação Silver -> Gold (nuvem)
│
└── sql/                                    # Pasta para armazenar queries SQL
```

## 📊 Entrega da análise dos dados

![GIF do projeto no Power BI](reports/dashboard_pnad_power_bi.gif)

[Explore o dashboard no Power BI](https://app.powerbi.com/view?r=eyJrIjoiMTgwMjhiZTUtYjI2Zi00ZTkwLWEzZGQtNzk4NTU3MDYyZDdhIiwidCI6IjExZGJiZmUyLTg5YjgtNDU0OS1iZTEwLWNlYzM2NGU1OTU1MSIsImMiOjR9&pageName=69d93a29f39a7df78799)

As tabelas agregadas na Camada Gold foram projetadas para alimentar um dashboard no Power BI com 3 páginas, cada uma contando uma parte da história:

1.  **Visão geral:** Focado em fornecer um panorama da situação epidemiológica da COVID-19 no Brasil a partir de uma amostra de dados. Acompanhamos métricas **ao longo do tempo** e por **região** para identificar tendências e _hotspots_ rapidamente.
2.  **Perfil de vulnerabilidade:** Esta análise aprofunda o entendimento sobre **quem** são os mais afetados pela pandemia. Para isso, cruzamos dados de saúde com dados socioeconômicos para identificar perfis populacionais que apresentam maior risco e exposição e, assim, conseguir direcionar campanhas e recursos de forma proativa.
3.  **Comportamento da população:** Busca entender as condutas individuais dos brasileiros, desde ações para **prevenção** até busca por **atendimento médico** e **restrição de contato**. A finalidade é usar dados como o volume de atendimentos para prever a demanda futura por leitos e equipes no hospital.

## 📚 Licença

Este projeto é de uso acadêmico, com fins educativos e de pesquisa. Para outros usos, favor entrar em contato com os autores.
