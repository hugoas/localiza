# Fraud Detection Lakehouse Pipeline

![Python](https://img.shields.io/badge/Python-3.11-blue)
![PySpark](https://img.shields.io/badge/PySpark-3.5-orange)
![Airflow](https://img.shields.io/badge/Airflow-2.9.1-red)
![Docker](https://img.shields.io/badge/Docker-Containerized-blue)
![Architecture](https://img.shields.io/badge/Architecture-Medallion-green)
![Tests](https://img.shields.io/badge/Tests-Pytest-yellow)

Projeto de engenharia de dados focado em detecção de fraude financeira utilizando PySpark, Apache Airflow e arquitetura medalhão para construção de pipelines analíticos escaláveis e resilientes.

Pipeline de engenharia de dados construída com PySpark, Docker e Apache Airflow utilizando arquitetura medalhão (Bronze, Silver e Gold) para processamento e análise de transações financeiras com foco em detecção de fraude.

---

# Arquitetura

```text
RAW CSV
   ↓
BRONZE
   ↓
SILVER
 ├── valid
 └── quarantine
   ↓
GOLD
```

---

# Tecnologias Utilizadas

- Python 3.11
- PySpark
- Apache Airflow
- Docker
- Docker Compose
- Pytest
- Parquet
- Git/GitHub

---

# Objetivo do Projeto

Este projeto implementa uma pipeline de dados capaz de:

- Realizar ingestão de dados CSV
- Aplicar padronização e enriquecimento
- Implementar regras de qualidade de dados
- Separar registros inválidos em camada de quarantine
- Gerar tabelas analíticas Gold
- Orquestrar todo o pipeline com Apache Airflow
- Automatizar validações com Pytest

---

# Estrutura do Projeto

```text
localiza/
│
├── dags/
│   └── fraud_detection_dag.py
│
├── jobs/
│   ├── ingest_csv.py
│   ├── bronze_to_silver.py
│   └── silver_to_gold.py
│
├── tests/
│   ├── test_bronze.py
│   ├── test_silver.py
│   └── test_gold.py
│
├── docker/
│   └── spark/
│       └── Dockerfile
│
├── data/
│   ├── raw/
│   ├── bronze/
│   ├── silver/
│   └── gold/
│
├── requirements.txt
├── docker-compose.yml
├── .gitignore
└── README.md
```

---

# Camadas Medalhão

## Bronze

Responsável pela ingestão do CSV bruto.

Principais transformações:

- Definição explícita de schema
- Conversão de timestamp
- Inclusão de metadados de ingestão
- Particionamento por transaction_type
- Escrita em Parquet

---

## Silver

Responsável pela limpeza e qualidade dos dados.

Regras aplicadas:

- amount > 0
- risk_score entre 0 e 100
- transaction_type válido
- remoção de valores nulos

A camada Silver também implementa:

- quarantine layer
- segregação de registros inválidos
- validação de consistência

---

## Gold

Responsável pelas agregações analíticas.

Tabelas criadas:

### avg_risk_by_region

Calcula média de risco por região.

### top_recent_sales

Seleciona as 3 maiores transações considerando apenas:

- transaction_type = sale
- transação mais recente por carteira

Utiliza Window Functions em Spark.

---

# Orquestração com Airflow

A pipeline é orquestrada através do Apache Airflow.

DAG implementada:

```text
fraud_detection_pipeline
```

Fluxo:

```text
ingest_bronze
      ↓
bronze_to_silver
      ↓
silver_to_gold
```

---

# Testes Automatizados

Os testes foram implementados utilizando Pytest.

Cobertura:

- Validação de schema
- Validação de colunas obrigatórias
- Regras de qualidade
- Integridade das tabelas Gold
- Garantia de dados válidos

---

# Como Executar

## 1. Clonar repositório

```bash
git clone https://github.com/hugoas/localiza.git

cd localiza
```

---

## 2. Build do container

```bash
docker compose build --no-cache
```

---

## 3. Subir container

```bash
docker compose up -d
```

---

## 4. Entrar no container

```bash
docker exec -it localiza bash
```

---

# Configuração Airflow

## Definir variáveis

```bash
export AIRFLOW_HOME=/app/airflow

export AIRFLOW__CORE__DAGS_FOLDER=/app/dags
```

---

## Inicializar banco

```bash
airflow db migrate
```

---

## Criar usuário

```bash
airflow users create \
    --username hugo \
    --firstname Hugo \
    --lastname Souza \
    --role Admin \
    --email hugo@email.com \
    --password hugo123
```

---

## Executar Airflow

```bash
airflow standalone
```

---

# Acessar Airflow

```text
http://localhost:8080
```

Credenciais:

```text
user: hugo
password: hugo123
```

---

# Executar Pipeline Manualmente

## Bronze

```bash
python jobs/ingest_csv.py
```

## Silver

```bash
python jobs/bronze_to_silver.py
```

## Gold

```bash
python jobs/silver_to_gold.py
```

---

# Executar Testes

```bash
pytest tests/
```

---

# Data Quality

A pipeline implementa monitoramento de qualidade através de:

- validação de schema
- regras de consistência
- segregação de registros inválidos
- quarantine layer
- métricas de qualidade

---

# Diferenciais Técnicos

- Arquitetura medalhão
- Spark distribuído
- Window Functions
- Quarantine Layer
- Orquestração Airflow
- Pipeline dockerizada
- Testes automatizados
- Boas práticas de engenharia de dados

---

# Dataset

O dataset original não foi versionado no repositório devido ao limite de tamanho do GitHub (>100MB).

Para executar o projeto localmente, adicione o arquivo:

```text
DF_FRAUD_CREDIT.CSV
```

em:

```text
data/raw/
```

---

# Principais Conceitos Demonstrados

- Engenharia de Dados
- PySpark distribuído
- Apache Airflow
- Arquitetura Medalhão
- Data Quality
- Quarantine Layer
- Window Functions
- Docker
- Orquestração de pipelines
- Analytics Engineering
- Testes automatizados
- Governança de dados

---

# Diferenciais da Solução

- Pipeline desacoplada por camadas
- Separação entre dados válidos e inválidos
- Processamento distribuído com Spark
- Escrita otimizada em Parquet
- Particionamento de dados
- Logs estruturados
- Orquestração automatizada
- Estrutura pronta para cloud/lakehouse

---

# Melhorias Futuras

- Great Expectations
- CI/CD com GitHub Actions
- Delta Lake
- Observabilidade
- Métricas de pipeline
- Data Contracts
- Dashboard de qualidade

---

# Autor

Hugo Souza

Data Engineer

