# 🚀 Pipeline ELT Profissional: Postgres → Airflow → dbt → Oracle

![Python](https://img.shields.io/badge/Python-3.8+-blue?logo=python)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.8.1-orange?logo=apache-airflow)
![dbt](https://img.shields.io/badge/dbt-1.8.7-FF694A?logo=dbt)
![Oracle](https://img.shields.io/badge/Oracle-23ai%20Free-F80000?logo=oracle)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-4169E1?logo=postgresql)

## 📋 Visão Geral

Este projeto implementa uma **arquitetura ELT moderna** de ponta a ponta, simulando um cenário real de Data Engineering numa empresa. O pipeline orquestra a extração de dados de uma base OLTP (PostgreSQL), carrega numa área de Staging no Oracle, e transforma os dados num **Modelo Dimensional (Star Schema)** usando **dbt**, com **testes de qualidade automáticos** e **documentação gerada**.

## 🏗️ Arquitetura

\`\`\`
┌─────────────┐    ┌──────────────┐    ┌─────────────┐    ┌──────────────┐
│  PostgreSQL │───▶│   Airflow    │───▶│   Oracle    │───▶│     dbt      │
│    (OLTP)   │    │ (Orquestrador│    │  (Staging)  │    │(Transformação│
│             │    │   Seguro)    │    │             │    │   + Testes)  │
└─────────────┘    └──────────────┘    └─────────────┘    └──────────────┘
                                                                  │
                                                                  ▼
                                                          ┌──────────────┐
                                                          │ Power BI /   │
                                                          │ Analytics    │
                                                          └──────────────┘
\`\`\`


## 🖼️ Screenshots

### Airflow DAG - Graph View
![Airflow Graph](images/airflow_graph.PNG)

### dbt Lineage Graph
![Lineage](images/lineage.PNG)  

### Documentação Automática
![Docs](images/docs.PNG)


## ✨ Funcionalidades Implementadas

### 🔹 Orquestração (Apache Airflow)
- DAG com dependências: Extração → Transformação → Documentação
- **Connections** do Airflow para gestão segura de credenciais (sem passwords no código)
- Execução automatizada do dbt via `BashOperator`

### 🔹 Carga Incremental (dbt)
- A tabela `fato_vendas` usa `materialized='incremental'` com `unique_key`
- Processa **apenas os novos registos** em cada execução (MERGE)
- Padrão **"Staging Model"** com circuit breaker: os testes correm ANTES de tocar na tabela final

### 🔹 Qualidade de Dados (dbt tests)
- Testes genéricos: `unique`, `not_null`, `accepted_values`
- Teste personalizado `is_positive` para validar quantidades
- **Circuit Breaker:** Se um teste falha, a tabela final não é atualizada

### 🔹 Documentação Automática
- Dicionário de dados gerado com `dbt docs generate`
- **Gráfico de Linhagem (Lineage Graph)** visual
- Atualização automática em cada execução da DAG

## 📂 Estrutura do Projeto

\`\`\`
airflow/
├── dags/
│   └── etl_profissional.py       # DAG principal
├── dbt_project/
│   └── dw_oracle_project/
│       ├── models/
│       │   ├── stg_vendas_raw.sql   # Camada de validação
│       │   ├── fato_vendas.sql      # Tabela incremental
│       │   ├── dim_produto.sql
│       │   ├── dim_cliente.sql
│       │   ├── dim_loja.sql
│       │   ├── dim_tempo.sql
│       │   └── schema.yml           # Testes e descrições
│       ├── tests/
│       │   └── is_positive.sql      # Teste customizado
│       └── profiles.yml             # (Ignorado pelo git)
├── docker-compose.yml
├── init_postgres.sql              # Script de seed da base OLTP
├── .env.example                   # Template de variáveis
└── README.md
\`\`\`

## 🚀 Como Executar

### Pré-requisitos
- Docker Desktop + WSL2 (Windows) ou Docker Engine (Linux)
- 8GB+ RAM disponível

### 1. Clonar o repositório
\`\`\`bash
git clone https://github.com/SEU_USUARIO/SEU_REPOSITORIO.git
cd SEU_REPOSITORIO
\`\`\`

### 2. Configurar as variáveis de ambiente
\`\`\`bash
cp .env.example .env
# Edita o .env com as tuas passwords
\`\`\`

### 3. Subir o ambiente
\`\`\`bash
export AIRFLOW_UID=$(id -u)
docker compose up -d
\`\`\`

### 4. Configurar as Connections no Airflow
Acede a **http://localhost:8081** (user: `airflow` / pass: `airflow`) e cria:
- **postgres_producao** (tipo Postgres)
- **oracle_dw** (tipo Oracle)

### 5. Executar a pipeline
No Airflow UI, faz **Trigger DAG** na `etl_profissional_v2`.

### 6. Ver a documentação gerada
\`\`\`bash
cd dbt_project/dw_oracle_project
docker exec airflow-airflow-webserver-1 bash -c "cd /opt/airflow/dbt_project/dw_oracle_project && dbt docs generate --profiles-dir ."
python3 -m http.server 8082 --directory target
# Acede a http://localhost:8082
\`\`\`

## 🧪 Teste de Qualidade em Ação

Para ver o **circuit breaker** a funcionar:

\`\`\`bash
# Inserir dado ruim na origem
docker exec -it postgres-prod psql -U prod_user -d producao_db \\
  -c "INSERT INTO vendas (id_produto, id_cliente, id_loja, quantidade, preco_unitario, desconto) VALUES (101, 501, 10, -99, 1299.99, 0.00);"

# Executar a DAG no Airflow
# Resultado: A tarefa dbt_build falha, a FATO_VENDAS permanece intacta
\`\`\`

## 🎓 Lições Aprendidas

- **ELT vs ETL:** Separação clara entre Extração/Carga (Python) e Transformação (SQL/dbt)
- **Staging Pattern:** Camada intermédia de validação antes da tabela final
- **Incremental Loads:** Performance em grandes volumes com MERGE
- **Data Quality as Code:** Testes automatizados como parte do pipeline
- **Infrastructure as Code:** Tudo versionado e reproduzível via Docker

## 📚 Tecnologias

| Tecnologia | Versão | Função |
|------------|--------|--------|
| Apache Airflow | 2.8.1 | Orquestração de workflows |
| dbt-core | 1.8.7 | Transformação SQL + Testes |
| dbt-oracle | 1.8.3 | Adaptador Oracle para dbt |
| PostgreSQL | 15 | Simulação de base OLTP |
| Oracle 23ai Free | 23ai | Data Warehouse |
| Docker | latest | Containerização |

## 👤 Autor

**Etevaldo** - Projeto de portfólio em Engenharia de Dados

---
⭐ Se este projeto te foi útil, considera dar uma estrela!
