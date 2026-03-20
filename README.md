# OpenDataStack – Lakehouse Medallion com Apache Iceberg

Um projeto de **portfólio em Data Engineering** que implementa uma arquitetura moderna de **Data Lakehouse** usando a **Medalha Pattern (Bronze → Silver → Gold)** com **Apache Iceberg** como formato de armazenamento de tabelas.

---

## 🎯 Objetivo

Demonstrar a construção de um pipeline de dados **end-to-end** que:
- Consome dados de múltiplas fontes (batch e streaming)
- Aplica transformações em camadas curadas (Silver)
- Gera agregações analíticas (Gold)
- Expõe insights via dashboard interativo em **Streamlit**
- Observação importante esse código é rascunho e essa versão foi gerada em algumas horas, sempre vale lembrar que secrets, password devem ser geridas localmente por variáveis de ambiente
e em ambiente cloud e algum gerenciador de secrets criptografado.

---

## 🏗️ Arquitetura

```
┌─────────────────────────────────────────────────────────────────┐
│                       FONTES DE DADOS                           │
│  ┌─────────────────┐  ┌──────────────────┐  ┌──────────────┐  │
│  │  Batch Gen      │  │  Stream Producer │  │ External API │  │
│  │  (clientes,     │  │  (Redpanda/      │  │              │  │
│  │   vendedores)   │  │   Kafka)         │  │              │  │
│  └────────┬────────┘  └────────┬─────────┘  └──────────────┘  │
└───────────┼──────────────────────┼──────────────────────────────┘
            │                      │
            ▼                      ▼
┌──────────────────────────────────────────────┐
│  STAGING (MinIO: raw/)                        │
│  ├─ batch/clientes/                          │
│  ├─ batch/vendedores/                        │
│  └─ staging/vendas/                          │
└──────────────┬───────────────────────────────┘
               │
        ┌──────▼──────┐
        │   PREFECT   │  (Orquestração de Flows)
        └──────┬──────┘
               │
    ┌──────────┴────────────┐
    ▼                       ▼
BRONZE LAYER            SILVER LAYER
(Raw & Curated)         (Transformado)
├─ clientes       ├─ dim_clientes
├─ vendedores     ├─ dim_vendedores
└─ vendas         └─ fato_vendas
                        │
                        ▼
                   GOLD LAYER
                  (Agregado)
                  └─ big_table
                        │
        ┌───────────┬────┴────┬──────────┐
        ▼           ▼         ▼          ▼
     TRINO      STREAMLIT  dbt/SQL   EXTERNAL
   (Querys)     (Dashboard)(Models)  (Analytics)
```

---

## 🐳 Stack Tecnológico

| Componente | Versão | Função |
|---|---|---|
| **MinIO** | latest | Object Storage (S3 compatible) |
| **Apache Hive** | 4.0.0 | Metastore para catálogo Iceberg |
| **Apache Spark** | 3.5 + Iceberg | Processing & tabelas Iceberg |
| **Apache Iceberg** | 1.4+ | Formato de tabelas ACID |
| **Redpanda/Kafka** | 25.1.2 | Message Broker (Streaming) |
| **PostgreSQL** | 13 | Banco Hive Metastore |
| **Prefect** | 2.20 | Orquestrador de flows |
| **Trino** | 469 | Query Engine SQL |
| **Streamlit** | 1.44 | Dashboard/Visualização |
| **dbt** | (opcional) | Transformações SQL |

---

## 🚀 Como Começar

### 1. **Pré-requisitos**

- Docker & Docker Compose (ou Podman)
- Git
- ~20GB de espaço em disco

**IMPORTANTE**
- Cria um diretório jars/ e colocar os seguintes jars para build docker:
    - aws-java-sdk-bundle-1.12.262.jar
    - hadoop-aws-3.3.4.jar
    - postgresql-42.7.5.jar

### 2. **Clone do Repositório**

```bash
git clone <repo-url> openstack-data-engineer
cd openstack-data-engineer
```

### 3. **Inicie o Stack**

```bash
docker compose up -d
```

Aguarde ~1-2 min para o Prefect e demais serviços ficarem prontos.

### 4. **Verifique o Status**

```bash
docker compose ps
```

### 5. **Acesse as Interfaces**

| Serviço | URL | Credenciais |
|---|---|---|
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin |
| Prefect UI | http://localhost:4200 | - |
| Redpanda Console | http://localhost:8080 | - |
| Trino UI | http://localhost:8085 | admin |
| Streamlit Dashboard | http://localhost:8501 | - |
| Spark UI | http://localhost:8081 | - |

---

## 📁 Estrutura de Diretórios

```
.
├── docker-compose.yaml          # Orquestração de containers
├── dbt/                         # Transformações dbt (opcional)
│   ├── Dockerfile.dbt
│   └── profiles.yml
├── flows/                       # Prefect Flows (orquestração)
│   ├── flow_ingest_cadastros_bronze.py    # Batch: clientes/vendedores → bronze
│   ├── flow_ingest_vendas_streaming.py    # Stream: Kafka → bronze
│   ├── prefect.yaml
│   └── jobs/                    # PySpark Jobs
│       ├── ingest_cadastros_bronze_job.py
│       ├── ingest_vendas_iceberg_job.py
│       ├── curate_silver_job.py
│       └── build_gold_job.py
├── ingestion/                   # Python scripts para gerar dados
│   ├── batch_generator.py       # Gera clientes/vendedores → MinIO
│   ├── streaming_producer.py    # Envia vendas → Redpanda
│   └── requirements.txt
├── hive/                        # Configuração Hive Metastore
│   └── conf/hive-site.xml
├── spark/                       # Configuração Apache Spark
│   └── conf/spark-defaults.conf
├── trino/                       # Configuração Trino
│   ├── etc/
│   │   ├── config.properties
│   │   ├── jvm.config
│   │   └── node.properties
│   └── catalog/
│       └── iceberg.properties
├── scripts/                     # SQL scripts
│   └── init-db.sql
├── streamlit/                   # Dashboard Streamlit
│   ├── app.py                   # Main dashboard
│   └── requirements.txt
├── jars/                        # Hadoop S3A + AWS SDK
│   ├── hadoop-aws-3.3.4.jar
│   ├── aws-java-sdk-bundle-1.12.262.jar
│   └── postgresql-42.7.5.jar
└── README.md
```

---

## 🔄 Fluxo de Dados (Medalha Pattern)

### **BRONZE** — Raw & Staged
Dados como chegam, sem transformação. Particionados por data.

**Tabelas:**
- `lakehouse.bronze.clientes` – CPF (PII), dados brutos
- `lakehouse.bronze.vendedores` – Dados brutos
- `lakehouse.bronze.vendas` – Transações streaming

**Origem:**
- `batch_generator.py` → MinIO `raw/batch/` → Prefect flow → Spark → Iceberg bronze
- `streaming_producer.py` → Redpanda → Prefect flow → Spark → Iceberg bronze

---

### **SILVER** — Curated & Conformed
Dados limpos, validados, com transformações aplicadas.

**Tabelas:**
- `lakehouse.silver.dim_clientes`
  - CPF hasheado (SHA-256, PII removed)
  - nome em UPPERCASE
  - data_cadastro: `dd/MM/yyyy`

- `lakehouse.silver.dim_vendedores`
  - nome em UPPERCASE
  - data_contratacao: `dd/MM/yyyy`
  - email em UPPERCASE

- `lakehouse.silver.fato_vendas`
  - FKs: id_cliente, id_vendedor
  - valor: formatado como `"R$ X.XXX,XX"` (string)
  - data_venda: `dd/MM/yyyy`
  - produto: UPPERCASE

**Job:** `curate_silver_job.py` (rodar manualmente ou via dbt)

---

### **GOLD** — Analytics & Aggregated
Tabelas prontas para BI / dashboards.

**Tabelas:**
- `lakehouse.gold.big_table`
  - Join de dim_clientes + dim_vendedores + fato_vendas
  - Colunas: nome_cliente, nome_vendedor, data_venda, produto, valor, dt_processamento
  - Particionada por dt_processamento

**Job:** `build_gold_job.py`

---

## 📊 Prefect Flows

### 1. **`ingest-cadastros-bronze`**
```
Batch: raw/batch/clientes/ + raw/batch/vendedores/
  └─> Spark (ingest_cadastros_bronze_job.py)
      └─> lakehouse.bronze.clientes & vendedores
      └─> Move arquivos processados → raw/processed/
```
**Trigger:** Manual ou schedule (a definir)

### 2. **`streaming-vendas-iceberg`**
```
Streaming: Redpanda transactions_stream
  └─> Consumir micro-batch → S3 staging (raw/staging/vendas/)
      └─> Spark (ingest_vendas_iceberg_job.py)
          └─> lakehouse.silver.vendas (ou bronze)
```
**Trigger:** Contínuo (worker sempre executando)

### 3. **`curate-silver`** (manual)
```
Bronze → Silver transformações
  └─> Spark (curate_silver_job.py)
      └─> dim_clientes, dim_vendedores, fato_vendas
```

### 4. **`build-gold`** (manual)
```
Silver → Gold agregações
  └─> Spark (build_gold_job.py)
      └─> big_table
```

---

## 📈 Streamlit Dashboard

**URL:** http://localhost:8501

**Componentes:**
- **3 Cards**: Total Vendas (R$), Top 1 Vendedor, Top 1 Cliente
- **Gráficos**:
  - Top 5 Clientes – Total Comprado (barras horizontais)
  - Top 5 Vendedores – Total Vendido (barras horizontais)
  - Valor de Vendas por Mês/Ano (área)
  - Total Vendido por Mês por Vendedor (linhas)

**Fonte:** Queries em tempo real via **Trino** → `lakehouse.gold.big_table`

---

## 🔧 Configuração do Storage

### MinIO Buckets
- **`raw`** – Staging area (batch + streaming)
- **`warehouse`** – Hive Metastore warehouse (Iceberg tables)

### Estrutura no Warehouse
```
warehouse/
  ├─ bronze/
  │   ├─ clientes/
  │   ├─ vendedores/
  │   └─ vendas/
  ├─ silver/
  │   ├─ dim_clientes/
  │   ├─ dim_vendedores/
  │   └─ fato_vendas/
  └─ gold/
      └─ big_table/
```

---

## 📝 Scripts & Utilitários

### **Gerar Dados de Teste**

```bash
# Terminal 1 — Clients e Vendedores (batch)
docker exec ingestion-batch python batch_generator.py

# Terminal 2 — Vendas via Kafka (streaming)
docker exec ingestion-stream-producer python streaming_producer.py
```

### **Executar Flows Prefect**

Acesse http://localhost:4200:
1. Clique no flow desejado
2. Click em "Run" para execução manual
3. Monitor na aba "Flow Runs"

### **Consultar via Trino**

```bash
docker exec trino trino --server http://localhost:8080 \
  --catalog iceberg --schema gold \
  -c "SELECT * FROM big_table LIMIT 10;"
```

### **Verificar Tabelas Iceberg**

```bash
docker exec processing-spark pyspark \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.3

# Dentro do pyspark:
spark.sql("SHOW TABLES IN lakehouse.bronze;").show()
spark.sql("SELECT COUNT(*) FROM lakehouse.gold.big_table;").show()
```

---

## 🐛 Troubleshooting

### **"S3AFileSystem not found"**
- Verifique se os jars estão montados em `/jars/`
- Restart Spark & Hive: `docker compose up -d --no-deps spark hive-metastore`

### **"NoSuchBucket"**
- Verifique se buckets `raw` e `warehouse` existem no MinIO
- Crie manualmente via MinIO Console

### **Prefect Worker não registra flows**
- Verifique logs: `docker logs prefect-worker`
- Restart: `docker compose restart prefect-worker`

### **Dashboard erro de cast**
- Verifique o formato do `valor` na golden table
- Deve estar como `"R$ X.XXX,XX"` (string)

---

## 📚 Documentação Técnica

### Iceberg
- [Apache Iceberg Docs](https://iceberg.apache.org/)
- Suporta ACID, schema evolution, time travel

### Trino
- [Trino Iceberg Connector](https://trino.io/docs/current/connector/iceberg.html)
- Queries SQL padrão sobre Iceberg tables

### Prefect
- [Prefect 2.x Docs](https://docs.prefect.io/)
- Flows, Tasks, Deployments

### Streamlit
- [Streamlit Docs](https://docs.streamlit.io/)
- Componentes: `st.metric()`, `st.plotly_chart()`, etc.

---

## O que o projeto contêm

✅ Arquitetura Medalha (Bronze/Silver/Gold)  
✅ Apache Iceberg (ACID tables, time travel)  
✅ Orquestração com Prefect  
✅ Spark para processing distribuído  
✅ Streaming com Kafka/Redpanda  
✅ Hive Metastore & Trino (SQL)  
✅ Dashboards Streamlit  
✅ MinIO / Object Storage  
✅ Docker Compose  

---

## 📝 Notas

- **PII Masking**: CPF é hasheado em Silver (não armazenado em texto plano)
- **Formato de Valores**: Valores monetários são strings `"R$ X.XXX,XX"` para preservar precisão
- **Particionamento**: Bronze/Silver usa `dt_ingestao` (data); Gold usa `dt_processamento`
- **Compactação**: Jobs aplicam `coalesce(1)` + rewrite automático se exceder 20 files

---

## 📄 Licença

Este é um projeto de portfólio. Sinta-se à vontade para usar, modificar e estender.

---

**Última atualização:** 20 de Março de 2026
