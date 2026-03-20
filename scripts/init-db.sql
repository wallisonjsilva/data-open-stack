-- Cria o banco do Prefect
CREATE DATABASE prefect;
CREATE USER prefect WITH PASSWORD 'prefect';
GRANT ALL PRIVILEGES ON DATABASE prefect TO prefect;

-- Cria o banco do Hive Metastore
CREATE DATABASE metastore;
CREATE USER hive WITH PASSWORD 'hive';
GRANT ALL PRIVILEGES ON DATABASE metastore TO hive;