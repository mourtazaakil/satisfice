-- Runs once, on the first start of an empty data volume: Airflow metadata database and the four warehouse layers.
CREATE DATABASE airflow;
\connect warehouse
CREATE SCHEMA raw;
CREATE SCHEMA staging;
CREATE SCHEMA core;
CREATE SCHEMA mart;
