# 🚕 Ride Analytics – Real-Time Data Engineering Pipeline

## Overview
This project simulates a real-time ride-sharing analytics pipeline using Kafka, Spark, AWS S3, and Snowflake.

Live driver events are streamed, processed, stored in a data lake, and transformed into analytics-ready tables following the Bronze–Silver–Gold architecture.

---

## Tech Stack
- Apache Kafka (real-time ingestion)
- Apache Spark Structured Streaming
- AWS S3 (Data Lake)
- Snowflake (Data Warehouse)
- Docker
- Python

---

## Architecture
Kafka → Spark Streaming → Parquet → S3 → Snowflake (RAW → SILVER → GOLD)

---

## Project Flow
1. Kafka producer generates live driver location events
2. Spark Streaming consumes Kafka events and writes Parquet files
3. Parquet files are uploaded to AWS S3
4. Snowflake Stage loads data into RAW (VARIANT)
5. Data is transformed into SILVER (cleaned)
6. Aggregations created in GOLD layer

---

## Folder Structure
