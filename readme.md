# Kafka PySpark Data Pipeline

## Overview

This project implements an **end-to-end data pipeline** using **Apache Kafka** and **PySpark Structured Streaming**.

It supports multiple data sources (JSON files and Hive tables), streams data through Kafka, processes it using Spark, and writes the transformed output into structured storage.

The pipeline is designed with a **modular architecture**, **environment-based configuration**, and **fault-tolerant streaming**.

---

## End-to-End Architecture

```id="6b9x2k"
Data Source (JSON / Hive)
        ↓
Kafka Producer (DataGen / Ingestion)
        ↓
Kafka Topic
        ↓
PySpark Structured Streaming
        ↓
Transformations & Validation
        ↓
Valid / Invalid Split
        ↓
JSON Output (Partitioned Storage)
```

---

## Tech Stack

* **Apache Kafka** – Messaging & streaming layer
* **PySpark Structured Streaming** – Stream processing
* **Python** – Core programming
* **Apache Hive** – Source system (QA/PROD)
* **JSON** – Data format
* **Pytest** – Testing

---

## Data Source Strategy (Environment-Based)

### DEV

* Source: **JSON files** (`test_data/`)
* Data is read and pushed to Kafka using producer logic

### QA & PROD

* Source: **Hive tables**
* Data is ingested from Hive and streamed into Kafka

 The pipeline is **configuration-driven**, allowing seamless switching between environments.

---

## Configuration Management

Configuration files:

```id="3z8v1n"
conf/
│── sbdl.conf
│── spark.conf
```

Handled using:

* `ConfigLoader.py`

Supports:

* Kafka configuration
* Environment selection (DEV / QA / PROD)
* Input source (JSON / Hive)
* Output paths

---

## Core Modules

```id="n4y2ax"
lib/
│── ConfigLoader.py      # Loads configs
│── ConsumerCode.py      # Kafka consumer (Spark reads from Kafka)
│── DataGen.py           # Generates & pushes data to Kafka (DEV)
│── DataLoader.py        # Reads data from JSON / Hive
│── Transformations.py   # Business transformations
│── Utils.py             # Spark session setup
│── logger.py            # Logging
```

---

## Data Processing Flow

### Step 1: Data Ingestion

* In DEV:

  * JSON files → Kafka (via `DataGen.py`)
* In QA/PROD:

  * Hive tables → Kafka

---

### Step 2: Stream Processing

* Spark reads data from Kafka topic
* Converts raw data into structured format

---

### Step 3: Transformation

* Apply schema using `from_json`
* Handle nested / double-encoded JSON fields
* Extract important fields like `account_id`
* Add processing timestamp

---

### Step 4: Data Validation

* Split data into:

  *  Valid records
  *  Invalid records (null/malformed fields)

---

### Step 5: Data Storage

* Write output to JSON files
* Partition data using batch timestamp
* Maintain checkpoints for fault tolerance

---

## Project Structure

```id="c7p0me"
kafka-pyspark-data-pipeline/
│── conf/
│   ├── sbdl.conf
│   ├── spark.conf
│
│── lib/
│   ├── ConfigLoader.py
│   ├── ConsumerCode.py
│   ├── DataGen.py
│   ├── DataLoader.py
│   ├── Transformations.py
│   ├── Utils.py
│   ├── logger.py
│
│── test_data/
│   ├── accounts/
│   ├── parties/
│   ├── party_address/
│   ├── invalid_data/
│   ├── output-sample/
│   ├── results/
│
│── output/                # Generated output (ignored in git)
│── invalid_data/          # Invalid output
│── metastore_db/          # Local Hive metastore
│
│── main.py                # Entry point
│── sbdl_submit.sh         # Spark submit script
│
│── test_pytest_sbdl.py
│── test_nutter_sbdl.py
│
│── Pipfile
│── .gitignore
│── README.md
```

---

## Output

### Valid Data

```id="3r94cz"
output/valid_data/
```

Partitioned by:

```id="2bz6y9"
batch_time=YYYY-MM-DD_HH-MM-SS/
```

---

### Invalid Data

```id="1r0q3y"
invalid_data/output/
```

---

## How to Run

### Start Kafka

```bash id="p9n7af"
zookeeper-server-start.sh config/zookeeper.properties
kafka-server-start.sh config/server.properties
```

### Create Topic

```bash id="l0y2qx"
kafka-topics.sh --create --topic <topic-name> --bootstrap-server localhost:9092
```

### Generate & Push Data (DEV)

```bash id="n0h4lu"
python lib/DataGen.py
```

### Run Spark Streaming Job

```bash id="a3k9mw"
python main.py
```

OR

```bash id="v7x8zp"
sh sbdl_submit.sh
```

---

## Testing

```bash id="z2p8lo"
pytest
```

---

## Challenges & Learnings

* Handling **nested and double-encoded JSON**
* Debugging **streaming pipelines (offsets, empty batches)**
* Managing **checkpointing and recovery**
* Designing **end-to-end streaming architecture**
* Implementing **environment-based ingestion (JSON & Hive)**

---

## Future Improvements

* Integrate with **AWS S3**
* Add **Delta Lake**
* Implement **monitoring & alerting**
* Add **Airflow orchestration**

---

## Author

**Likitha K**

---

## ⭐ If you like this project

Give it a star ⭐ on GitHub!