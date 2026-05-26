# Real-Time AI Marketing Pipeline: Confluent + watsonx.data

End-to-end workshop demonstrating a real-time AI-powered marketing pipeline using **Confluent Cloud**, **IBM watsonx.data**, and **Google Gemini / IBM watsonx.ai**.

## What You'll Build

A streaming data pipeline for *River Hotels* that:
1. Captures customer/hotel data via CDC (PostgreSQL → Kafka)
2. Enriches data with Flink SQL (temporal joins, denormalization)
3. Materializes Kafka topics as Apache Iceberg tables (Tableflow → S3)
4. Queries data from a lakehouse (watsonx.data)
5. Runs an AI marketing agent (sentiment analysis, content generation, customer targeting)

## Quick Start

See [WORKSHOP_WATSONX.md](WORKSHOP_WATSONX.md) for the full step-by-step guide.

```bash
# 1. Deploy infrastructure
cd terraform/watsonx
cp terraform.tfvars.sample terraform.tfvars  # Fill in your credentials
terraform init && terraform apply

# 2. Run data generator
cd ../../data-generator
docker build -t workshop-datagen:latest .
./run.sh /home/data/java-datagen-configuration.json

# 3. Run Flink SQL statements (in Confluent Cloud UI)
# See flink_statements.sql

# 4. Run AI marketing agent
python3 -m venv venv && source venv/bin/activate
pip install "pyiceberg[rest,pandas]" pyarrow requests
cp .env.sample .env  # Fill in your credentials
export $(cat .env | xargs)
python marketing_agent_pyiceberg.py Resort
```

## Architecture

```
PostgreSQL (Neon) → CDC Connector → Kafka → Flink SQL → Tableflow → S3 (Iceberg)
                                                                         ↓
                                                          watsonx.data (Presto) + AI Agent (Gemini/watsonx.ai)
```

## Repository Structure

```
├── WORKSHOP_WATSONX.md              # Full workshop documentation
├── marketing_agent_pyiceberg.py     # AI agent (PyIceberg + Gemini)
├── marketing_agent_presto.py        # AI agent (watsonx.data Presto + Gemini)
├── flink_statements.sql             # Flink SQL for stream processing
├── .env.sample                      # Environment variables template
├── terraform/watsonx/               # Infrastructure as Code
├── data-generator/                  # Java data generator (Docker)
├── data/connections/*.sample        # Connection config templates
└── data/generators-*/               # Data generation configs
```

## License

Apache 2.0
