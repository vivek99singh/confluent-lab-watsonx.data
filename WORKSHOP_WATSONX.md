# Workshop: Real-Time AI Marketing Pipeline with Confluent and watsonx.data

## Overview

This workshop demonstrates how to build a **real-time AI-powered marketing pipeline** for the hospitality industry using Confluent Cloud and IBM watsonx.data. You play the role of a data engineer at *River Hotels* to create an end-to-end architecture that transforms raw customer interactions into personalized marketing campaigns.

## Architecture

```
┌─────────────────┐     ┌──────────────────────────────────────────────────┐
│   PostgreSQL    │     │              Confluent Cloud                      │
│   (Neon.tech)   │────▶│  CDC Connector ──▶ Kafka Topics                  │
│                 │     │                      │                            │
│  • customers    │     │  Data Generator ──▶  ├── clickstream             │
│  • hotels       │     │                      ├── bookings                │
└─────────────────┘     │                      ├── reviews                 │
                        │                      ├── riverhotel.cdc.customer │
                        │                      └── riverhotel.cdc.hotel    │
                        │                                                  │
                        │  Flink SQL ──▶ Stream Processing                 │
                        │    • Temporal joins (bookings + customer + hotel) │
                        │    • denormalized_hotel_bookings                  │
                        │    • reviews_with_sentiment (passthrough)         │
                        │                                                  │
                        │  Tableflow ──▶ Apache Iceberg (S3)               │
                        │    • clickstream                                  │
                        │    • denormalized_hotel_bookings                  │
                        │    • reviews_with_sentiment                       │
                        └──────────────────┬───────────────────────────────┘
                                           │
                                           ▼
                        ┌──────────────────────────────────────────────────┐
                        │              AWS S3 Bucket                        │
                        │         (Apache Iceberg Tables)                   │
                        └──────────────────┬───────────────────────────────┘
                                           │
                        ┌──────────────────┴───────────────────────────────┐
                        │                                                  │
                        ▼                                                  ▼
         ┌──────────────────────────┐              ┌────────────────────────────┐
         │    IBM watsonx.data      │              │   AI Marketing Agent       │
         │    (Lakehouse)           │              │   (Python)                 │
         │                          │              │                            │
         │  • Presto SQL Engine     │              │  • PyIceberg (data access) │
         │  • Interactive Analytics │              │  • Google Gemini (AI)      │
         │  • hotel_performance     │              │  • Sentiment Analysis      │
         │    view                  │              │  • Review Summarization    │
         │  • Business Intelligence │              │  • Social Media Generation │
         └──────────────────────────┘              │  • Customer Targeting      │
                                                   └────────────────────────────┘
```

## Technology Stack

| Component | Technology | Purpose |
|-----------|-----------|---------|
| Source Database | PostgreSQL (Neon.tech) | Customer & hotel master data |
| CDC | Confluent PostgreSQL CDC Connector | Real-time change capture |
| Streaming | Apache Kafka (Confluent Cloud) | Event streaming platform |
| Stream Processing | Apache Flink SQL | Temporal joins, data enrichment |
| Table Format | Apache Iceberg | Open table format for analytics |
| Data Materialization | Confluent Tableflow | Kafka → Iceberg tables (S3) |
| Object Storage | AWS S3 | Iceberg table storage |
| Lakehouse | IBM watsonx.data | SQL analytics, BI |
| AI/LLM | Google Gemini / IBM watsonx.ai | Sentiment, summarization, content generation |
| Agent Runtime | Python + PyIceberg | Marketing automation agent |

## Datasets

| Dataset | Source | Description |
|---------|--------|-------------|
| Customers | PostgreSQL CDC | Customer profiles (email, name, rewards) |
| Hotels | PostgreSQL CDC | Hotel properties (name, category, city, description) |
| Clickstream | Kafka (datagen) | Website interactions (page-view, page-click, booking-click) |
| Bookings | Kafka (datagen) | Reservation transactions |
| Reviews | Kafka (datagen) | Customer feedback with ratings |

## Prerequisites

- Confluent Cloud account (free trial with $400 credit)
- IBM Cloud account with watsonx.data (Lite or Enterprise plan)
- AWS account (for S3 bucket)
- Neon.tech account (free PostgreSQL)
- Google AI Studio API key (free) and/or IBM watsonx.ai (Lite plan — free, 300K tokens)
- Docker (for data generator)
- Python 3.10+

## Deployment Modes

### What Terraform Automates (terraform/watsonx/)

| Resource | Automated |
|----------|-----------|
| Confluent Cloud Environment | ✅ |
| Kafka Basic Cluster | ✅ |
| Schema Registry | ✅ |
| Flink Compute Pool | ✅ |
| Tableflow Provider Integration (AWS) | ✅ |
| Tableflow on clickstream topic (Iceberg) | ✅ |
| Flink ALTER TABLE statements (watermarks, changelog mode) | ✅ |
| AWS S3 Bucket | ✅ |
| AWS IAM Role (for Confluent Tableflow) | ✅ |
| AWS IAM User (for watsonx.data S3 access) | ✅ |
| Data generator connection files | ✅ |

### What You Do Manually

| Step | Why Manual |
|------|-----------|
| Neon.tech PostgreSQL setup (create DB, tables, publication, enable logical replication) | Cloud service — no Terraform provider available for Neon free tier |
| Build and run data generator Docker image (`docker build` + `./run.sh`) | Java app that populates PostgreSQL and produces events to Kafka; runs locally in Docker |
| CDC Connector creation (Confluent Cloud UI) | Requires PostgreSQL data to be present first; can be added to Terraform later |
| Flink CTAS statements (denormalized_hotel_bookings, reviews_with_sentiment) | Depends on CDC topics being populated |
| Tableflow on CTAS topics (denormalized_hotel_bookings, reviews_with_sentiment) | Topics must exist first (created by Flink CTAS) |
| watsonx.data: Register S3 storage + create catalog + associate engines | IBM Cloud UI (no Terraform provider for watsonx.data) |
| watsonx.data: Create SQL views (hotel_performance, etc.) | Interactive SQL in watsonx.data Query Workspace |
| AI Marketing Agent: Configure `.env` and run Python script | Local Python execution |

## Lab Steps (Detailed)

> **⚠️ Execute labs in order.** Each lab depends on the previous one:
> - Lab 1 → creates infrastructure and data
> - Lab 2 → requires PostgreSQL data from Lab 1
> - Lab 3 → requires CDC topics from Lab 2
> - Lab 4 → requires Flink CTAS topics from Lab 3
> - Lab 5 → requires S3 data from Lab 4 (wait 10-15 min for Tableflow sync)
> - Lab 6 → requires all previous labs complete

### Lab 1: Infrastructure Setup (~20 min)

#### 1.1 Neon.tech PostgreSQL

1. Sign up at https://neon.tech (free, no credit card)
2. Create a new project (e.g., `confluent_lab`)
3. Go to **Settings** → **Replication** → Enable **logical replication**
4. Create database `riverhotel` in the SQL Editor
5. Switch to `riverhotel` database and run:

```sql
CREATE SCHEMA cdc;

CREATE TABLE cdc.customer (
  customer_id VARCHAR(50) PRIMARY KEY,
  email VARCHAR(255),
  first_name VARCHAR(100),
  last_name VARCHAR(100),
  birth_date VARCHAR(10),
  rewards_points INTEGER,
  created_at TIMESTAMP,
  updated_at TIMESTAMP
);

CREATE TABLE cdc.hotel (
  hotel_id VARCHAR(50) PRIMARY KEY,
  name VARCHAR(255),
  category VARCHAR(50),
  description TEXT,
  city VARCHAR(100),
  country VARCHAR(100),
  room_capacity INTEGER,
  available_rooms INTEGER,
  created_at TIMESTAMP,
  updated_at TIMESTAMP
);

CREATE USER debezium WITH PASSWORD 'your-password' REPLICATION;
GRANT ALL ON SCHEMA cdc TO debezium;
GRANT ALL ON ALL TABLES IN SCHEMA cdc TO debezium;
ALTER DEFAULT PRIVILEGES IN SCHEMA cdc GRANT ALL ON TABLES TO debezium;
CREATE PUBLICATION dbz_publication FOR TABLE cdc.customer, cdc.hotel;
```

6. Note down:
   - Direct host (non-pooler): `ep-xxxxx.region.aws.neon.tech`
   - Database: `riverhotel`
   - User: `debezium`
   - Password: your chosen password

#### 1.2 Confluent Cloud + AWS (via Terraform)

**Prerequisites before running Terraform:**

1. **Terraform CLI** installed (v1.5+): https://developer.hashicorp.com/terraform/install
2. **AWS CLI** installed and configured: https://docs.aws.amazon.com/cli/latest/userguide/install-cliv2.html
   ```bash
   aws configure  # Enter your Access Key ID, Secret, region (us-east-1)
   ```
3. **Confluent Cloud account**: https://confluent.cloud (free trial gives $400 credit)
4. **AWS account** with programmatic access
5. **Confluent Cloud API Key** (Cloud resource management scope):
   - Go to https://confluent.cloud → top-right menu → **API keys** → **Add API key**
   - Select **Cloud resource management** scope
   - Note the key and secret

5. **AWS Access Key**:
   - Go to AWS Console → IAM → Users → your user → **Security credentials** → **Create access key**
   - Note the Access Key ID and Secret Access Key

**Configure Terraform variables:**

```bash
cd terraform/watsonx
cp terraform.tfvars.sample terraform.tfvars
```

Edit `terraform.tfvars` with your values:

```hcl
# Your identifier (lowercase, used in resource names)
prefix     = "vivek"
aws_region = "us-east-1"

# AWS credentials (from IAM user)
aws_access_key_id     = "AKIA..."
aws_secret_access_key = "your-aws-secret"

# Confluent Cloud (from Cloud API key created above)
confluent_cloud_api_key    = "your-confluent-cloud-api-key"
confluent_cloud_api_secret = "your-confluent-cloud-api-secret"
confluent_cloud_email      = "your-email@example.com"
cc_environment_id          = ""  # Leave empty to create a new environment

# Neon PostgreSQL (from Lab 1.1 — Terraform does NOT create Neon resources,
# it only uses these credentials to generate the data generator connection file)
neon_postgres_host     = "ep-xxxxx.us-east-1.aws.neon.tech"
neon_postgres_user     = "debezium"
neon_postgres_password = "your-debezium-password"
```

**How Terraform authenticates:**

| Provider | Authentication Method |
|----------|----------------------|
| **AWS** | Access Key ID + Secret Access Key (from `terraform.tfvars`) |
| **Confluent Cloud** | Cloud API Key + Secret (from `terraform.tfvars`) |

> **Note**: The AWS CLI must also be configured (`aws configure`) for the `null_resource` that updates the IAM trust policy via `aws iam update-assume-role-policy`.

**How the S3 ↔ Confluent trust is established (automated by Terraform):**

1. Terraform creates an AWS IAM Role with S3 permissions and a temporary trust policy
2. Terraform creates a Confluent Provider Integration, passing the IAM Role ARN
3. Confluent returns its own IAM Role ARN + External ID
4. Terraform updates the AWS IAM Role trust policy with Confluent's exact ARN + External ID
5. Confluent can now assume the role to write Iceberg data to your S3 bucket

This is the same 5-step process you did manually in the UI, but fully automated.

**Run Terraform:**

```bash
terraform init    # Downloads providers (confluent, aws, random)
terraform plan    # Preview what will be created
terraform apply   # Deploy (type 'yes' to confirm)
```

**What Terraform creates:**

| Resource | Details |
|----------|---------|
| Confluent Environment | New environment for the workshop |
| Kafka Basic Cluster | In us-east-1, cheapest tier |
| Schema Registry | Essentials package |
| Service Account + API Keys | For Kafka, Schema Registry, Flink |
| Flink Compute Pool | 5 CFUs in us-east-1 |
| Flink ALTER TABLE statements | Configures CDC topics with changelog mode |
| AWS S3 Bucket | `<prefix>-watsonx-tableflow-<suffix>` |
| AWS IAM Role | For Confluent Tableflow to write to S3 |
| AWS IAM User | For watsonx.data to read from S3 |
| Tableflow Provider Integration | Links Confluent to your S3 bucket |
| Tableflow on `clickstream` | Iceberg format, writing to your S3 |
| Data generator config files | `data/connections/postgres.json` and `confluent.json` |

**After Terraform completes, note the outputs:**

```bash
terraform output confluent          # Cluster ID, bootstrap server, SR endpoint
terraform output aws                # S3 bucket name, IAM role ARN
terraform output watsonx_s3_credentials  # Access key for watsonx.data (sensitive)
```

> ⚠️ `watsonx_s3_credentials` is marked sensitive. To view: `terraform output -json watsonx_s3_credentials`

**Cleanup (when done with workshop):**

```bash
terraform destroy   # Removes all resources (type 'yes' to confirm)
```

#### 1.3 Data Generator

The data generator is a **Java application** packaged as a Docker image. It connects to both PostgreSQL (Neon) and Kafka (Confluent Cloud) to populate the workshop with synthetic River Hotels data. You need Docker installed on your machine to run it.

> **Note**: If you ran Terraform, it already generated `data/connections/postgres.json` and `data/connections/confluent.json` with the correct values. Skip to step 3.

1. (Skip if Terraform was used) Copy connection templates:
```bash
cp data/connections/postgres.json.sample data/connections/postgres.json
cp data/connections/confluent.json.sample data/connections/confluent.json
```

2. (Skip if Terraform was used) Edit `data/connections/postgres.json`:
```json
{
  "kind": "postgres",
  "tablePolicy": "create",
  "connectionConfigs": {
    "host": "ep-xxxxx.region.aws.neon.tech",
    "port": 5432,
    "username": "debezium",
    "password": "your-password",
    "db": "riverhotel"
  }
}
```
> ⚠️ Use the **direct** (non-pooler) Neon host. The pooler host contains `-pooler` in the name — do NOT use that.

Edit `data/connections/confluent.json`:
```json
{
  "kind": "kafka",
  "logLevel": "ERROR",
  "producerConfigs": {
    "bootstrap.servers": "pkc-xxxxx.region.aws.confluent.cloud:9092",
    "schema.registry.url": "https://psrc-xxxxx.region.aws.confluent.cloud",
    "basic.auth.user.info": "<SR_API_KEY>:<SR_API_SECRET>",
    "basic.auth.credentials.source": "USER_INFO",
    "key.serializer": "org.apache.kafka.common.serialization.StringSerializer",
    "value.serializer": "io.confluent.kafka.serializers.KafkaAvroSerializer",
    "sasl.jaas.config": "org.apache.kafka.common.security.plain.PlainLoginModule required username='<KAFKA_API_KEY>' password='<KAFKA_API_SECRET>';",
    "sasl.mechanism": "PLAIN",
    "security.protocol": "SASL_SSL",
    "auto.register.schemas": "true",
    "use.latest.version": "true"
  }
}
```
> ⚠️ The Schema Registry API key is **different** from the Kafka cluster API key. Create it separately in Confluent Cloud → Stream Governance → Credentials.

3. Build the Docker image (one-time):
```bash
cd data-generator
docker build -t workshop-datagen:latest .
```

4. Run the data generator:
```bash
./run.sh /home/data/java-datagen-configuration.json
```

5. Wait for all 4 stages to complete (~3-5 minutes):
   - Stage 1: 1000 customers + 30 hotels → PostgreSQL
   - Stage 2: 500 customer updates + 300 hotel updates → PostgreSQL
   - Stage 3: 2000 clickstream + 1000 bookings → Kafka
   - Stage 4: 300 reviews + continuous streaming → Kafka

   You'll see logs like:
   ```
   [main] INFO ... === Stage 1 complete ===
   [main] INFO ... === Stage 2 complete ===
   [main] INFO ... === Stage 3 complete ===
   [main] INFO ... === Stage 4 (6 generators: [...]) ===
   ```

6. Once Stage 4 starts streaming, you can Ctrl+C after a minute (or let it run for more data).

7. Verify:
   - **Neon SQL Editor**: `SELECT COUNT(*) FROM cdc.customer;` → ~1000 rows
   - **Confluent Cloud** → Topics: `bookings`, `clickstream`, `reviews` show messages in the Messages tab

### Lab 2: CDC Connector (~5 min)

1. In Confluent Cloud → **Connectors** → **Add connector** → **PostgreSQL CDC Source V2**
2. Configure:

| Field | Value |
|-------|-------|
| Kafka credentials | Your cluster API key |
| Database hostname | `ep-xxxxx.region.aws.neon.tech` (direct, non-pooler) |
| Database port | `5432` |
| Database name | `riverhotel` |
| Database user | `debezium` |
| Database password | Your debezium password |
| SSL mode | `require` |
| Topic prefix | `riverhotel` |
| Slot name | `debezium` |
| Publication name | `dbz_publication` |
| Publication autocreate mode | `filtered` |
| Table include list | `cdc.customer,cdc.hotel` |
| Output format | `AVRO` |
| After-state only | `true` |
| Snapshot mode | `initial` |
| Tasks | `1` |

3. Launch connector
4. Verify topics `riverhotel.cdc.customer` and `riverhotel.cdc.hotel` appear with messages

> ⚠️ **Cost**: Connector costs $0.50/hr. Delete when not in use.

### Lab 3: Stream Processing with Flink SQL (~15 min)

1. In Confluent Cloud → **Flink** → open your compute pool → **SQL Workspace**
2. Select your environment and cluster in the catalog/database dropdowns
3. Run each statement from `flink_statements.sql` in order:

**Step 3.1: Configure CDC topics**
```sql
ALTER TABLE `riverhotel.cdc.customer` SET ('changelog.mode' = 'upsert');
ALTER TABLE `riverhotel.cdc.hotel` SET ('changelog.mode' = 'upsert');
```

**Step 3.2: Create denormalized bookings** (run in Streaming mode)
```sql
SET 'client.statement-name' = 'denormalized-hotel-bookings';

CREATE TABLE denormalized_hotel_bookings (
  PRIMARY KEY (`booking_id`) NOT ENFORCED
) WITH (
  'changelog.mode' = 'upsert',
  'kafka.cleanup-policy' = 'compact'
) AS
SELECT
  b.`booking_id`,
  h.`hotel_id`,
  h.`name` AS `hotel_name`,
  h.`description` AS `hotel_description`,
  h.`category` AS `hotel_category`,
  h.`city` AS `hotel_city`,
  h.`country` AS `hotel_country`,
  b.`price` AS `booking_amount`,
  b.`occupants` AS `guest_count`,
  b.`created_at` AS `booking_date`,
  b.`check_in`,
  b.`check_out`,
  c.`email` AS `customer_email`,
  c.`first_name` AS `customer_first_name`,
  c.`rewards_points` AS `customer_rewards_points`
FROM `bookings` b
  JOIN `riverhotel.cdc.customer` AS c
    ON c.`email` = b.`customer_email`
  JOIN `riverhotel.cdc.hotel` AS h
    ON h.`hotel_id` = b.`hotel_id`;
```

**Step 3.3: Create reviews passthrough** (run in Streaming mode)
```sql
SET 'client.statement-name' = 'hotel-reviews-passthrough';

CREATE TABLE reviews_with_sentiment (
  PRIMARY KEY (`review_id`) NOT ENFORCED
) WITH (
  'changelog.mode' = 'upsert',
  'kafka.cleanup-policy' = 'compact'
) AS
SELECT
  `review_id`,
  `hotel_id`,
  `review_rating`,
  `review_text`,
  `created_at`
FROM `reviews`;
```

4. Verify both statements show as **Running** in Flink → Statements

### Lab 4: Tableflow + S3 Integration (~10 min)

> If you used Terraform, the S3 bucket, IAM role, and provider integration are already created. Tableflow is enabled on `clickstream`. You only need to enable it on the two CTAS topics.

For each topic (`denormalized_hotel_bookings`, `reviews_with_sentiment`):

1. Go to **Topics** → click the topic
2. Click **Enable Tableflow**
3. Select **Iceberg** format
4. Choose **Store in your own bucket**
5. Select your provider integration from the dropdown
6. Enter your S3 bucket name (from Terraform output)
7. Click **Launch**

Verify: Wait 10-15 minutes, then check your S3 bucket for Parquet data files.

### Lab 5: watsonx.data Lakehouse (~15 min)

#### 5.1 Provision watsonx.data

1. Go to https://cloud.ibm.com → Catalog → search "watsonx.data" → Create (Lite plan)
2. Wait for provisioning (~2-3 minutes)

#### 5.2 Register S3 Storage

1. Go to **Infrastructure Manager** → **Add component** → **Amazon S3**
2. Fill in:
   - Display name: `confluent-tableflow-s3`
   - Bucket name: your S3 bucket (from Terraform output)
   - Region: `us-east-1`
   - Endpoint: `https://s3.us-east-1.amazonaws.com`
   - Access key / Secret key: from Terraform output (`terraform output watsonx_s3_credentials`)
3. Click **Test connection** → verify success
4. Toggle **Associate Catalog** → name it (e.g., `confluent_tableflow_new`)
5. Click **Associate**

#### 5.3 Associate with Engine

1. Click on the new catalog → **Manage associations** → check **Starter (Presto)**
2. Save and restart engine

#### 5.4 Query Data

In **Query workspace** (Engine: Starter):

```sql
-- List schemas
SHOW SCHEMAS FROM confluent_tableflow_new;

-- Query tables (use GUIDs from left panel)
SELECT * FROM confluent_tableflow_new.v1."<guid>" LIMIT 10;
```

> **Tip: Identifying GUIDs** — Expand each table in the left panel to see its columns. Match by:
> - **clickstream**: has `activity_id`, `customer_email`, `hotel_id`, `action`, `url`
> - **denormalized_hotel_bookings**: has `booking_id`, `hotel_name`, `hotel_category`, `booking_amount`
> - **reviews_with_sentiment**: has `review_id`, `review_rating`, `review_text`

#### 5.5 Create Analytics Views

Once you identify which GUID maps to which topic (by checking columns), create views:

```sql
CREATE VIEW confluent_tableflow_new.v1.bookings_view AS
SELECT booking_id, hotel_id, hotel_name, hotel_description, hotel_category,
       hotel_city, hotel_country, booking_amount, guest_count, booking_date,
       customer_email, customer_first_name, customer_rewards_points
FROM confluent_tableflow_new.v1."<bookings-guid>";

CREATE VIEW confluent_tableflow_new.v1.clickstream_view AS
SELECT activity_id, customer_email, hotel_id, action, event_duration, url, created_at
FROM confluent_tableflow_new.v1."<clickstream-guid>";

CREATE VIEW confluent_tableflow_new.v1.reviews_view AS
SELECT review_id, hotel_id, review_rating, review_text, created_at
FROM confluent_tableflow_new.v1."<reviews-guid>";

CREATE VIEW confluent_tableflow_new.v1.hotel_performance AS
WITH booking_metrics AS (
  SELECT hotel_id, MAX(hotel_name) AS hotel_name, MAX(hotel_city) AS hotel_city,
         MAX(hotel_country) AS hotel_country, MAX(hotel_category) AS hotel_category,
         MAX(hotel_description) AS hotel_description,
         COUNT(*) AS total_bookings_count, SUM(guest_count) AS total_guest_count,
         SUM(booking_amount) AS total_booking_amount
  FROM confluent_tableflow_new.v1."<bookings-guid>"
  GROUP BY hotel_id
),
review_metrics AS (
  SELECT hotel_id, CAST(AVG(review_rating) AS DECIMAL(10,2)) AS average_review_rating,
         COUNT(*) AS review_count
  FROM confluent_tableflow_new.v1."<reviews-guid>"
  GROUP BY hotel_id
)
SELECT bm.*, rm.average_review_rating, rm.review_count
FROM booking_metrics bm
LEFT JOIN review_metrics rm ON rm.hotel_id = bm.hotel_id;
```

### Lab 6: AI Marketing Agent (~15 min)

#### 6.1 Setup

```bash
cd /path/to/workshop-tableflow-watsonx
python3 -m venv venv
source venv/bin/activate
pip install "pyiceberg[rest,pandas]" pyarrow requests
```

#### 6.2 Configure Environment

```bash
cp .env.sample .env
```

Edit `.env` with your values:
- `GEMINI_API_KEY`: from https://aistudio.google.com/apikey
- `TABLEFLOW_URI`: In Confluent Cloud → your cluster → **Tableflow** (left menu) → copy the **REST Catalog Endpoint** (top-right "API access" section)
- `TABLEFLOW_CREDENTIAL`: Create a Tableflow API key: Confluent Cloud → Tableflow → **Create/View API keys** → create key scoped to **Tableflow** → format as `<key>:<secret>`
- `TABLEFLOW_WAREHOUSE`: your Kafka cluster ID (visible in Cluster Settings, e.g., `lkc-xxxxx`)
- `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`: from `terraform output -json watsonx_s3_credentials`

Load the env vars:
```bash
export $(cat .env | xargs)
```

#### 6.3 Run the Agent

```bash
python marketing_agent_pyiceberg.py Resort
```

Expected output:
```
======================================================================
🏨 RIVER HOTELS AI MARKETING AGENT (PyIceberg + Gemini)
======================================================================

📋 Category: Resort
----------------------------------------------------------------------

🔍 Step 1: Finding hotel to promote...
   ✅ River Cologne Spa | Cologne, Germany
   ⭐ 4.0 (44 reviews) | 📊 52 bookings

🎭 Step 2: Sentiment analysis...
   Cleanliness: Positive - Guests praise spotless rooms...
   Amenities: Positive - Pool, spa, and dining highlighted...
   Service: Positive - Staff warmth and professionalism noted...

📝 Step 3: Review summary...
   1. Impeccable cleanliness throughout the property
   2. Exceptional pool and spa facilities
   3. Warm, professional staff service

📱 Step 4: Social media post...
   🌊 Escape to River Cologne Spa! Pristine pools, spotless
   suites & service that goes above and beyond ✨ #Cologne

👥 Step 5: Target customers...
   Found 10 targets:
   - marla.daniel@yahoo.com (views:7, clicks:2, bookings:0)
   ...

======================================================================
✅ MARKETING CAMPAIGN READY!
======================================================================
```

Try other categories: `Economy`, `Luxury`, `Extended Stay`, `Airport`

## Cost Estimate

| Component | Cost | Notes |
|-----------|------|-------|
| Confluent Cloud | $0 | $400 free trial covers Basic cluster, Flink, Tableflow, connectors |
| watsonx.data | $0 | Lite plan (30 days) |
| watsonx.ai | $0 | Lite plan (300K tokens/month free) |
| AWS S3 | ~$0.01 | Minimal storage for demo data |
| Neon.tech | $0 | Free tier PostgreSQL |
| Google Gemini | $0 | Free tier (15 RPM) |
| **Total** | **< €5** | Well within €15-20 budget |

⚠️ **Cost Tips**:
- Delete CDC connector when not in use ($0.50/hr)
- Stop Flink statements when not running (CFU charges)
- Basic Kafka cluster has no hourly charge

## Files

| File | Description |
|------|-------------|
| `marketing_agent_pyiceberg.py` | AI agent using PyIceberg + Gemini (recommended) |
| `marketing_agent_presto.py` | AI agent using watsonx.data Presto + Gemini (requires proper IBM auth) |
| `flink_statements.sql` | Flink SQL CTAS statements to run in Confluent Cloud SQL Workspace |
| `.env.sample` | Environment variables template for the AI agent |
| `data/connections/postgres.json.sample` | PostgreSQL connection config template |
| `data/connections/confluent.json.sample` | Kafka + Schema Registry connection config template |
| `terraform/watsonx/` | Terraform to deploy Confluent Cloud + AWS infrastructure |
| `data-generator/` | Java data generator for synthetic hotel data |

## Confluent Cloud Tier Limitations & Impact

This workshop uses the **Essentials** Stream Governance package and **Basic** Kafka cluster to minimize cost. This introduces two limitations:

### 1. Temporal Joins Not Possible (CDC Primary Key Issue)

**Problem**: Flink temporal joins require joining on the **primary key** of the dimension table. The Confluent CDC connector sets the Kafka message key (and thus the Flink primary key) to the source table's primary key column (`customer_id`). However, the bookings topic references customers by `email`, not `customer_id`.

**Why it matters**: Temporal joins (`FOR SYSTEM_TIME AS OF`) provide point-in-time lookups — ensuring you get the customer/hotel data as it existed at the time of the booking. This is semantically correct for slowly-changing dimensions.

**Workaround used**: Regular `JOIN` instead of temporal join. This works correctly for this workshop because customer/hotel data changes infrequently. The results are identical in practice.

**To enable temporal joins** (if needed):
- Configure the CDC connector to use `email` as the Kafka message key (via SMT or key configuration)
- Or use `ALTER TABLE ... MODIFY PRIMARY KEY (email) NOT ENFORCED` — which requires the distribution key to also be changed (not supported on Essentials tier)

### 2. AI_SENTIMENT Not Available (Requires Advanced Package)

**Problem**: The `AI_SENTIMENT()` built-in Flink function is only available with the **Advanced** Stream Governance package or higher. On Essentials, calling it returns: `Function 'AI_SENTIMENT' does not exist or you do not have permission to access it.`

**Why it matters**: The original workshop uses `AI_SENTIMENT` to perform aspect-based sentiment analysis (cleanliness, amenities, service) directly in the streaming pipeline — enriching every review in real-time as it flows through Flink.

**Workaround used**: Reviews are passed through Flink without sentiment enrichment. Sentiment analysis is performed later by the AI marketing agent using Google Gemini or IBM watsonx.ai. This actually provides a **richer demo story** — showing how external LLMs can be integrated for AI enrichment.

**Cost to enable Advanced package**: ~$0.60+/CFU-hour. For a 10 CFU pool running 1 hour, that's ~$6. If you want to demonstrate `AI_SENTIMENT` in Flink, enable the Advanced package temporarily and use the original CTAS statement from `terraform/modules/confluent-flink-ctas/main.tf`.

### Summary of Tier Impact

| Feature | Essentials (used) | Advanced (original workshop) |
|---------|-------------------|------------------------------|
| Temporal joins | ⚠️ Limited (PK/distribution constraints) | ✅ Full support |
| AI_SENTIMENT | ❌ Not available | ✅ Available |
| AI_GENERATE | ❌ Not available | ✅ Available |
| Schema Registry | ✅ Available | ✅ Available |
| Tableflow | ✅ Available | ✅ Available |
| Flink CTAS | ✅ Available | ✅ Available |
| Regular JOINs | ✅ Available | ✅ Available |

## Troubleshooting

| Issue | Solution |
|-------|----------|
| CDC connector fails | Verify Neon.tech logical replication enabled, use direct (non-pooler) host |
| Schema Registry auth error | Create SR-specific API key (not cluster key) |
| Tableflow not syncing | Wait 10-15 minutes for initial materialization |
| watsonx.data "catalog not found" | Restart Presto engine after adding catalog |
| watsonx.data "no associated buckets" | Confluent Managed Storage not supported with Presto; use own S3 |
| Gemini quota exceeded | Wait 45-60 seconds between runs (free tier rate limit) |
| Presto 401 auth error | Verify IAM API key and user format (`ibmlhapikey_<service-id>`); use PyIceberg as alternative |

## Cleanup

1. **Confluent Cloud**: Delete CDC connector, stop Flink statements, disable Tableflow
2. **AWS**: Delete S3 bucket contents and bucket, delete IAM role
3. **Neon.tech**: Delete project (or leave — free tier)
4. **watsonx.data**: Remove catalogs and storage registrations
