# ===============================
# Confluent + AWS Terraform (for watsonx.data workshop)
# ===============================
# Deploys: Confluent Cloud (Kafka, Flink, Tableflow) + AWS (S3, IAM)
# Does NOT deploy: watsonx.data (provisioned separately via IBM Cloud)

terraform {
  required_providers {
    confluent = {
      source  = "confluentinc/confluent"
      version = ">= 2.64.0"
    }
    aws = {
      source  = "hashicorp/aws"
      version = ">= 5.0"
    }
    random = {
      source  = "hashicorp/random"
      version = ">= 3.0"
    }
    null = {
      source  = "hashicorp/null"
      version = ">= 3.0"
    }
  }
}

provider "confluent" {
  cloud_api_key    = var.confluent_cloud_api_key
  cloud_api_secret = var.confluent_cloud_api_secret
}

provider "aws" {
  region     = var.aws_region
  access_key = var.aws_access_key_id
  secret_key = var.aws_secret_access_key
}

resource "random_id" "suffix" {
  byte_length = 4
}

locals {
  prefix = "${var.prefix}-watsonx"
  suffix = random_id.suffix.hex
}

# ===============================
# Confluent Cloud Environment + Cluster
# ===============================

module "confluent_platform" {
  source = "../modules/confluent-platform"

  prefix          = local.prefix
  resource_suffix = local.suffix
  cloud           = "AWS"
  cloud_region    = var.aws_region
  environment_id  = var.cc_environment_id
  user_email      = var.confluent_cloud_email
}

# ===============================
# Confluent Flink Compute Pool
# ===============================

module "flink" {
  source = "../modules/confluent-flink"

  prefix                      = local.prefix
  resource_suffix             = local.suffix
  cloud                       = "AWS"
  cloud_region                = var.aws_region
  environment_id              = module.confluent_platform.environment_id
  service_account_id          = module.confluent_platform.service_account_id
  service_account_api_version = module.confluent_platform.service_account_api_version
  service_account_kind        = module.confluent_platform.service_account_kind

  depends_on = [module.confluent_platform]
}

# ===============================
# AWS S3 Bucket for Tableflow
# ===============================

resource "aws_s3_bucket" "tableflow" {
  bucket        = "${local.prefix}-tableflow-${local.suffix}"
  force_destroy = true

  tags = {
    Project = "river-hotels-watsonx"
    ManagedBy = "terraform"
  }
}

# ===============================
# AWS IAM Role for Confluent Tableflow
# ===============================
# Two-phase approach:
# Phase 1: Create role with a temporary trust policy (allows Confluent account)
# Phase 2: After provider integration is created, update trust with exact ARN + external ID

resource "aws_iam_role" "tableflow" {
  name = "${local.prefix}-tableflow-role-${local.suffix}"

  # Phase 1: Temporary trust policy (will be updated after provider integration)
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect    = "Allow"
        Principal = { AWS = "*" }
        Action    = "sts:AssumeRole"
        Condition = {
          StringLike = { "aws:PrincipalArn" = "arn:aws:iam::*:role/cspi-*" }
        }
      }
    ]
  })
}

resource "aws_iam_role_policy" "tableflow_s3" {
  name = "tableflow-s3-access"
  role = aws_iam_role.tableflow.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:GetBucketLocation", "s3:ListBucketMultipartUploads", "s3:ListBucket"]
        Resource = [aws_s3_bucket.tableflow.arn]
      },
      {
        Effect   = "Allow"
        Action   = ["s3:PutObject", "s3:PutObjectTagging", "s3:GetObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
        Resource = ["${aws_s3_bucket.tableflow.arn}/*"]
      }
    ]
  })
}

# ===============================
# Confluent Tableflow Provider Integration
# ===============================

module "tableflow" {
  source = "../modules/confluent-tableflow"

  prefix          = local.prefix
  resource_suffix = local.suffix
  environment_id  = module.confluent_platform.environment_id
  cloud_provider  = "aws"

  customer_iam_role_arn = aws_iam_role.tableflow.arn

  depends_on = [module.confluent_platform, aws_iam_role.tableflow]
}

# ===============================
# Phase 2: Update IAM trust policy with Confluent's actual ARN + External ID
# ===============================

resource "null_resource" "update_trust_policy" {
  provisioner "local-exec" {
    command = <<-EOT
      aws iam update-assume-role-policy \
        --role-name ${aws_iam_role.tableflow.name} \
        --policy-document '{
          "Version": "2012-10-17",
          "Statement": [
            {
              "Effect": "Allow",
              "Principal": { "AWS": "${module.tableflow.iam_role_arn}" },
              "Action": "sts:AssumeRole",
              "Condition": {
                "StringEquals": { "sts:ExternalId": "${module.tableflow.external_id}" }
              }
            },
            {
              "Effect": "Allow",
              "Principal": { "AWS": "${module.tableflow.iam_role_arn}" },
              "Action": "sts:TagSession"
            }
          ]
        }'
    EOT
  }

  triggers = {
    tableflow_arn = module.tableflow.iam_role_arn
    external_id   = module.tableflow.external_id
  }

  depends_on = [module.tableflow]
}

# ===============================
# AWS IAM User for watsonx.data access to S3
# ===============================

resource "aws_iam_user" "watsonx" {
  name = "${local.prefix}-watsonx-user-${local.suffix}"
}

resource "aws_iam_user_policy" "watsonx_s3" {
  name = "watsonx-s3-read"
  user = aws_iam_user.watsonx.name

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:ListBucket", "s3:GetBucketLocation"]
        Resource = [aws_s3_bucket.tableflow.arn, "${aws_s3_bucket.tableflow.arn}/*"]
      }
    ]
  })
}

resource "aws_iam_access_key" "watsonx" {
  user = aws_iam_user.watsonx.name
}

# ===============================
# Confluent Flink ALTER TABLE Statements
# ===============================

module "flink_statements" {
  source = "../modules/confluent-flink-statements"

  organization_id            = module.confluent_platform.organization_id
  environment_id             = module.confluent_platform.environment_id
  environment_name           = module.confluent_platform.environment_name
  kafka_cluster_display_name = module.confluent_platform.kafka_cluster_display_name
  compute_pool_id            = module.flink.compute_pool_id
  service_account_id         = module.confluent_platform.service_account_id
  flink_api_key              = module.flink.flink_api_key
  flink_api_secret           = module.flink.flink_api_secret
  flink_rest_endpoint        = module.flink.flink_rest_endpoint

  clickstream_topic = "clickstream"
  bookings_topic    = "bookings"
  reviews_topic     = "reviews"

  depends_on = [module.flink]
}

# ===============================
# Data Generator Connection Config
# ===============================

module "data_generator" {
  source = "../modules/data-generator"

  output_path                = "../../data/connections"
  postgres_hostname          = var.neon_postgres_host
  postgres_port              = 5432
  postgres_username          = var.neon_postgres_user
  postgres_password          = var.neon_postgres_password
  postgres_database          = "riverhotel"
  kafka_bootstrap_endpoint   = module.confluent_platform.bootstrap_endpoint_url
  kafka_api_key              = module.confluent_platform.kafka_api_key
  kafka_api_secret           = module.confluent_platform.kafka_api_secret
  schema_registry_endpoint   = module.confluent_platform.schema_registry_endpoint
  schema_registry_api_key    = module.confluent_platform.schema_registry_api_key
  schema_registry_api_secret = module.confluent_platform.schema_registry_api_secret

  depends_on = [module.confluent_platform]
}

# ===============================
# Enable Tableflow on Topics (Iceberg format)
# ===============================

resource "confluent_tableflow_topic" "clickstream" {
  environment {
    id = module.confluent_platform.environment_id
  }
  kafka_cluster {
    id = module.confluent_platform.kafka_cluster_id
  }

  display_name  = "clickstream"
  table_formats = ["ICEBERG"]

  byob_aws {
    bucket_name             = aws_s3_bucket.tableflow.id
    provider_integration_id = module.tableflow.provider_integration_id
  }

  credentials {
    key    = module.confluent_platform.kafka_api_key
    secret = module.confluent_platform.kafka_api_secret
  }

  depends_on = [module.flink_statements, null_resource.update_trust_policy]
}
