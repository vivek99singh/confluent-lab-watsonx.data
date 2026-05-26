# ===============================
# Variables
# ===============================

variable "prefix" {
  description = "Prefix for resource names (e.g., your initials)"
  type        = string
  default     = "vivek"
}

variable "aws_region" {
  description = "AWS region"
  type        = string
  default     = "us-east-1"
}

variable "aws_access_key_id" {
  description = "AWS Access Key ID"
  type        = string
  sensitive   = true
}

variable "aws_secret_access_key" {
  description = "AWS Secret Access Key"
  type        = string
  sensitive   = true
}

# ===============================
# Confluent Cloud
# ===============================

variable "confluent_cloud_api_key" {
  description = "Confluent Cloud API Key (cloud resource management)"
  type        = string
  sensitive   = true
}

variable "confluent_cloud_api_secret" {
  description = "Confluent Cloud API Secret"
  type        = string
  sensitive   = true
}

variable "confluent_cloud_email" {
  description = "Confluent Cloud account email"
  type        = string
}

variable "cc_environment_id" {
  description = "Existing Confluent Cloud environment ID (leave empty to create new)"
  type        = string
  default     = ""
}

# ===============================
# Neon PostgreSQL
# ===============================

variable "neon_postgres_host" {
  description = "Neon PostgreSQL host (direct, non-pooler)"
  type        = string
}

variable "neon_postgres_user" {
  description = "Neon PostgreSQL username"
  type        = string
  default     = "debezium"
}

variable "neon_postgres_password" {
  description = "Neon PostgreSQL password"
  type        = string
  sensitive   = true
}
