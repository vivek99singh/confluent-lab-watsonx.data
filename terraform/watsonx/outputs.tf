# ===============================
# Outputs
# ===============================

output "confluent" {
  value = {
    environment_id     = module.confluent_platform.environment_id
    kafka_cluster_id   = module.confluent_platform.kafka_cluster_id
    bootstrap_server   = module.confluent_platform.bootstrap_endpoint_url
    schema_registry    = module.confluent_platform.schema_registry_endpoint
    flink_pool_id      = module.flink.compute_pool_id
  }
}

output "aws" {
  value = {
    s3_bucket_name = aws_s3_bucket.tableflow.id
    s3_bucket_arn  = aws_s3_bucket.tableflow.arn
    iam_role_arn   = aws_iam_role.tableflow.arn
  }
}

output "watsonx_s3_credentials" {
  description = "AWS credentials for watsonx.data to access S3"
  sensitive   = true
  value = {
    access_key_id     = aws_iam_access_key.watsonx.id
    secret_access_key = aws_iam_access_key.watsonx.secret
    s3_bucket         = aws_s3_bucket.tableflow.id
    region            = var.aws_region
  }
}

output "tableflow" {
  value = {
    provider_integration_id = module.tableflow.provider_integration_id
    iam_role_arn           = module.tableflow.iam_role_arn
    external_id            = module.tableflow.external_id
  }
}

output "data_generator" {
  description = "Run: cd data-generator && ./run.sh /home/data/java-datagen-configuration.json"
  value       = "Connection files written to data/connections/"
}
