output "raw_bucket" {
  value = aws_s3_bucket.raw.bucket
}

output "snowflake_stage" {
  value = snowflake_stage_internal.raw.fully_qualified_name
}

output "snowflake_service_user" {
  value = snowflake_service_user.pipeline.name
}
