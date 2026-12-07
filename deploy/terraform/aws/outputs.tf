output "bucket" {
  description = "The bucket that holds the copy, for the s3:// store of [copy] in superheavy.toml and the chart's copy.bucket."
  value       = aws_s3_bucket.copy.id
}

output "bucket_arn" {
  value = aws_s3_bucket.copy.arn
}

output "copy_url" {
  description = "The copy's root, for STORAGE_ALLOWED_LOCATIONS of the Snowflake storage integration."
  value       = "s3://${aws_s3_bucket.copy.id}/${local.prefix}/"
}

output "reader_role_arn" {
  description = "Read-only role for the servers."
  value       = aws_iam_role.copy["reader"].arn
}

output "writer_role_arn" {
  description = "Read-write role for the sync daemon."
  value       = aws_iam_role.copy["writer"].arn
}

output "snowflake_role_arn" {
  description = "Role for STORAGE_AWS_ROLE_ARN of the Snowflake storage integration, once snowflake_iam_user_arn and snowflake_external_id are set."
  value       = local.snowflake ? aws_iam_role.snowflake[0].arn : null
}
