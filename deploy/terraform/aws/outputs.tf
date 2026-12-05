output "bucket" {
  description = "The mirror bucket, for SUPERHEAVY_S3_BUCKET and the chart's mirror.bucket."
  value       = aws_s3_bucket.mirror.id
}

output "bucket_arn" {
  value = aws_s3_bucket.mirror.arn
}

output "mirror_url" {
  description = "The mirror's root, for STORAGE_ALLOWED_LOCATIONS of the Snowflake storage integration."
  value       = "s3://${aws_s3_bucket.mirror.id}/${local.prefix}/"
}

output "reader_role_arn" {
  description = "Read-only role for the front door."
  value       = aws_iam_role.mirror["reader"].arn
}

output "writer_role_arn" {
  description = "Read-write role for the sync daemon."
  value       = aws_iam_role.mirror["writer"].arn
}

output "snowflake_role_arn" {
  description = "Role for STORAGE_AWS_ROLE_ARN of the Snowflake storage integration, once snowflake_iam_user_arn and snowflake_external_id are set."
  value       = local.snowflake ? aws_iam_role.snowflake[0].arn : null
}
