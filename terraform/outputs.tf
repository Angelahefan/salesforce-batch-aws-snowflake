output "bucket_name" {
  description = "CDC S3 bucket name."
  value       = aws_s3_bucket.cdc.bucket
}

output "bucket_arn" {
  description = "CDC S3 bucket ARN."
  value       = aws_s3_bucket.cdc.arn
}

output "lambda_function_name" {
  description = "Lambda runner function name."
  value       = aws_lambda_function.runner.function_name
}

output "lambda_function_arn" {
  description = "Lambda runner function ARN."
  value       = aws_lambda_function.runner.arn
}

output "schedule_name" {
  description = "EventBridge Scheduler daily schedule name."
  value       = aws_scheduler_schedule.daily.name
}
