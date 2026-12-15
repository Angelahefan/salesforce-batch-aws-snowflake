variable "aws_region" {
  description = "AWS region for all resources."
  type        = string
  default     = "ap-southeast-2"
}

variable "bucket_name" {
  description = "S3 bucket for CDC landing, manifests, checkpoints and simulator state."
  type        = string
  default     = "angela-salesforce-cdc"
}

variable "cdc_prefix" {
  description = "Key prefix inside the bucket for all CDC objects."
  type        = string
  default     = "salesforce-cdc"
}

variable "lambda_function_name" {
  description = "Lambda runner function name."
  type        = string
  default     = "salesforce-cdc-runner"
}

variable "lambda_zip_path" {
  description = "Path to the Lambda deployment zip, relative to this module."
  type        = string
  default     = "../salesforce-cdc-runner.zip"
}

variable "initial_load_cutoff" {
  description = "Bootstrap cutoff: only Salesforce data modified at/after this time is loaded."
  type        = string
  default     = "2026-06-01T00:00:00Z"
}

variable "schedule_name" {
  description = "EventBridge Scheduler schedule name for the daily run."
  type        = string
  default     = "salesforce-cdc-daily"
}

variable "schedule_cron" {
  description = "Daily schedule cron expression (EventBridge Scheduler syntax)."
  type        = string
  default     = "cron(0 13 * * ? *)"
}

variable "schedule_timezone" {
  description = "Timezone the cron expression is evaluated in."
  type        = string
  default     = "Australia/Sydney"
}
