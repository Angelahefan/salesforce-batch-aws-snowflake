# Salesforce CDC pipeline — AWS infrastructure (ap-southeast-2).
#
# These resources were first created manually in the console on
# 2026-12-15 and are adopted here with import blocks (see bottom).
# Run `terraform plan` and review before any apply: the plan must
# show imports/updates only, never destroy/recreate of the bucket,
# Lambda function, or schedule.

terraform {
  required_version = ">= 1.10"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }

  # Local state for now. Bootstrap note: to move state to S3, first
  # create a dedicated state bucket (manually or with a separate
  # bootstrap module — chicken-and-egg), then uncomment and run
  # `terraform init -migrate-state`. S3 native locking via
  # use_lockfile (Terraform >= 1.10); no DynamoDB table needed.
  #
  # backend "s3" {
  #   bucket       = "<terraform-state-bucket>"
  #   key          = "salesforce-cdc/terraform.tfstate"
  #   region       = "ap-southeast-2"
  #   use_lockfile = true
  #   encrypt      = true
  # }
}

provider "aws" {
  region = var.aws_region
}

# ---------------------------------------------------------------- S3

resource "aws_s3_bucket" "cdc" {
  bucket = var.bucket_name
}

resource "aws_s3_bucket_versioning" "cdc" {
  bucket = aws_s3_bucket.cdc.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "cdc" {
  bucket = aws_s3_bucket.cdc.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256" # SSE-S3
    }
  }
}

resource "aws_s3_bucket_public_access_block" "cdc" {
  bucket = aws_s3_bucket.cdc.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# ------------------------------------------------- Lambda IAM role

resource "aws_iam_role" "lambda" {
  name = "salesforce-cdc-lambda-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "lambda_basic" {
  role       = aws_iam_role.lambda.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

# Least privilege: objects only under the CDC prefix of this bucket.
resource "aws_iam_role_policy" "lambda_s3" {
  name = "salesforce-cdc-s3"
  role = aws_iam_role.lambda.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "CdcPrefixObjects"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
        Resource = "${aws_s3_bucket.cdc.arn}/${var.cdc_prefix}/*"
      },
      {
        Sid      = "CdcPrefixList"
        Effect   = "Allow"
        Action   = ["s3:ListBucket"]
        Resource = aws_s3_bucket.cdc.arn
        Condition = {
          StringLike = { "s3:prefix" = ["${var.cdc_prefix}/*"] }
        }
      },
    ]
  })
}

# ------------------------------------------------------------ Lambda

resource "aws_lambda_function" "runner" {
  function_name = var.lambda_function_name
  role          = aws_iam_role.lambda.arn
  handler       = "runner.handler"
  runtime       = "python3.12"
  architectures = ["arm64"]
  memory_size   = 1024
  timeout       = 900

  # No VPC attachment: the runner reaches S3/Salesforce/Snowflake over
  # the public internet, which is what avoids NAT gateway cost.

  filename = var.lambda_zip_path
  # Fail fast if the zip is missing: a null hash would let plan/apply
  # succeed without deploying code (the 2026-12-16 drift mechanism).
  # Build the zip before plan/apply.
  source_code_hash = filebase64sha256(var.lambda_zip_path)

  environment {
    variables = {
      STORAGE_BACKEND     = "s3"
      S3_RAW_BUCKET       = var.bucket_name
      CDC_PREFIX          = var.cdc_prefix
      INITIAL_LOAD_CUTOFF = var.initial_load_cutoff
      SIMULATOR_DB_PATH   = "/tmp/simulator.db"
      # AWS_REGION is a Lambda reserved variable; the runtime sets it.
    }
  }
}

# ------------------------------------------- EventBridge Scheduler
# Daily trigger. MWAA Serverless is the target orchestrator but is
# blocked by the account plan (SubscriptionRequiredException,
# 2026-12-15); Scheduler invokes the same idempotent Lambda step.
# The payload timestamp is normalized to logical_date by the runner.

resource "aws_iam_role" "scheduler" {
  name = "salesforce-cdc-scheduler-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "scheduler.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "scheduler_invoke" {
  name = "salesforce-cdc-scheduler-invoke"
  role = aws_iam_role.scheduler.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["lambda:InvokeFunction"]
      Resource = aws_lambda_function.runner.arn
    }]
  })
}

resource "aws_scheduler_schedule" "daily" {
  name                = var.schedule_name
  schedule_expression = var.schedule_cron
  # Evaluated in Sydney time: 13:00 AEDT/AEST daily (= 02:00 UTC in
  # summer), matching the planned 02:00 UTC Airflow schedule.
  schedule_expression_timezone = var.schedule_timezone
  state                        = "ENABLED"

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = aws_lambda_function.runner.arn
    role_arn = aws_iam_role.scheduler.arn
    input = jsonencode({
      step         = "daily"
      logical_date = "<aws.scheduler.scheduled-time>"
    })

    retry_policy {
      maximum_event_age_in_seconds = 86400
      maximum_retry_attempts       = 185
    }
  }
}

# ------------------------------------------------------------ Imports
# Adopt the manually created resources. After the first successful
# apply these blocks can be removed. IDs are the resource names
# (bucket name / role name / function name / schedule name in the
# default schedule group). The scheduler role was created by the
# console with a generated name; check IAM for its exact name and
# adjust the last import (or drop it and let Terraform create the
# role and update the schedule target).

import {
  to = aws_s3_bucket.cdc
  id = "angela-salesforce-cdc"
}

import {
  to = aws_s3_bucket_versioning.cdc
  id = "angela-salesforce-cdc"
}

import {
  to = aws_s3_bucket_server_side_encryption_configuration.cdc
  id = "angela-salesforce-cdc"
}

import {
  to = aws_s3_bucket_public_access_block.cdc
  id = "angela-salesforce-cdc"
}

import {
  to = aws_iam_role.lambda
  id = "salesforce-cdc-lambda-role"
}

import {
  to = aws_iam_role_policy_attachment.lambda_basic
  id = "salesforce-cdc-lambda-role/arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

import {
  to = aws_iam_role_policy.lambda_s3
  id = "salesforce-cdc-lambda-role:salesforce-cdc-s3"
}

import {
  to = aws_lambda_function.runner
  id = "salesforce-cdc-runner"
}

import {
  to = aws_scheduler_schedule.daily
  id = "default/salesforce-cdc-daily"
}
