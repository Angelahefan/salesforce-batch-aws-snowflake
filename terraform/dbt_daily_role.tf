# ADR-016 option A (owner decision 2026-12-22): dedicated least-privilege
# OIDC data-access role for the GitHub Actions `dbt-daily` workflow
# (.github/workflows/dbt-daily.yml). Separate from the Terraform CI role
# (terraform/ci/): deployment permissions and data permissions stay apart.
#
# Apply flow: push -> terraform-deploy plan -> Angela approves the
# production environment gate -> apply. Then store the output ARN as the
# repository-level GitHub secret AWS_DBT_ROLE_ARN (never in the
# reviewer-gated production environment).

resource "aws_iam_role" "dbt_daily" {
  name        = "salesforce-cdc-dbt-daily"
  description = "GitHub Actions dbt-daily: S3 CDC prefix read + load checkpoint write (ADR-016 option A)"

  # Trust locked to this repository's main branch. The sub uses the
  # immutable-ID form (numeric owner/repo IDs) because the repo was
  # created after GitHub's 2026-07-15 cutoff; the plain
  # repo:Angelahefan/salesforce-batch-aws-snowflake:... form never
  # matches (same trap as terraform/ci/trust.json).
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Federated = "arn:aws:iam::597656881242:oidc-provider/token.actions.githubusercontent.com" }
      Action    = "sts:AssumeRoleWithWebIdentity"
      Condition = {
        StringEquals = {
          "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
          "token.actions.githubusercontent.com:sub" = "repo:Angelahefan@60181005/salesforce-batch-aws-snowflake@1463622686:ref:refs/heads/main"
        }
      }
    }]
  })
}

# Least privilege: only the CDC prefix of this bucket. The loader reads
# manifests (List/Get) and advances the S3 load checkpoint (Put under
# salesforce-cdc/state/checkpoints/load/). No DeleteObject: the daily
# workflow never deletes landing data. Snowflake COPY reads S3 through
# its own storage-integration role, not this one.
resource "aws_iam_role_policy" "dbt_daily_s3" {
  name = "salesforce-cdc-dbt-daily-s3"
  role = aws_iam_role.dbt_daily.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "CdcPrefixObjects"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject"]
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

output "dbt_daily_role_arn" {
  description = "Store as repository-level GitHub secret AWS_DBT_ROLE_ARN."
  value       = aws_iam_role.dbt_daily.arn
}
