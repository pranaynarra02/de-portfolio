# ============================================================================
# Data Lake Terraform Configuration
# Main configuration file
# ============================================================================

terraform {
  required_version = ">= 1.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }

  backend "s3" {
    bucket         = "data-lake-terraform-state"
    key            = "data-lake/terraform.tfstate"
    region         = "us-east-1"
    encrypt        = true
    dynamodb_table = "data-lake-terraform-locks"
  }
}

# Provider configuration
provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project     = "Data Lake"
      Environment = var.environment
      ManagedBy   = "Terraform"
    }
  }
}

# ============================================================================
# S3 Buckets
# ============================================================================

module "s3_buckets" {
  source = "./modules/s3"

  project     = var.project_name
  environment = var.environment

  # Enable versioning for recovery
  enable_versioning = true

  # Enable server-side encryption
  enable_encryption = true

  # Lifecycle rules
  lifecycle_rules = {
    raw = {
      transition_days        = 90
      transition_class       = "STANDARD_IA"
      expiration_days        = 2555  # 7 years
      enable_glacier_transition = true
    }
    processed = {
      transition_days        = 90
      transition_class       = "STANDARD_IA"
      expiration_days        = 730   # 2 years
    }
    curated = {
      transition_days        = 30
      transition_class       = "STANDARD_IA"
      expiration_days        = 365   # 1 year
    }
  }

  # Intelligent tiering
  enable_intelligent_tiering = true
}

# ============================================================================
# AWS Glue
# ============================================================================

module "glue" {
  source = "./modules/glue"

  project        = var.project_name
  environment    = var.environment

  # Data Catalog Database
  database_name = var.glue_database_name

  # IAM Role for Glue
  glue_role_arn = module.iam.glue_role_arn

  # S3 Locations
  s3_locations = {
    raw       = module.s3_buckets.raw_bucket_arn
    processed = module.s3_buckets.processed_bucket_arn
    curated   = module.s3_buckets.curated_bucket_arn
  }

  # Crawlers
  crawlers = {
    raw_crawler = {
      database_name = var.glue_database_name
      s3_path       = "s3://${module.s3_buckets.raw_bucket_id}/"
      schedule      = "cron(0 * * * ? *)"
    }
    processed_crawler = {
      database_name = var.glue_database_name
      s3_path       = "s3://${module.s3_buckets.processed_bucket_id}/"
      schedule      = "cron(0 */6 * * ? *)"
    }
  }

  # Jobs
  jobs = {
    ingest_to_raw = {
      script_location = "s3://${module.s3_buckets.script_bucket_id}/glue/ingest_to_raw.py"
      glue_version    = "4.0"
      max_capacity    = 2.0
      timeout         = 60
    }
    transform_to_processed = {
      script_location = "s3://${module.s3_buckets.script_bucket_id}/glue/transform_to_processed.py"
      glue_version    = "4.0"
      max_capacity    = 5.0
      timeout         = 120
    }
  }
}

# ============================================================================
# IAM
# ============================================================================

module "iam" {
  source = "./modules/iam"

  project     = var.project_name
  environment = var.environment

  # S3 Buckets
  s3_bucket_arns = [
    module.s3_buckets.raw_bucket_arn,
    module.s3_buckets.processed_bucket_arn,
    module.s3_buckets.curated_bucket_arn,
    module.s3_buckets.script_bucket_arn,
  ]

  # Glue Database
  glue_database_name = var.glue_database_name
}

# ============================================================================
# Athena
# ============================================================================

module "athena" {
  source = "./modules/athena"

  project        = var.project_name
  environment    = var.environment

  # Workgroup Configuration
  result_location = module.s3_buckets.athena_results_bucket_id
  enforce_workgroup = true

  # S3 Locations
  s3_locations = {
    raw       = module.s3_buckets.raw_bucket_id
    processed = module.s3_buckets.processed_bucket_id
    curated   = module.s3_buckets.curated_bucket_id
  }
}

# ============================================================================
# Lambda Functions
# ============================================================================

module "lambda" {
  source = "./modules/lambda"

  project     = var.project_name
  environment = var.environment

  # IAM Role
  lambda_role_arn = module.iam.lambda_role_arn

  # S3 Event Handler
  s3_event_handler = {
    handler          = "s3_event_handler.lambda_handler"
    runtime          = "python3.11"
    timeout          = 300
    memory_size      = 512
    source_code_hash = filebase64sha256("${path.module}/lambda_functions/s3_event_handler.py")
  }

  # Data Validator
  data_validator = {
    handler          = "data_validator.lambda_handler"
    runtime          = "python3.11"
    timeout          = 900
    memory_size      = 1024
    source_code_hash = filebase64sha256("${path.module}/lambda_functions/data_validator.py")
  }
}

# ============================================================================
# SNS Topics for Notifications
# ============================================================================

resource "aws_sns_topic" "data_lake_alerts" {
  name = "${var.project_name}-alerts-${var.environment}"
}

resource "aws_sns_topic_subscription" "email_alerts" {
  count     = var.alert_email != null ? 1 : 0
  topic_arn = aws_sns_topic.data_lake_alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

# ============================================================================
# CloudWatch Alarms
# ============================================================================

module "monitoring" {
  source = "./modules/monitoring"

  project        = var.project_name
  environment    = var.environment

  # SNS Topic for Alerts
  alert_sns_topic_arn = aws_sns_topic.data_lake_alerts.arn

  # Glue Job Alarms
  glue_job_names = [
    "${var.project_name}-ingest-to-raw",
    "${var.project_name}-transform-to-processed"
  ]

  # S3 Bucket Size Alarms
  s3_bucket_ids = [
    module.s3_buckets.raw_bucket_id,
    module.s3_buckets.processed_bucket_id,
    module.s3_buckets.curated_bucket_id
  ]
}

# ============================================================================
# Step Functions for Orchestration
# ============================================================================

resource "aws_sfn_state_machine" "data_pipeline" {
  name     = "${var.project_name}-pipeline-${var.environment}"
  role_arn = module.iam.step_functions_role_arn

  definition = templatefile("${path.module}/state_machines/pipeline.asl.json", {
    ingest_job_name    = "${var.project_name}-ingest-to-raw"
    transform_job_name = "${var.project_name}-transform-to-processed"
    crawler_name       = "${var.project_name}-processed-crawler"
  })
}

# ============================================================================
# Outputs
# ============================================================================

output "s3_buckets" {
  description = "S3 bucket IDs and ARNs"
  value = {
    raw = {
      id   = module.s3_buckets.raw_bucket_id
      arn  = module.s3_buckets.raw_bucket_arn
    }
    processed = {
      id   = module.s3_buckets.processed_bucket_id
      arn  = module.s3_buckets.processed_bucket_arn
    }
    curated = {
      id   = module.s3_buckets.curated_bucket_id
      arn  = module.s3_buckets.curated_bucket_arn
    }
  }
}

output "glue_database" {
  description = "Glue Data Catalog database"
  value = {
    name = var.glue_database_name
    arn  = module.glue.database_arn
  }
}

output "athena_workgroup" {
  description = "Athena workgroup"
  value = module.athena.workgroup_name
}

output "lambda_functions" {
  description = "Lambda function ARNs"
  value = {
    s3_event_handler = module.lambda.s3_event_handler_arn
    data_validator   = module.lambda.data_validator_arn
  }
}

output "step_function_arn" {
  description = "Step Functions state machine ARN"
  value       = aws_sfn_state_machine.data_pipeline.arn
}
