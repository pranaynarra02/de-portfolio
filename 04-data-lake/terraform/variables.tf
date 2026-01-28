# ============================================================================
# Variables for Data Lake Terraform Configuration
# ============================================================================

variable "aws_region" {
  description = "AWS region for resources"
  type        = string
  default     = "us-east-1"
}

variable "project_name" {
  description = "Name of the data lake project"
  type        = string
  default     = "data-lake"
}

variable "environment" {
  description = "Environment (dev, staging, prod)"
  type        = string
  default     = "dev"

  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "Environment must be dev, staging, or prod."
  }
}

variable "glue_database_name" {
  description = "Name of the Glue Data Catalog database"
  type        = string
  default     = "data_lake"
}

variable "alert_email" {
  description = "Email address for alerts (optional)"
  type        = string
  default     = null
}

variable "tags" {
  description = "Additional tags for all resources"
  type        = map(string)
  default     = {
    Owner = "Data Engineering"
  }
}

# ============================================================================
# S3 Variables
# ============================================================================

variable "s3_bucket_prefix" {
  description = "Prefix for S3 bucket names"
  type        = string
  default     = "my-data-lake"
}

variable "enable_versioning" {
  description = "Enable S3 versioning"
  type        = bool
  default     = true
}

variable "enable_encryption" {
  description = "Enable default S3 encryption"
  type        = bool
  default     = true
}

variable "lifecycle_rules" {
  description = "Lifecycle rules for S3 buckets"
  type = map(object({
    transition_days         = number
    transition_class        = string
    expiration_days         = number
    enable_glacier_transition = bool
  }))
  default = {
    raw = {
      transition_days          = 90
      transition_class         = "STANDARD_IA"
      expiration_days          = 2555
      enable_glacier_transition = true
    }
    processed = {
      transition_days          = 90
      transition_class         = "STANDARD_IA"
      expiration_days          = 730
      enable_glacier_transition = false
    }
    curated = {
      transition_days          = 30
      transition_class         = "STANDARD_IA"
      expiration_days          = 365
      enable_glacier_transition = false
    }
  }
}

# ============================================================================
# Glue Variables
# ============================================================================

variable "glue_version" {
  description = "AWS Glue version"
  type        = string
  default     = "4.0"
}

variable "max_capacity" {
  description = "Maximum capacity for Glue jobs (DPUs)"
  type        = number
  default     = 10
}

variable "crawler_schedule" {
  description = "Cron schedule for Glue crawlers"
  type        = string
  default     = "cron(0 */6 * * ? *)"
}

# ============================================================================
# Athena Variables
# ============================================================================

variable "athena_workgroup_name" {
  description = "Name of the Athena workgroup"
  type        = string
  default     = "data-lake-workgroup"
}

variable "athena_result_s3_location" {
  description = "S3 location for Athena query results"
  type        = string
  default     = null
}

variable "enforce_workgroup" {
  description = "Enforce workgroup for Athena queries"
  type        = bool
  default     = true
}

# ============================================================================
# Lambda Variables
# ============================================================================

variable "lambda_timeout" {
  description = "Timeout for Lambda functions (seconds)"
  type        = number
  default     = 300
}

variable "lambda_memory_size" {
  description = "Memory size for Lambda functions (MB)"
  type        = number
  default     = 512
}

variable "lambda_runtime" {
  description = "Runtime for Lambda functions"
  type        = string
  default     = "python3.11"
}

variable "enable_lambda_tracing" {
  description = "Enable X-Ray tracing for Lambda"
  type        = bool
  default     = true
}

# ============================================================================
# Monitoring Variables
# ============================================================================

variable "enable_cloudwatch_alarms" {
  description = "Enable CloudWatch alarms"
  type        = bool
  default     = true
}

variable "alarm_evaluation_periods" {
  description = "Number of periods for alarm evaluation"
  type        = number
  default     = 2
}

variable "alarm_period_seconds" {
  description = "Period for alarm evaluation (seconds)"
  type        = number
  default     = 300
}

variable "alarm_datapoints_to_alarm" {
  description = "Number of datapoints to trigger alarm"
  type        = number
  default     = 1
}

variable "alarm_threshold_gb" {
  description = "S3 bucket size threshold (GB)"
  type        = number
  default     = 1000
}

# ============================================================================
# Step Functions Variables
# ============================================================================

variable "step_functions_timeout" {
  description = "Timeout for Step Functions state machine (seconds)"
  type        = number
  default     = 3600
}

variable "enable_step_functions_logging" {
  description = "Enable CloudWatch logging for Step Functions"
  type        = bool
  default     = true
}

# ============================================================================
# Security Variables
# ============================================================================

variable "kms_key_id" {
  description = "KMS key ID for encryption (null for default)"
  type        = string
  default     = null
}

variable "enable_bucket_policy" {
  description = "Enable S3 bucket policy"
  type        = bool
  default     = true
}

variable "allowed_ip_ranges" {
  description = "Allowed IP ranges for S3 access"
  type        = list(string)
  default     = []
}

variable "allowed_vpc_endpoint_ids" {
  description = "Allowed VPC endpoint IDs"
  type        = list(string)
  default     = []
}

# ============================================================================
# Advanced Variables
# ============================================================================

variable "enable_s3_replication" {
  description = "Enable S3 cross-region replication"
  type        = bool
  default     = false
}

variable "replication_destination_region" {
  description = "Destination region for replication"
  type        = string
  default     = "us-west-2"
}

variable "enable_s3_event_notifications" {
  description = "Enable S3 event notifications to SNS/SQS"
  type        = bool
  default     = true
}

variable "enable_request_payer" {
  description = "Enable request payer for S3 buckets"
  type        = bool
  default     = false
}

variable "object_lock_enabled" {
  description = "Enable object lock (WORM)"
  type        = bool
  default     = false
}

variable "object_lock_mode" {
  description = "Object lock retention mode"
  type        = string
  default     = "GOVERNANCE"

  validation {
    condition     = contains(["GOVERNANCE", "COMPLIANCE"], var.object_lock_mode)
    error_message = "Object lock mode must be GOVERNANCE or COMPLIANCE."
  }
}

variable "object_lock_days" {
  description = "Object lock retention period in days"
  type        = number
  default     = 30
}

# ============================================================================
# Cost Control Variables
# ============================================================================

variable "enable_budgets" {
  description = "Enable AWS Budgets alerts"
  type        = bool
  default     = true
}

variable "monthly_budget_threshold_usd" {
  description = "Monthly budget threshold in USD"
  type        = number
  default     = 100
}

variable "budget_notification_emails" {
  description = "Email addresses for budget alerts"
  type        = list(string)
  default     = []
}

variable "enable_cost_anomaly_detection" {
  description = "Enable AWS Cost Anomaly Detection"
  type        = bool
  default     = true
}
