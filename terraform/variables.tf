# ---------------------------------------------------------------------------
# variables.tf — Input variables for the E-Commerce Pipeline infrastructure
# ---------------------------------------------------------------------------

variable "project_name" {
description = "Name prefix for all resources. NOTE: If this changes, update the IAM user inline policy Resource ARN in AWS Console (ecommerce-pipeline-iam-passrole)."
  type        = string
  default     = "aws-databricks-ecom-pipeline"
}

variable "aws_region" {
  description = "AWS region to deploy resources"
  type        = string
  default     = "us-east-1"
}

variable "lambda_runtime" {
  description = "Python runtime version for the Lambda function"
  type        = string
  default     = "python3.12"
}

variable "lambda_timeout" {
  description = "Lambda function timeout in seconds"
  type        = number
  default     = 30
}

variable "lambda_memory" {
  description = "Lambda function memory in MB"
  type        = number
  default     = 256
}
