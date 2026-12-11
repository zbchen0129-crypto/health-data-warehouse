variable "aws_region" {
  description = "AWS region selected for the warehouse."
  type        = string
  nullable    = false
}

variable "project_name" {
  description = "Project name and resource prefix."
  type        = string
  default     = "health-data-warehouse"
}
