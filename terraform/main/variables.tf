variable "project" {
  type    = string
  default = "cdebite"
}

variable "region" {
  type    = string
  default = "eu-central-1"
}

variable "aws_profile" {
  type        = string
  default     = null
  description = "AWS CLI profile for the account that owns the raw bucket."
}

variable "raw_bucket_name" {
  type        = string
  description = "Globally unique raw lake bucket name, e.g. cdebite-raw-<yourname>."
}

variable "snowflake_database" {
  type    = string
  default = "CDEBITE"
}

variable "snowflake_warehouse_size" {
  type    = string
  default = "XSMALL"
}

variable "snowflake_svc_public_key" {
  type        = string
  description = "RSA public key for the pipeline service user: one line, no BEGIN/END lines."
}
