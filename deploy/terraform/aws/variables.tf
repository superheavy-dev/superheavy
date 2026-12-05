variable "name" {
  description = "Prefix for every resource name."
  type        = string
  default     = "superheavy"
}

variable "bucket_name" {
  description = "Name of the mirror bucket. Empty picks a unique name starting with var.name."
  type        = string
  default     = ""
}

variable "mirror_prefix" {
  description = "Key prefix the mirror lives under, the same as SUPERHEAVY_S3_PREFIX and the chart's mirror.prefix."
  type        = string
  default     = "mirror"

  validation {
    condition     = can(regex("^[A-Za-z0-9_-][A-Za-z0-9_.-]*(/[A-Za-z0-9_-][A-Za-z0-9_.-]*)*$", var.mirror_prefix))
    error_message = "mirror_prefix holds ASCII letters, digits, '_', '-' and '.' between slashes, with no segment empty or starting with '.', and no leading or trailing slash."
  }
}

variable "noncurrent_version_days" {
  description = "Days an overwritten or deleted object version is kept before S3 removes it."
  type        = number
  default     = 7
}

variable "force_destroy" {
  description = "Let terraform destroy delete a bucket that still holds objects."
  type        = bool
  default     = false
}

variable "eks_oidc_provider_arn" {
  description = "IAM OIDC provider of an EKS cluster. Set it to let the chart's service accounts assume the roles through IRSA."
  type        = string
  default     = ""
}

variable "eks_pod_identity_cluster_name" {
  description = "EKS cluster to associate the roles with through EKS Pod Identity."
  type        = string
  default     = ""
}

variable "kubernetes_namespace" {
  description = "Namespace the Helm release runs in."
  type        = string
  default     = "superheavy"
}

variable "kubernetes_release" {
  description = "Helm release name; the chart names its service accounts <release>-superheavy-front-door and <release>-superheavy-sync, or superheavy-front-door and superheavy-sync when the release name contains superheavy."
  type        = string
  default     = "superheavy"
}

variable "ecs_tasks" {
  description = "Let ECS tasks assume the roles as task roles."
  type        = bool
  default     = false
}

variable "snowflake_iam_user_arn" {
  description = "STORAGE_AWS_IAM_USER_ARN from DESC INTEGRATION. Set it with snowflake_external_id to create the role a Snowflake storage integration assumes."
  type        = string
  default     = ""
}

variable "snowflake_external_id" {
  description = "STORAGE_AWS_EXTERNAL_ID from DESC INTEGRATION."
  type        = string
  default     = ""
}

variable "tags" {
  description = "Tags for every resource."
  type        = map(string)
  default     = {}
}
