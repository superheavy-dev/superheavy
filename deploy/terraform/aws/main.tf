locals {
  prefix          = trim(var.mirror_prefix, "/")
  objects_arn     = "${aws_s3_bucket.mirror.arn}/${local.prefix}/*"
  oidc_issuer     = var.eks_oidc_provider_arn == "" ? "" : element(split(":oidc-provider/", var.eks_oidc_provider_arn), 1)
  service_account = var.kubernetes_release == "" ? "" : (strcontains(var.kubernetes_release, "superheavy") ? var.kubernetes_release : "${var.kubernetes_release}-superheavy")
  roles = {
    reader = {
      service_account = "${local.service_account}-front-door"
      actions         = ["s3:GetObject"]
    }
    writer = {
      service_account = "${local.service_account}-sync"
      actions         = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
    }
  }
  snowflake = var.snowflake_iam_user_arn != "" && var.snowflake_external_id != ""
}

resource "aws_s3_bucket" "mirror" {
  bucket        = var.bucket_name == "" ? null : var.bucket_name
  bucket_prefix = var.bucket_name == "" ? "${var.name}-mirror-" : null
  force_destroy = var.force_destroy
  tags          = var.tags
}

resource "aws_s3_bucket_ownership_controls" "mirror" {
  bucket = aws_s3_bucket.mirror.id

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_public_access_block" "mirror" {
  bucket                  = aws_s3_bucket.mirror.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "mirror" {
  bucket = aws_s3_bucket.mirror.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_versioning" "mirror" {
  bucket = aws_s3_bucket.mirror.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "mirror" {
  bucket     = aws_s3_bucket.mirror.id
  depends_on = [aws_s3_bucket_versioning.mirror]

  rule {
    id     = "abort-incomplete-uploads"
    status = "Enabled"

    filter {}

    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }

  rule {
    id     = "expire-old-versions"
    status = "Enabled"

    filter {}

    noncurrent_version_expiration {
      noncurrent_days = var.noncurrent_version_days
    }

    expiration {
      expired_object_delete_marker = true
    }
  }
}

data "aws_iam_policy_document" "bucket" {
  statement {
    sid     = "DenyInsecureTransport"
    effect  = "Deny"
    actions = ["s3:*"]
    resources = [
      aws_s3_bucket.mirror.arn,
      "${aws_s3_bucket.mirror.arn}/*",
    ]

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }
}

resource "aws_s3_bucket_policy" "mirror" {
  bucket     = aws_s3_bucket.mirror.id
  policy     = data.aws_iam_policy_document.bucket.json
  depends_on = [aws_s3_bucket_public_access_block.mirror]
}

data "aws_iam_policy_document" "trust" {
  for_each = local.roles

  dynamic "statement" {
    for_each = local.oidc_issuer == "" ? [] : [1]

    content {
      actions = ["sts:AssumeRoleWithWebIdentity"]

      principals {
        type        = "Federated"
        identifiers = [var.eks_oidc_provider_arn]
      }

      condition {
        test     = "StringEquals"
        variable = "${local.oidc_issuer}:aud"
        values   = ["sts.amazonaws.com"]
      }

      condition {
        test     = "StringEquals"
        variable = "${local.oidc_issuer}:sub"
        values   = ["system:serviceaccount:${var.kubernetes_namespace}:${each.value.service_account}"]
      }
    }
  }

  dynamic "statement" {
    for_each = var.eks_pod_identity_cluster_name == "" ? [] : [1]

    content {
      actions = ["sts:AssumeRole", "sts:TagSession"]

      principals {
        type        = "Service"
        identifiers = ["pods.eks.amazonaws.com"]
      }
    }
  }

  dynamic "statement" {
    for_each = var.ecs_tasks ? [1] : []

    content {
      actions = ["sts:AssumeRole"]

      principals {
        type        = "Service"
        identifiers = ["ecs-tasks.amazonaws.com"]
      }
    }
  }
}

resource "aws_iam_role" "mirror" {
  for_each = local.roles

  name               = "${var.name}-mirror-${each.key}"
  assume_role_policy = data.aws_iam_policy_document.trust[each.key].json
  tags               = var.tags

  lifecycle {
    precondition {
      condition     = local.oidc_issuer != "" || var.eks_pod_identity_cluster_name != "" || var.ecs_tasks
      error_message = "Set eks_oidc_provider_arn, eks_pod_identity_cluster_name or ecs_tasks so something can assume the mirror roles."
    }
  }
}

data "aws_iam_policy_document" "mirror" {
  for_each = local.roles

  statement {
    sid       = "Objects"
    actions   = each.value.actions
    resources = [local.objects_arn]
  }

  statement {
    sid       = "List"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.mirror.arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["${local.prefix}/*"]
    }
  }
}

resource "aws_iam_role_policy" "mirror" {
  for_each = local.roles

  name   = "mirror-${each.key}"
  role   = aws_iam_role.mirror[each.key].id
  policy = data.aws_iam_policy_document.mirror[each.key].json
}

resource "aws_eks_pod_identity_association" "mirror" {
  for_each = var.eks_pod_identity_cluster_name == "" ? {} : local.roles

  cluster_name    = var.eks_pod_identity_cluster_name
  namespace       = var.kubernetes_namespace
  service_account = each.value.service_account
  role_arn        = aws_iam_role.mirror[each.key].arn
  tags            = var.tags
}

data "aws_iam_policy_document" "snowflake_trust" {
  count = local.snowflake ? 1 : 0

  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "AWS"
      identifiers = [var.snowflake_iam_user_arn]
    }

    condition {
      test     = "StringEquals"
      variable = "sts:ExternalId"
      values   = [var.snowflake_external_id]
    }
  }
}

data "aws_iam_policy_document" "snowflake" {
  count = local.snowflake ? 1 : 0

  statement {
    sid = "Objects"
    actions = [
      "s3:GetObject",
      "s3:GetObjectVersion",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:DeleteObjectVersion",
    ]
    resources = [local.objects_arn]
  }

  statement {
    sid       = "List"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.mirror.arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["${local.prefix}/*"]
    }
  }

  statement {
    sid       = "Location"
    actions   = ["s3:GetBucketLocation"]
    resources = [aws_s3_bucket.mirror.arn]
  }
}

resource "aws_iam_role" "snowflake" {
  count = local.snowflake ? 1 : 0

  name               = "${var.name}-snowflake-stage"
  assume_role_policy = data.aws_iam_policy_document.snowflake_trust[0].json
  tags               = var.tags
}

resource "aws_iam_role_policy" "snowflake" {
  count = local.snowflake ? 1 : 0

  name   = "mirror-stage"
  role   = aws_iam_role.snowflake[0].id
  policy = data.aws_iam_policy_document.snowflake[0].json
}
