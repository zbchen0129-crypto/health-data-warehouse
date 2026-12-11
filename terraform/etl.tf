locals {
  etl_prefix = "code/etl"
  etl_sql    = toset(["curated", "quality"])
}

data "archive_file" "etl_library" {
  type        = "zip"
  output_path = "${path.module}/.terraform/etl-library.zip"

  dynamic "source" {
    for_each = toset(["__init__.py", "sources.py", "spark_etl.py", "stream.py"])
    content {
      filename = "health_warehouse/${source.value}"
      content  = file("${path.module}/../health_warehouse/${source.value}")
    }
  }
}

resource "aws_s3_object" "etl_library" {
  bucket = aws_s3_bucket.warehouse.id
  key    = "${local.etl_prefix}/library.zip"
  source = data.archive_file.etl_library.output_path
  etag   = data.archive_file.etl_library.output_md5
}

resource "aws_s3_object" "etl_driver" {
  bucket = aws_s3_bucket.warehouse.id
  key    = "${local.etl_prefix}/glue-driver.py"
  source = "${path.module}/../scripts/glue-driver.py"
  etag   = filemd5("${path.module}/../scripts/glue-driver.py")
}

resource "aws_s3_object" "etl_sql" {
  for_each = local.etl_sql
  bucket   = aws_s3_bucket.warehouse.id
  key      = "${local.etl_prefix}/${each.key}.sql"
  source   = "${path.module}/../sql/${each.key}.sql"
  etag     = filemd5("${path.module}/../sql/${each.key}.sql")
}

resource "aws_iam_role" "etl" {
  name = "${var.project_name}-etl"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "glue.amazonaws.com" }
    }]
  })
}

resource "aws_cloudwatch_log_group" "etl" {
  for_each          = toset(["error", "output"])
  name              = "/aws-glue/${var.project_name}/${each.key}"
  retention_in_days = 7
}

resource "aws_iam_role_policy" "etl" {
  role = aws_iam_role.etl.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:ListBucket", "s3:GetBucketLocation"]
        Resource = aws_s3_bucket.warehouse.arn
      },
      {
        Effect = "Allow"
        Action = "s3:GetObject"
        Resource = [
          for prefix in ["code", "raw", "manifests", "curated", "temp"] :
          "${aws_s3_bucket.warehouse.arn}/${prefix}/*"
        ]
      },
      {
        Effect = "Allow"
        Action = ["s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
        Resource = [
          for prefix in ["curated", "reports", "temp"] :
          "${aws_s3_bucket.warehouse.arn}/${prefix}/*"
        ]
      },
      {
        Effect   = "Allow"
        Action   = ["logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = [for group in aws_cloudwatch_log_group.etl : "${group.arn}:*"]
      },
      {
        Effect = "Allow"
        Action = ["glue:GetTable", "glue:UpdateTable"]
        Resource = [
          "${split(":database/", aws_glue_catalog_database.warehouse.arn)[0]}:catalog",
          aws_glue_catalog_database.warehouse.arn,
          aws_glue_catalog_table.health_records.arn,
        ]
      }
    ]
  })
}

resource "aws_glue_job" "etl" {
  name              = "${var.project_name}-etl"
  role_arn          = aws_iam_role.etl.arn
  glue_version      = "5.0"
  worker_type       = "G.1X"
  number_of_workers = 2
  timeout           = 20
  max_retries       = 0

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.warehouse.id}/${aws_s3_object.etl_driver.key}"
    python_version  = "3"
  }

  default_arguments = {
    "--bucket"                 = aws_s3_bucket.warehouse.id
    "--sql_prefix"             = local.etl_prefix
    "--catalog_database"       = aws_glue_catalog_database.warehouse.name
    "--catalog_table"          = aws_glue_catalog_table.health_records.name
    "--extra-py-files"         = "s3://${aws_s3_bucket.warehouse.id}/${aws_s3_object.etl_library.key}"
    "--TempDir"                = "s3://${aws_s3_bucket.warehouse.id}/temp/"
    "--job-bookmark-option"    = "job-bookmark-disable"
    "--custom-logGroup-prefix" = "/aws-glue/${var.project_name}"
  }

  execution_property {
    max_concurrent_runs = 1
  }

  depends_on = [aws_iam_role_policy.etl, aws_s3_object.etl_sql]
}

output "etl_job" {
  value = aws_glue_job.etl.name
}
