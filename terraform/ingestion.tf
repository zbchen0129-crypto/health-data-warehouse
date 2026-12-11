resource "aws_s3_bucket" "warehouse" {
  bucket_prefix = "${var.project_name}-"
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "warehouse" {
  bucket                  = aws_s3_bucket.warehouse.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_kinesis_stream" "raw" {
  name             = "${var.project_name}-raw"
  shard_count      = 1
  retention_period = 24
  encryption_type  = "KMS"
  kms_key_id       = "alias/aws/kinesis"
}

data "archive_file" "ingestion" {
  type        = "zip"
  output_path = "${path.module}/.terraform/ingestion.zip"

  source {
    filename = "health_warehouse/__init__.py"
    content  = file("${path.module}/../health_warehouse/__init__.py")
  }
  source {
    filename = "health_warehouse/sources.py"
    content  = file("${path.module}/../health_warehouse/sources.py")
  }
  source {
    filename = "health_warehouse/stream.py"
    content  = file("${path.module}/../health_warehouse/stream.py")
  }
}

resource "aws_iam_role" "ingestion" {
  name = "${var.project_name}-ingestion"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy" "ingestion" {
  role = aws_iam_role.ingestion.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "kinesis:DescribeStream", "kinesis:DescribeStreamSummary",
          "kinesis:GetRecords", "kinesis:GetShardIterator", "kinesis:ListShards"
        ]
        Resource = aws_kinesis_stream.raw.arn
      },
      {
        Effect   = "Allow"
        Action   = ["s3:PutObject", "s3:GetObject"]
        Resource = "${aws_s3_bucket.warehouse.arn}/raw/stream/*"
      },
      {
        Effect   = "Allow"
        Action   = ["logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "${aws_cloudwatch_log_group.ingestion.arn}:*"
      }
    ]
  })
}

resource "aws_cloudwatch_log_group" "ingestion" {
  name              = "/aws/lambda/${var.project_name}-ingestion"
  retention_in_days = 7
}

resource "aws_lambda_function" "ingestion" {
  function_name    = "${var.project_name}-ingestion"
  role             = aws_iam_role.ingestion.arn
  runtime          = "python3.12"
  handler          = "health_warehouse.stream.handler"
  filename         = data.archive_file.ingestion.output_path
  source_code_hash = data.archive_file.ingestion.output_base64sha256
  timeout          = 60
  memory_size      = 256

  environment {
    variables = { RAW_BUCKET = aws_s3_bucket.warehouse.id }
  }

  depends_on = [aws_iam_role_policy.ingestion, aws_s3_bucket_public_access_block.warehouse]
}

resource "aws_lambda_event_source_mapping" "ingestion" {
  event_source_arn               = aws_kinesis_stream.raw.arn
  function_name                  = aws_lambda_function.ingestion.arn
  starting_position              = "TRIM_HORIZON"
  batch_size                     = 10
  maximum_retry_attempts         = 5
  bisect_batch_on_function_error = true
  function_response_types        = ["ReportBatchItemFailures"]
}

output "warehouse_bucket" {
  value = aws_s3_bucket.warehouse.id
}

output "raw_stream" {
  value = aws_kinesis_stream.raw.name
}
