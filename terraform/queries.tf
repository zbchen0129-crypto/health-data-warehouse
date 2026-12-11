locals {
  catalog_columns = [
    { name = "resource_type", type = "string" },
    { name = "record_id", type = "string" },
    { name = "patient_id", type = "string" },
    { name = "encounter_id", type = "string" },
    { name = "event_ts", type = "timestamp" },
    { name = "code", type = "string" },
    { name = "result_value", type = "double" },
    { name = "result_unit", type = "string" },
    { name = "note", type = "string" },
  ]
  query_files = fileset("${path.module}/../sql/queries", "*.sql")
}

resource "aws_glue_catalog_database" "warehouse" {
  name = replace(var.project_name, "-", "_")
}

resource "aws_glue_catalog_table" "health_records" {
  database_name = aws_glue_catalog_database.warehouse.name
  name          = "health_records"
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    classification                  = "parquet"
    "projection.enabled"            = "true"
    "projection.provider.type"      = "enum"
    "projection.provider.values"    = "provider_a,provider_b,provider_c"
    "projection.date.type"          = "date"
    "projection.date.format"        = "yyyy-MM-dd"
    "projection.date.range"         = "2025-01-01,2025-01-30"
    "projection.date.interval"      = "1"
    "projection.date.interval.unit" = "DAYS"
    "storage.location.template"     = "s3://${aws_s3_bucket.warehouse.id}/curated/unpublished/provider=$${provider}/date=$${date}/"
  }

  partition_keys {
    name = "provider"
    type = "string"
  }
  partition_keys {
    name = "date"
    type = "date"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.warehouse.id}/curated/unpublished/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"
    ser_de_info {
      name                  = "parquet"
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }

    dynamic "columns" {
      for_each = local.catalog_columns
      content {
        name = columns.value.name
        type = columns.value.type
      }
    }
  }

  lifecycle {
    ignore_changes = [
      storage_descriptor[0].location,
      parameters["storage.location.template"],
      parameters["warehouse_run"],
    ]
  }
}

resource "aws_athena_workgroup" "warehouse" {
  name          = var.project_name
  force_destroy = true

  configuration {
    enforce_workgroup_configuration = true
    engine_version {
      selected_engine_version = "Athena engine version 3"
    }
    result_configuration {
      output_location = "s3://${aws_s3_bucket.warehouse.id}/athena/"
      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}

resource "aws_athena_named_query" "examples" {
  for_each  = local.query_files
  name      = trimsuffix(each.key, ".sql")
  database  = aws_glue_catalog_database.warehouse.name
  workgroup = aws_athena_workgroup.warehouse.name
  query     = file("${path.module}/../sql/queries/${each.key}")
}

output "catalog_database" {
  value = aws_glue_catalog_database.warehouse.name
}

output "athena_workgroup" {
  value = aws_athena_workgroup.warehouse.name
}
