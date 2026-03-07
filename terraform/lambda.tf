# ---------------------------------------------------------------------------
# lambda.tf — Lambda function and Faker dependency layer
# ---------------------------------------------------------------------------

# Faker library packaged as a Lambda layer
resource "aws_lambda_layer_version" "faker" {
  filename            = "${path.module}/../lambda/faker_layer.zip"
  layer_name          = "${var.project_name}-faker-layer"
  compatible_runtimes = [var.lambda_runtime]
  description         = "Faker library for synthetic data generation"

  source_code_hash = filebase64sha256("${path.module}/../lambda/faker_layer.zip")
}

# Lambda function — generates synthetic e-commerce transactions
resource "aws_lambda_function" "data_generator" {
  filename         = "${path.module}/../lambda/function.zip"
  function_name    = "${var.project_name}-data-generator"
  role             = aws_iam_role.lambda_exec.arn
  handler          = "handler.lambda_handler"
  runtime          = var.lambda_runtime
  timeout          = var.lambda_timeout
  memory_size      = var.lambda_memory
  source_code_hash = filebase64sha256("${path.module}/../lambda/function.zip")

  layers = [aws_lambda_layer_version.faker.arn]

  environment {
    variables = {
      PROJECT_NAME = var.project_name
    }
  }
}

# CloudWatch Log Group for Lambda (7-day retention to control costs)
resource "aws_cloudwatch_log_group" "lambda" {
  name              = "/aws/lambda/${aws_lambda_function.data_generator.function_name}"
  retention_in_days = 7
}
