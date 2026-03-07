# ---------------------------------------------------------------------------
# api_gateway.tf — HTTP API Gateway to expose the Lambda function
# ---------------------------------------------------------------------------

# HTTP API (v2) — lighter and cheaper than REST API (v1)
resource "aws_apigatewayv2_api" "ecom_api" {
  name          = "${var.project_name}-api"
  protocol_type = "HTTP"
  description   = "API for generating synthetic e-commerce transaction data"

  cors_configuration {
    allow_origins = ["*"]
    allow_methods = ["GET", "OPTIONS"]
    allow_headers = ["Content-Type"]
    max_age       = 3600
  }
}

# Integration — connect API Gateway to the Lambda function
resource "aws_apigatewayv2_integration" "lambda" {
  api_id                 = aws_apigatewayv2_api.ecom_api.id
  integration_type       = "AWS_PROXY"
  integration_uri        = aws_lambda_function.data_generator.invoke_arn
  integration_method     = "POST"  # Lambda proxy always uses POST internally
  payload_format_version = "2.0"
}

# Route — GET /transactions
resource "aws_apigatewayv2_route" "get_transactions" {
  api_id    = aws_apigatewayv2_api.ecom_api.id
  route_key = "GET /transactions"
  target    = "integrations/${aws_apigatewayv2_integration.lambda.id}"
}

# Stage — auto-deploy on every change
resource "aws_apigatewayv2_stage" "default" {
  api_id      = aws_apigatewayv2_api.ecom_api.id
  name        = "$default"
  auto_deploy = true

  access_log_settings {
    destination_arn = aws_cloudwatch_log_group.api_gw.arn
    format = jsonencode({
      requestId      = "$context.requestId"
      ip             = "$context.identity.sourceIp"
      requestTime    = "$context.requestTime"
      httpMethod     = "$context.httpMethod"
      routeKey       = "$context.routeKey"
      status         = "$context.status"
      protocol       = "$context.protocol"
      responseLength = "$context.responseLength"
    })
  }
}

# CloudWatch Log Group for API Gateway access logs
resource "aws_cloudwatch_log_group" "api_gw" {
  name              = "/aws/apigateway/${var.project_name}"
  retention_in_days = 7
}

# Permission — allow API Gateway to invoke the Lambda function
resource "aws_lambda_permission" "api_gw" {
  statement_id  = "AllowAPIGatewayInvoke"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.data_generator.function_name
  principal     = "apigateway.amazonaws.com"
  source_arn    = "${aws_apigatewayv2_api.ecom_api.execution_arn}/*/*"
}
