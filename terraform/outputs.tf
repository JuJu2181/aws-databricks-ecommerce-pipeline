# ---------------------------------------------------------------------------
# outputs.tf — Values to display after deployment
# ---------------------------------------------------------------------------

output "api_endpoint" {
  description = "Full URL to call the transaction data generator"
  value       = "${aws_apigatewayv2_api.ecom_api.api_endpoint}/transactions"
}

output "lambda_function_name" {
  description = "Name of the deployed Lambda function"
  value       = aws_lambda_function.data_generator.function_name
}

output "api_id" {
  description = "API Gateway ID"
  value       = aws_apigatewayv2_api.ecom_api.id
}
