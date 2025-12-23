## How to run:
1. Create an Aiven account
2. Generate an API token in Aiven
3. Create a new project
4. Create an .env file in the root folder:
```dotenv
TF_VAR_aiven_api_token="your-api-token"
TF_VAR_project_name="your-project-name"
```
5. `cd ./terraform`
6. `terraform init`
7. `terraform plan`
8. If everything looks fine, `terraform apply`

## Troubleshooting / remember:
- When recreating the kafka service, change kafka service name to avoid dns issue
- Consumers need to close the session in `cleanup()` - otherwise Kafka Rest Proxy will continue consuming from your Kafka Topic
- We're using POST to publish the current schema. Subjects need to be deleted manually.