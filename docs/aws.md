# AWS deployment and orchestration

The sample CDK stack deploys a retained, versioned S3 bucket and Glue Data Catalog database, a Glue 5.0 Spark job, a Standard Step Functions workflow, and a Python Lambda launcher. Glue 5.0 supplies Spark 3.5 and its bundled Iceberg runtime. The runner uses Glue Catalog with Iceberg S3FileIO for table storage and reads S3 input through Glue's Spark runtime.

Use an AWS account and region where you can deploy and run Glue 5.0, plus AWS CLI v2, Node.js 22, and the Python environment from the local quick start. Use AWS SSO or another short-lived credentials provider supported by the AWS CLI and CDK. Deployment and runs incur AWS charges. The example uses the catalog database name `demo`. Change the construct namespace and the YAML target together if that database already exists.

## Synthesize and deploy

Run these commands from the repository root.

```bash
python examples/aws/build_bundle.py
npm --prefix infra ci
npm --prefix infra run synth
cd infra
npx cdk bootstrap
npx cdk deploy --outputs-file cdk.out/outputs.json
```

The Python build creates `dist/glue/iceberg-etl.gluewheels.zip` with toolkit and PyYAML wheels for Glue's Python 3.11 x86-64 workers. The artifact is staged in S3 and installed with `--no-index`. The build machine needs package registry access. Job runs use the deployed artifact and the Glue runtime.

The example gives the job an AWS-managed Glue service policy and bucket access scoped to the input, warehouse, and package prefixes, with bucket-level list access. CDK's Glue Step Functions integration grants the orchestration role Glue job polling and cancellation permissions. Review generated IAM policies and apply account-specific boundaries before deployment. Lake Formation-governed data needs additional grants for the job role. The Lambda role can start only the example state machine.

## Run the synthetic example

From the repository root, read the deployment outputs and upload the first file.

```bash
bucket=$(jq -r '.IcebergEtlExample.DataBucket' infra/cdk.out/outputs.json)
launcher=$(jq -r '.IcebergEtlExample.Launcher' infra/cdk.out/outputs.json)

aws s3 cp examples/orders.jsonl "s3://$bucket/input/orders.jsonl"
aws lambda invoke --function-name "$launcher" --cli-binary-format raw-in-base64-out \
  --payload '{"batch_id":"orders-001"}' /tmp/iceberg-orders-execution.json
cat /tmp/iceberg-orders-execution.json
aws stepfunctions describe-execution \
  --execution-arn "$(jq -r .executionArn /tmp/iceberg-orders-execution.json)"
```

Wait for the execution to reach `SUCCEEDED`, then upload `examples/orders-next.jsonl` under `input/` and invoke the launcher with `orders-002`. Glue reads the same input prefix and filters out previously committed sequences. Upload every file in a batch before triggering a run. Confirm the two runs in Step Functions and find the pipeline's `completed` JSON event in the Glue job logs. The events report checkpoints 2 and 4.

The Lambda execution name comes from the caller-provided batch ID. Standard Step Functions reuses an in-flight execution for the same name and input, and the launcher returns the existing ARN for a name already used. After correcting a failed batch, trigger a new execution with a new ID. The job accepts one active run and Step Functions retries throttling and concurrency errors with exponential backoff. Check Glue logs for validation and processing failures.

`npx cdk destroy` removes the example stack's compute and orchestration resources. The bucket and catalog database are retained. Review them before removing data, including old object versions. Cloud deployment requires account-specific verification.
