import {
  Duration,
  RemovalPolicy,
  Stack,
  aws_glue as glue,
  aws_iam as iam,
  aws_lambda as lambda,
  aws_s3 as s3,
  aws_s3_assets as assets,
  aws_s3_deployment as deployment,
  aws_stepfunctions as sfn,
  aws_stepfunctions_tasks as tasks,
} from "aws-cdk-lib";
import { Construct } from "constructs";

export interface LakeProps {
  readonly namespace: string;
  readonly glueScriptPath: string;
  readonly launcherDirectory: string;
  readonly pipelinePath: string;
  readonly wheelBundleDirectory: string;
}

export class IcebergLake extends Construct {
  readonly data: s3.Bucket;
  readonly launcher: lambda.Function;
  readonly workflow: sfn.StateMachine;

  constructor(scope: Construct, id: string, props: LakeProps) {
    super(scope, id);
    this.data = new s3.Bucket(this, "Data", {
      blockPublicAccess: s3.BlockPublicAccess.BLOCK_ALL,
      enforceSSL: true,
      encryption: s3.BucketEncryption.S3_MANAGED,
      versioned: true,
      removalPolicy: RemovalPolicy.RETAIN,
    });
    const database = new glue.CfnDatabase(this, "Database", {
      catalogId: Stack.of(this).account,
      databaseInput: { name: props.namespace },
    });
    // The catalog entry must outlive the stack along with the retained Iceberg files.
    database.applyRemovalPolicy(RemovalPolicy.RETAIN);

    const role = new iam.Role(this, "GlueRole", {
      assumedBy: new iam.ServicePrincipal("glue.amazonaws.com"),
      managedPolicies: [
        iam.ManagedPolicy.fromAwsManagedPolicyName("service-role/AWSGlueServiceRole"),
      ],
    });
    this.data.grantRead(role, "input/*");
    this.data.grantReadWrite(role, "warehouse/*");
    // Spark's file listing uses parent prefixes, while S3FileIO accesses Iceberg objects.
    role.addToPolicy(new iam.PolicyStatement({
      actions: ["s3:ListBucket", "s3:GetBucketLocation"],
      resources: [this.data.bucketArn],
    }));

    const script = new assets.Asset(this, "GlueScript", { path: props.glueScriptPath });
    const config = new assets.Asset(this, "Pipeline", { path: props.pipelinePath });
    const modules = new deployment.BucketDeployment(this, "PythonModules", {
      sources: [deployment.Source.asset(props.wheelBundleDirectory)],
      destinationBucket: this.data,
      destinationKeyPrefix: "artifacts",
      prune: false,
    });
    this.data.grantRead(role, "artifacts/iceberg-etl.gluewheels.zip");
    for (const asset of [script, config]) {
      asset.grantRead(role);
    }

    const job = new glue.CfnJob(this, "Job", {
      role: role.roleArn,
      glueVersion: "5.0",
      command: { name: "glueetl", pythonVersion: "3", scriptLocation: script.s3ObjectUrl },
      workerType: "G.1X",
      numberOfWorkers: 2,
      executionProperty: { maxConcurrentRuns: 1 },
      timeout: 30,
      nonOverridableArguments: {
        "--additional-python-modules": this.data.s3UrlForObject("artifacts/iceberg-etl.gluewheels.zip"),
        "--python-modules-installer-option": "--no-index",
        "--datalake-formats": "iceberg",
        "--conf": "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "--CONFIG_BUCKET": config.s3BucketName,
        "--CONFIG_KEY": config.s3ObjectKey,
        "--SOURCE_PATH": this.data.s3UrlForObject("input/"),
        "--WAREHOUSE": this.data.s3UrlForObject("warehouse/"),
        "--job-bookmark-option": "job-bookmark-disable",
      },
    });
    job.addDependency(database);
    job.node.addDependency(modules);

    const run = new tasks.GlueStartJobRun(this, "RunIcebergETL", {
      glueJobName: job.ref,
      integrationPattern: sfn.IntegrationPattern.RUN_JOB,
    });
    run.addRetry({
      errors: ["Glue.ConcurrentRunsExceededException", "Glue.ThrottlingException"],
      interval: Duration.seconds(30),
      backoffRate: 2,
      maxAttempts: 4,
    });
    this.workflow = new sfn.StateMachine(this, "Workflow", {
      definitionBody: sfn.DefinitionBody.fromChainable(run),
      timeout: Duration.hours(1),
    });
    this.launcher = new lambda.Function(this, "Launcher", {
      runtime: lambda.Runtime.PYTHON_3_12,
      code: lambda.Code.fromAsset(props.launcherDirectory, {
        exclude: ["__pycache__", "**/__pycache__/**", "glue_job.py", "build_bundle.py"],
      }),
      handler: "launcher.handler",
      timeout: Duration.seconds(15),
      environment: { STATE_MACHINE_ARN: this.workflow.stateMachineArn },
    });
    this.workflow.grantStartExecution(this.launcher);
  }
}
