import { resolve } from "node:path";
import { App, CfnOutput, Stack } from "aws-cdk-lib";
import { IcebergLake } from "../lib/lake";

const app = new App();
const stack = new Stack(app, "IcebergEtlExample");
const root = resolve(__dirname, "../../..");
const lake = new IcebergLake(stack, "Lake", {
  namespace: "demo",
  glueScriptPath: resolve(root, "examples/aws/glue_job.py"),
  launcherDirectory: resolve(root, "examples/aws"),
  pipelinePath: resolve(root, "examples/orders.yaml"),
  wheelBundleDirectory: resolve(root, "dist/glue"),
});
new CfnOutput(stack, "DataBucket", { value: lake.data.bucketName });
new CfnOutput(stack, "Launcher", { value: lake.launcher.functionName });
new CfnOutput(stack, "StateMachineArn", { value: lake.workflow.stateMachineArn });
