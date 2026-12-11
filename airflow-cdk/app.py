#!/usr/bin/env python3
import os

import aws_cdk as cdk

from airflow_cdk.mwaa_cdk_backend import MwaaCdkStackBackend
from airflow_cdk.mwaa_cdk_env import MwaaCdkStackEnv


app = cdk.App()
## Replace to your account
ENV=cdk.Environment(
    account=os.environ.get("CDK_DEFAULT_ACCOUNT") or "xxxx",
    region=os.environ.get("AWS_REGION") or os.environ.get("CDK_DEFAULT_REGION") or "us-west-2",
)
mwaa_props = {
    'dagss3location': os.environ.get("S3_BUCKET", "slickdeals-etl-bucket"),
    'mwaa_env': os.environ.get("MWAA_ENV", "slickdeals-mwaa"),
}

mwaa_hybrid_backend = MwaaCdkStackBackend(
    scope=app,
    id="mwaa-backend",
    env=ENV,
    mwaa_props=mwaa_props
)

mwaa_hybrid_env = MwaaCdkStackEnv(
    scope=app,
    id="mwaa-environment",
    vpc=mwaa_hybrid_backend.vpc,
    env=ENV,
    mwaa_props=mwaa_props
)

app.synth()
