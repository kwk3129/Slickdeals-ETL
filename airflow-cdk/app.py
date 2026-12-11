#!/usr/bin/env python3
import os

import aws_cdk as cdk

from airflow_cdk.mwaa_cdk_backend import MwaaCdkStackBackend
from airflow_cdk.mwaa_cdk_env import MwaaCdkStackEnv


app = cdk.App()
## Replace to your account
ENV=cdk.Environment(account='xxxx', region='us-west-2')
mwaa_props = {'dagss3location': 'airflow-20240924','mwaa_env' : 'mwaa-airflow-data-engineering'}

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
