
# Welcome to your CDK Python project!

This is a blank project for CDK development with Python.

The `cdk.json` file tells the CDK Toolkit how to execute your app.

This project is set up like a standard Python project.  The initialization
process also creates a virtualenv within this project, stored under the `.venv`
directory.  To create the virtualenv it assumes that there is a `python3`
(or `python` for Windows) executable in your path with access to the `venv`
package. If for any reason the automatic creation of the virtualenv fails,
you can create the virtualenv manually.

To manually create a virtualenv on MacOS and Linux:

```
$ python3 -m venv .venv
```

After the init process completes and the virtualenv is created, you can use the following
step to activate your virtualenv.

```
$ source .venv/bin/activate
```

If you are a Windows platform, you would activate the virtualenv like this:

```
% .venv\Scripts\activate.bat
```

Once the virtualenv is activated, you can install the required dependencies.

```
$ pip install -r requirements.txt
```

At this point you can now synthesize the CloudFormation template for this code.

```
$ cdk synth
```

To add additional dependencies, for example other CDK libraries, just add
them to your `setup.py` file and rerun the `pip install -r requirements.txt`
command.

## Useful commands

 * `cdk ls`          list all stacks in the app
 * `cdk synth`       emits the synthesized CloudFormation template
 * `cdk deploy`      deploy this stack to your default AWS account/region
 * `cdk diff`        compare deployed stack with current state
 * `cdk docs`        open CDK documentation

Enjoy!



### How to run CDK for MWAA
0. Create an account in AWS
1. In AWS console, create a user in IAM
2. Create new access key
3. In AWS console, under the new user, grant inline policy to the role
```{
	"Version": "2012-10-17",
	"Statement": [
		{
			"Action": [
				"cloudformation:*"
			],
			"Resource": "*",
			"Effect": "Allow"
		},
		{
			"Condition": {
				"ForAnyValue:StringEquals": {
					"aws:CalledVia": [
						"cloudformation.amazonaws.com"
					]
				}
			},
			"Action": "*",
			"Resource": "*",
			"Effect": "Allow"
		},
		{
			"Action": "s3:*",
			"Resource": "arn:aws:s3:::cdktoolkit-stagingbucket-*",
			"Effect": "Allow"
		},
		{
			"Effect": "Allow",
			"Action": [
				"ssm:GetParameter"
			],
			"Resource": "arn:aws:ssm:us-west-2:*:parameter/cdk-bootstrap/*"
		},
		{
			"Sid": "assumerole",
			"Effect": "Allow",
			"Action": [
				"sts:AssumeRole",
				"iam:PassRole"
			],
			"Resource": [
				"arn:aws:iam::*:role/cdk-readOnlyRole",
				"arn:aws:iam::*:role/cdk-hnb659fds-deploy-role-*",
				"arn:aws:iam::*:role/cdk-hnb659fds-file-publishing-*"
			]
		}
	]
}
```
4. Add policy `AmazonEC2FullAccess`, `AmazonS3FullAccess` and `IAMFullAccess`
5. locally, run `aws configure` to set up your user
6. Follow (instruction)[https://docs.aws.amazon.com/cdk/v2/guide/getting_started.html] to set up CDK
7. In `app.py` update to your AWS account number
8. run `cdk bootstrap` to test your cdk setup
9. run `cdk deploy mwaa-backend` to set up VPC
10. run `cdk deploy mwaa-environment` to set up MWAA