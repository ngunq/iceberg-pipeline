import * as cdk from 'aws-cdk-lib';
import * as s3 from 'aws-cdk-lib/aws-s3';
import * as glue from 'aws-cdk-lib/aws-glue';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as s3n from 'aws-cdk-lib/aws-s3-notifications';
import * as lambda from 'aws-cdk-lib/aws-lambda';
import * as events from 'aws-cdk-lib/aws-events';
import * as targets from 'aws-cdk-lib/aws-events-targets';
import { Construct } from 'constructs';
import * as path from 'path';

export class IcebergPipelineStack extends cdk.Stack {
  constructor(scope: Construct, id: string, props?: cdk.StackProps) {
    super(scope, id, props);

    // Get configuration from context or use defaults
    const projectName = this.node.tryGetContext('projectName') || 'iceberg-pipeline';
    const environment = this.node.tryGetContext('environment') || 'dev';
    
    // ====================================
    // S3 BUCKETS
    // ====================================
    
    // RAW bucket for incoming data
    const rawBucket = new s3.Bucket(this, 'RawBucket', {
      bucketName: `${projectName}-raw-${environment}-${this.account}`,
      versioned: true,
      encryption: s3.BucketEncryption.S3_MANAGED,
      removalPolicy: cdk.RemovalPolicy.DESTROY, // Use RETAIN for production
      autoDeleteObjects: true, // Use false for production
      lifecycleRules: [
        {
          id: 'DeleteOldRawFiles',
          enabled: true,
          expiration: cdk.Duration.days(90),
        },
      ],
    });

    // GOLD bucket for Iceberg tables
    const goldBucket = new s3.Bucket(this, 'GoldBucket', {
      bucketName: `${projectName}-gold-${environment}-${this.account}`,
      versioned: true,
      encryption: s3.BucketEncryption.S3_MANAGED,
      removalPolicy: cdk.RemovalPolicy.DESTROY,
      autoDeleteObjects: true,
    });

    // Scripts bucket for Glue ETL scripts
    const scriptsBucket = new s3.Bucket(this, 'ScriptsBucket', {
      bucketName: `${projectName}-scripts-${environment}-${this.account}`,
      versioned: true,
      encryption: s3.BucketEncryption.S3_MANAGED,
      removalPolicy: cdk.RemovalPolicy.DESTROY,
      autoDeleteObjects: true,
    });

    // ====================================
    // GLUE DATABASE
    // ====================================
    
    const glueDatabase = new glue.CfnDatabase(this, 'GlueDatabase', {
      catalogId: this.account,
      databaseInput: {
        name: `${projectName}_${environment}`,
        description: 'Database for Iceberg tables',
        locationUri: `s3://${goldBucket.bucketName}/`,
      },
    });

    // ====================================
    // IAM ROLE FOR GLUE JOB
    // ====================================
    
    const glueRole = new iam.Role(this, 'GlueJobRole', {
      roleName: `${projectName}-glue-role-${environment}`,
      assumedBy: new iam.ServicePrincipal('glue.amazonaws.com'),
      managedPolicies: [
        iam.ManagedPolicy.fromAwsManagedPolicyName('service-role/AWSGlueServiceRole'),
      ],
    });

    // Grant permissions to S3 buckets
    rawBucket.grantRead(glueRole);
    goldBucket.grantReadWrite(glueRole);
    scriptsBucket.grantRead(glueRole);

    // Additional permissions for Glue Data Catalog
    glueRole.addToPolicy(new iam.PolicyStatement({
      effect: iam.Effect.ALLOW,
      actions: [
        'glue:GetDatabase',
        'glue:GetTable',
        'glue:GetPartitions',
        'glue:CreateTable',
        'glue:UpdateTable',
        'glue:DeleteTable',
        'glue:BatchCreatePartition',
        'glue:BatchDeletePartition',
        'glue:BatchUpdatePartition',
      ],
      resources: [
        `arn:aws:glue:${this.region}:${this.account}:catalog`,
        `arn:aws:glue:${this.region}:${this.account}:database/${glueDatabase.ref}`,
        `arn:aws:glue:${this.region}:${this.account}:table/${glueDatabase.ref}/*`,
      ],
    }));

    // CloudWatch Logs permissions
    glueRole.addToPolicy(new iam.PolicyStatement({
      effect: iam.Effect.ALLOW,
      actions: [
        'logs:CreateLogGroup',
        'logs:CreateLogStream',
        'logs:PutLogEvents',
      ],
      resources: ['arn:aws:logs:*:*:*'],
    }));

    // ====================================
    // GLUE JOB
    // ====================================
    
    const glueJob = new glue.CfnJob(this, 'IcebergETLJob', {
      name: `${projectName}-iceberg-etl-${environment}`,
      role: glueRole.roleArn,
      command: {
        name: 'glueetl',
        scriptLocation: `s3://${scriptsBucket.bucketName}/scripts/iceberg_etl.py`,
        pythonVersion: '3',
      },
      glueVersion: '4.0',
      workerType: 'G.1X',
      numberOfWorkers: 2,
      maxRetries: 0,
      timeout: 60,
      defaultArguments: {
        '--enable-glue-datacatalog': 'true',
        '--enable-continuous-cloudwatch-log': 'true',
        '--enable-metrics': 'true',
        '--enable-spark-ui': 'true',
        '--spark-event-logs-path': `s3://${scriptsBucket.bucketName}/spark-logs/`,
        '--job-language': 'python',
        '--TempDir': `s3://${scriptsBucket.bucketName}/temp/`,
        '--RAW_BUCKET': rawBucket.bucketName,
        '--GOLD_BUCKET': goldBucket.bucketName,
        '--DATABASE_NAME': glueDatabase.ref,
        '--TABLE_NAME': 'transactions',
        '--datalake-formats': 'iceberg',
        '--conf': [
          'spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions',
          'spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog',
          'spark.sql.catalog.glue_catalog.warehouse=s3://' + goldBucket.bucketName + '/',
          'spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog',
          'spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO',
        ].join(' --conf '),
      },
    });

    glueJob.node.addDependency(glueDatabase);

    // ====================================
    // LAMBDA TRIGGER FOR GLUE JOB
    // ====================================
    
    const glueJobTriggerLambda = new lambda.Function(this, 'GlueJobTrigger', {
      functionName: `${projectName}-glue-trigger-${environment}`,
      runtime: lambda.Runtime.PYTHON_3_11,
      handler: 'index.handler',
      code: lambda.Code.fromInline(`
import json
import boto3
import os

glue_client = boto3.client('glue')

def handler(event, context):
    job_name = os.environ['GLUE_JOB_NAME']
    
    # Extract S3 object details from event
    for record in event['Records']:
        bucket = record['s3']['bucket']['name']
        key = record['s3']['object']['key']
        
        print(f"Triggered by file: s3://{bucket}/{key}")
        
        # Start Glue job
        response = glue_client.start_job_run(
            JobName=job_name,
            Arguments={
                '--S3_INPUT_PATH': f"s3://{bucket}/{key}"
            }
        )
        
        print(f"Started Glue job run: {response['JobRunId']}")
        
    return {
        'statusCode': 200,
        'body': json.dumps('Glue job triggered successfully')
    }
      `),
      environment: {
        GLUE_JOB_NAME: glueJob.ref,
      },
      timeout: cdk.Duration.seconds(30),
    });

    // Grant Lambda permission to start Glue jobs
    glueJobTriggerLambda.addToRolePolicy(new iam.PolicyStatement({
      effect: iam.Effect.ALLOW,
      actions: ['glue:StartJobRun'],
      resources: [
        `arn:aws:glue:${this.region}:${this.account}:job/${glueJob.ref}`,
      ],
    }));

    // Add S3 event notification to trigger Lambda
    rawBucket.addEventNotification(
      s3.EventType.OBJECT_CREATED,
      new s3n.LambdaDestination(glueJobTriggerLambda),
      { prefix: 'input/', suffix: '.csv' }
    );

    // ====================================
    // OUTPUTS
    // ====================================
    
    new cdk.CfnOutput(this, 'RawBucketName', {
      value: rawBucket.bucketName,
      description: 'RAW S3 Bucket Name',
      exportName: `${projectName}-raw-bucket-${environment}`,
    });

    new cdk.CfnOutput(this, 'GoldBucketName', {
      value: goldBucket.bucketName,
      description: 'GOLD S3 Bucket Name',
      exportName: `${projectName}-gold-bucket-${environment}`,
    });

    new cdk.CfnOutput(this, 'ScriptsBucketName', {
      value: scriptsBucket.bucketName,
      description: 'Scripts S3 Bucket Name',
      exportName: `${projectName}-scripts-bucket-${environment}`,
    });

    new cdk.CfnOutput(this, 'GlueDatabaseName', {
      value: glueDatabase.ref,
      description: 'Glue Database Name',
      exportName: `${projectName}-database-${environment}`,
    });

    new cdk.CfnOutput(this, 'GlueJobName', {
      value: glueJob.ref,
      description: 'Glue ETL Job Name',
      exportName: `${projectName}-glue-job-${environment}`,
    });

    new cdk.CfnOutput(this, 'AthenaQueryLocation', {
      value: `SELECT * FROM "${glueDatabase.ref}"."transactions" LIMIT 10;`,
      description: 'Sample Athena Query',
    });
  }
}