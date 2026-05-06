import * as cdk from 'aws-cdk-lib/core';
import * as s3 from 'aws-cdk-lib/aws-s3';
import * as glue from 'aws-cdk-lib/aws-glue';
import * as firehose from 'aws-cdk-lib/aws-kinesisfirehose';
import * as cloudwatch from 'aws-cdk-lib/aws-cloudwatch';
import * as lambda from 'aws-cdk-lib/aws-lambda';
import * as nodejs from 'aws-cdk-lib/aws-lambda-nodejs';
import * as iam from 'aws-cdk-lib/aws-iam';
import type { Construct } from 'constructs';
import * as path from 'node:path';

export class MetricStreamStack extends cdk.Stack {
  constructor(scope: Construct, id: string, props?: cdk.StackProps) {
    super(scope, id, props);

    // S3 バケット（メトリクスデータ保存先）
    const metricsBucket = new s3.Bucket(this, 'MetricsBucket', {
      removalPolicy: cdk.RemovalPolicy.DESTROY,
      autoDeleteObjects: true,
    });

    // Glue Database
    const database = new glue.CfnDatabase(this, 'MetricsDatabase', {
      catalogId: this.account,
      databaseInput: {
        name: 'metric_stream_db',
      },
    });

    // Glue Table（Parquet フォーマット + パーティション射影）
    const table = new glue.CfnTable(this, 'MetricsTable', {
      catalogId: this.account,
      databaseName: 'metric_stream_db',
      tableInput: {
        name: 'metrics',
        partitionKeys: [
          { name: 'year', type: 'string' },
          { name: 'month', type: 'string' },
          { name: 'day', type: 'string' },
        ],
        parameters: {
          'projection.enabled': 'true',
          'projection.year.type': 'integer',
          'projection.year.range': '2024,2030',
          'projection.month.type': 'integer',
          'projection.month.range': '1,12',
          'projection.month.digits': '2',
          'projection.day.type': 'integer',
          'projection.day.range': '1,31',
          'projection.day.digits': '2',
          'storage.location.template': `s3://${metricsBucket.bucketName}/metrics/year=\${year}/month=\${month}/day=\${day}/`,
        },
        storageDescriptor: {
          columns: [
            { name: 'metric_stream_name', type: 'string' },
            { name: 'account_id', type: 'string' },
            { name: 'region', type: 'string' },
            { name: 'namespace', type: 'string' },
            { name: 'metric_name', type: 'string' },
            { name: 'timestamp', type: 'timestamp' },
            { name: 'dimensions', type: 'map<string,string>' },
            {
              name: 'value',
              type: 'struct<min:double,max:double,count:double,sum:double>',
            },
            { name: 'unit', type: 'string' },
          ],
          location: `s3://${metricsBucket.bucketName}/metrics/`,
          inputFormat:
            'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat',
          outputFormat:
            'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat',
          serdeInfo: {
            serializationLibrary:
              'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe',
          },
          parameters: {
            classification: 'parquet',
          },
        },
      },
    });
    table.addDependency(database);

    // Firehose 配信ストリーム（Parquet 変換付き）
    const s3Destination = new firehose.S3Bucket(metricsBucket, {
      dataOutputPrefix:
        'metrics/year=!{timestamp:yyyy}/month=!{timestamp:MM}/day=!{timestamp:dd}/',
      errorOutputPrefix:
        'errors/!{firehose:error-output-type}/year=!{timestamp:yyyy}/month=!{timestamp:MM}/day=!{timestamp:dd}/',
      dataFormatConversion: {
        schemaConfiguration: firehose.SchemaConfiguration.fromCfnTable(table),
        inputFormat: firehose.InputFormat.OPENX_JSON,
        outputFormat: firehose.OutputFormat.PARQUET,
      },
    });

    const deliveryStream = new firehose.DeliveryStream(
      this,
      'MetricsDeliveryStream',
      {
        destination: s3Destination,
      },
    );

    // CloudWatch Metric Stream → Firehose への IAM ロール
    const metricStreamRole = new iam.Role(this, 'MetricStreamRole', {
      assumedBy: new iam.ServicePrincipal(
        'streams.metrics.cloudwatch.amazonaws.com',
      ),
    });
    deliveryStream.grantPutRecords(metricStreamRole);

    // CloudWatch Metric Stream
    new cloudwatch.CfnMetricStream(this, 'MetricStream', {
      name: 'custom-metric-stream',
      firehoseArn: deliveryStream.deliveryStreamArn,
      roleArn: metricStreamRole.roleArn,
      outputFormat: 'json',
      includeFilters: [
        {
          namespace: 'Custom/MetricStreamTest',
        },
      ],
    });

    // Lambda 関数（カスタムメトリクス発行用）
    const putMetricsFunction = new nodejs.NodejsFunction(
      this,
      'PutMetricsFunction',
      {
        runtime: lambda.Runtime.NODEJS_22_X,
        entry: path.join(__dirname, '../lambda/put-metrics/index.ts'),
        handler: 'handler',
        timeout: cdk.Duration.minutes(5),
        memorySize: 128,
      },
    );

    putMetricsFunction.addToRolePolicy(
      new iam.PolicyStatement({
        actions: ['cloudwatch:PutMetricData'],
        resources: ['*'],
      }),
    );

    // Outputs
    new cdk.CfnOutput(this, 'MetricsBucketName', {
      value: metricsBucket.bucketName,
    });
    new cdk.CfnOutput(this, 'LambdaFunctionName', {
      value: putMetricsFunction.functionName,
    });
    new cdk.CfnOutput(this, 'DeliveryStreamName', {
      value: deliveryStream.deliveryStreamName,
    });
  }
}
