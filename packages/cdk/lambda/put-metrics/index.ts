import {
  CloudWatchClient,
  PutMetricDataCommand,
} from '@aws-sdk/client-cloudwatch';

const client = new CloudWatchClient({});

const NAMESPACE = 'Custom/MetricStreamTest';
const METRIC_NAME = 'TestMetric';

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

export const handler = async (): Promise<{ statusCode: number; body: string }> => {
  const iterations = 60; // 60秒間、1秒ごとにメトリクスを発行
  let count = 0;

  for (let i = 0; i < iterations; i++) {
    const value = Math.random() * 100;

    await client.send(
      new PutMetricDataCommand({
        Namespace: NAMESPACE,
        MetricData: [
          {
            MetricName: METRIC_NAME,
            Value: value,
            Unit: 'None',
            Timestamp: new Date(),
            StorageResolution: 1, // 高解像度（1秒）
          },
        ],
      }),
    );

    count++;
    if (i < iterations - 1) {
      await sleep(1000);
    }
  }

  return {
    statusCode: 200,
    body: JSON.stringify({ message: `Published ${count} metric data points` }),
  };
};
