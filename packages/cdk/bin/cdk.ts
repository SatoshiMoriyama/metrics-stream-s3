#!/usr/bin/env node
import * as cdk from 'aws-cdk-lib/core';
import { MetricStreamStack } from '../lib/metric-stream-stack';

const app = new cdk.App();
new MetricStreamStack(app, 'MetricStreamStack');
