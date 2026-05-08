import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { DynamoDBStreamsClient } from "@aws-sdk/client-dynamodb-streams";
import { EventBridgeClient } from "@aws-sdk/client-eventbridge";
import { SQSClient } from "@aws-sdk/client-sqs";

const REGION = "eu-west-1";
const DYNAMO_ENDPOINT = "http://localhost:8000";
const LOCALSTACK_ENDPOINT = "http://localhost:4566";
const credentials = { accessKeyId: "test", secretAccessKey: "test" };

export const ddb = new DynamoDBClient({
  region: REGION,
  endpoint: DYNAMO_ENDPOINT,
  credentials,
});

export const ddbStreams = new DynamoDBStreamsClient({
  region: REGION,
  endpoint: DYNAMO_ENDPOINT,
  credentials,
});

export const eb = new EventBridgeClient({
  region: REGION,
  endpoint: LOCALSTACK_ENDPOINT,
  credentials,
});

export const sqs = new SQSClient({
  region: REGION,
  endpoint: LOCALSTACK_ENDPOINT,
  credentials,
});

export const NAMES = {
  ordersTable: "Orders",
  outboxTable: "Outbox",
  inboxTable: "Inbox",
  eventBus: "demo-bus",
  rule: "orders-to-payments",
  queue: "payments-queue",
};
