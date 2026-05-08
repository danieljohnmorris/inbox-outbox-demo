import {
  CreateTableCommand,
  DescribeTableCommand,
  ResourceInUseException,
  ResourceNotFoundException,
} from "@aws-sdk/client-dynamodb";
import {
  CreateEventBusCommand,
  PutRuleCommand,
  PutTargetsCommand,
} from "@aws-sdk/client-eventbridge";
import {
  CreateQueueCommand,
  GetQueueAttributesCommand,
  GetQueueUrlCommand,
  SetQueueAttributesCommand,
} from "@aws-sdk/client-sqs";
import { ddb, eb, sqs, NAMES } from "../src/shared/aws.ts";

async function ensureTable(name: string, withStream: boolean) {
  try {
    await ddb.send(new DescribeTableCommand({ TableName: name }));
    console.log(`table ${name} already exists`);
    return;
  } catch (err) {
    if (!(err instanceof ResourceNotFoundException)) throw err;
  }
  const pk = name === "Orders" ? "orderId" : name === "Outbox" ? "outboxId" : "eventId";
  try {
    await ddb.send(
      new CreateTableCommand({
        TableName: name,
        AttributeDefinitions: [{ AttributeName: pk, AttributeType: "S" }],
        KeySchema: [{ AttributeName: pk, KeyType: "HASH" }],
        BillingMode: "PAY_PER_REQUEST",
        StreamSpecification: withStream
          ? { StreamEnabled: true, StreamViewType: "NEW_IMAGE" }
          : undefined,
      }),
    );
    console.log(`created table ${name}${withStream ? " (with stream)" : ""}`);
  } catch (err) {
    if (!(err instanceof ResourceInUseException)) throw err;
  }
}

async function ensureQueue(): Promise<{ url: string; arn: string }> {
  try {
    await sqs.send(new CreateQueueCommand({ QueueName: NAMES.queue }));
  } catch (err) {
    const name = (err as { name?: string }).name ?? "";
    if (name !== "QueueAlreadyExists" && name !== "QueueNameExists") throw err;
  }
  const { QueueUrl } = await sqs.send(new GetQueueUrlCommand({ QueueName: NAMES.queue }));
  if (!QueueUrl) throw new Error("queue url missing");
  const attrs = await sqs.send(
    new GetQueueAttributesCommand({ QueueUrl, AttributeNames: ["QueueArn", "Policy"] }),
  );
  const arn = attrs.Attributes?.QueueArn;
  if (!arn) throw new Error("queue arn missing");
  const policy = {
    Version: "2012-10-17",
    Statement: [
      {
        Effect: "Allow",
        Principal: { Service: "events.amazonaws.com" },
        Action: "sqs:SendMessage",
        Resource: arn,
      },
    ],
  };
  await sqs.send(
    new SetQueueAttributesCommand({
      QueueUrl,
      Attributes: { Policy: JSON.stringify(policy) },
    }),
  );
  console.log(`queue ready: ${arn}`);
  return { url: QueueUrl, arn };
}

async function ensureEventBus() {
  try {
    await eb.send(new CreateEventBusCommand({ Name: NAMES.eventBus }));
    console.log(`created event bus ${NAMES.eventBus}`);
  } catch (err) {
    const name = (err as { name?: string }).name ?? "";
    if (name !== "ResourceAlreadyExistsException") throw err;
    console.log(`event bus ${NAMES.eventBus} already exists`);
  }
}

async function ensureRule(queueArn: string) {
  await eb.send(
    new PutRuleCommand({
      Name: NAMES.rule,
      EventBusName: NAMES.eventBus,
      EventPattern: JSON.stringify({ source: ["orders"] }),
      State: "ENABLED",
    }),
  );
  await eb.send(
    new PutTargetsCommand({
      Rule: NAMES.rule,
      EventBusName: NAMES.eventBus,
      Targets: [{ Id: "payments-queue", Arn: queueArn }],
    }),
  );
  console.log(`rule ${NAMES.rule} routes orders.* to ${queueArn}`);
}

async function main() {
  await ensureTable(NAMES.ordersTable, false);
  await ensureTable(NAMES.outboxTable, true);
  await ensureTable(NAMES.inboxTable, false);
  const { arn } = await ensureQueue();
  await ensureEventBus();
  await ensureRule(arn);
  console.log("bootstrap complete");
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
