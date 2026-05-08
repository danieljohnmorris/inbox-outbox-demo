import { ScanCommand } from "@aws-sdk/client-dynamodb";
import { unmarshall } from "@aws-sdk/util-dynamodb";
import { GetQueueAttributesCommand, GetQueueUrlCommand } from "@aws-sdk/client-sqs";
import { ddb, sqs, NAMES } from "../src/shared/aws.ts";

async function dump(table: string) {
  const res = await ddb.send(new ScanCommand({ TableName: table }));
  const items = (res.Items ?? []).map((i) => unmarshall(i as Parameters<typeof unmarshall>[0]));
  console.log(`\n== ${table} (${items.length}) ==`);
  for (const item of items) console.log(JSON.stringify(item));
}

async function queueDepth() {
  const { QueueUrl } = await sqs.send(new GetQueueUrlCommand({ QueueName: NAMES.queue }));
  if (!QueueUrl) return;
  const attrs = await sqs.send(
    new GetQueueAttributesCommand({
      QueueUrl,
      AttributeNames: [
        "ApproximateNumberOfMessages",
        "ApproximateNumberOfMessagesNotVisible",
      ],
    }),
  );
  console.log(`\n== ${NAMES.queue} ==`);
  console.log(JSON.stringify(attrs.Attributes, null, 2));
}

async function main() {
  await dump(NAMES.ordersTable);
  await dump(NAMES.outboxTable);
  await dump(NAMES.inboxTable);
  await queueDepth();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
