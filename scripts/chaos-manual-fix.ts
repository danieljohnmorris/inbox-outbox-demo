import { DeleteItemCommand, GetItemCommand } from "@aws-sdk/client-dynamodb";
import { unmarshall } from "@aws-sdk/util-dynamodb";
import { PutEventsCommand } from "@aws-sdk/client-eventbridge";
import { ddb, eb, NAMES } from "../src/shared/aws.ts";

const eventId = process.argv[2];
if (!eventId) {
  console.error("usage: pnpm chaos:manual-fix <eventId>");
  console.error("simulates an operator clearing an inbox row to 'force a retry', then redriving.");
  process.exit(1);
}

async function main() {
  const outbox = await ddb.send(
    new GetItemCommand({
      TableName: NAMES.outboxTable,
      Key: { outboxId: { S: eventId } },
    }),
  );
  if (!outbox.Item) {
    console.error(`no outbox row for ${eventId}`);
    process.exit(1);
  }
  const row = unmarshall(outbox.Item);

  await ddb.send(
    new DeleteItemCommand({
      TableName: NAMES.inboxTable,
      Key: { eventId: { S: eventId } },
    }),
  );
  console.log(`step 1: deleted inbox row for ${eventId}`);

  await eb.send(
    new PutEventsCommand({
      Entries: [
        {
          EventBusName: NAMES.eventBus,
          Source: String(row.source),
          DetailType: String(row.type),
          Detail: JSON.stringify({
            id: row.outboxId,
            type: row.type,
            source: row.source,
            occurredAt: row.occurredAt,
            data: row.payload,
          }),
        },
      ],
    }),
  );
  console.log(`step 2: republished ${row.type} ${eventId}`);
  console.log("watch the payments log: the consumer will charge again because nothing dedups it.");
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
