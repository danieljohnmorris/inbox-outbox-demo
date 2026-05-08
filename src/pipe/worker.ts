import { DescribeTableCommand, ScanCommand } from "@aws-sdk/client-dynamodb";
import {
  DescribeStreamCommand,
  GetRecordsCommand,
  GetShardIteratorCommand,
} from "@aws-sdk/client-dynamodb-streams";
import { unmarshall } from "@aws-sdk/util-dynamodb";
import { ddb, ddbStreams, NAMES } from "../shared/aws.ts";
import { publish } from "./publish.ts";

const POLL_MS = 1000;
const PENDING_SCAN_MS = 5_000;
const SHARD_REFRESH_MS = 30_000;

async function streamArn(): Promise<string> {
  const desc = await ddb.send(new DescribeTableCommand({ TableName: NAMES.outboxTable }));
  const arn = desc.Table?.LatestStreamArn;
  if (!arn) throw new Error("Outbox stream not enabled");
  return arn;
}

async function publishRecord(item: Record<string, unknown>) {
  try {
    const outcome = await publish(item);
    if (outcome === "published") console.log(`[pipe] published ${item.type} ${item.outboxId}`);
  } catch (err) {
    console.error(`[pipe] publish failed for ${item.outboxId}:`, err);
  }
}

async function flushPending() {
  const res = await ddb.send(
    new ScanCommand({
      TableName: NAMES.outboxTable,
      FilterExpression: "#s = :pending",
      ExpressionAttributeNames: { "#s": "status" },
      ExpressionAttributeValues: { ":pending": { S: "PENDING" } },
    }),
  );
  for (const raw of res.Items ?? []) {
    const item = unmarshall(raw as Parameters<typeof unmarshall>[0]);
    await publishRecord(item);
  }
}

function scheduleFlush() {
  let running = false;
  const tick = async () => {
    if (running) {
      setTimeout(tick, PENDING_SCAN_MS);
      return;
    }
    running = true;
    try {
      await flushPending();
    } catch (err) {
      console.error("[pipe] pending scan failed:", err);
    } finally {
      running = false;
      setTimeout(tick, PENDING_SCAN_MS);
    }
  };
  setTimeout(tick, PENDING_SCAN_MS);
}

async function getIteratorForShard(arn: string, shardId: string): Promise<string | undefined> {
  const it = await ddbStreams.send(
    new GetShardIteratorCommand({
      StreamArn: arn,
      ShardId: shardId,
      ShardIteratorType: "LATEST",
    }),
  );
  return it.ShardIterator;
}

async function streamLoop(arn: string) {
  const known = new Map<string, string>(); // shardId -> iterator
  let lastShardRefresh = 0;

  const refreshShards = async () => {
    const desc = await ddbStreams.send(new DescribeStreamCommand({ StreamArn: arn }));
    for (const shard of desc.StreamDescription?.Shards ?? []) {
      if (!shard.ShardId || known.has(shard.ShardId)) continue;
      const iterator = await getIteratorForShard(arn, shard.ShardId);
      if (iterator) known.set(shard.ShardId, iterator);
    }
    lastShardRefresh = Date.now();
  };

  await refreshShards();

  while (true) {
    if (Date.now() - lastShardRefresh > SHARD_REFRESH_MS) {
      await refreshShards();
    }

    for (const [shardId, iterator] of known) {
      try {
        const res = await ddbStreams.send(
          new GetRecordsCommand({ ShardIterator: iterator, Limit: 25 }),
        );
        for (const rec of res.Records ?? []) {
          if (rec.eventName !== "INSERT" || !rec.dynamodb?.NewImage) continue;
          const item = unmarshall(rec.dynamodb.NewImage as Parameters<typeof unmarshall>[0]);
          await publishRecord(item);
        }
        if (res.NextShardIterator) {
          known.set(shardId, res.NextShardIterator);
        } else {
          known.delete(shardId);
        }
      } catch (err) {
        const name = (err as { name?: string }).name ?? "";
        if (name === "TrimmedDataAccessException" || name === "ExpiredIteratorException") {
          console.warn(`[pipe] iterator ${name} on ${shardId}, relying on PENDING scan`);
          known.delete(shardId);
        } else {
          throw err;
        }
      }
    }

    if (known.size === 0) return;
    await new Promise((r) => setTimeout(r, POLL_MS));
  }
}

async function run() {
  const arn = await streamArn();
  console.log(`[pipe] reading stream ${arn}`);

  await flushPending();
  scheduleFlush();

  while (true) {
    try {
      await streamLoop(arn);
    } catch (err) {
      console.error("[pipe] stream loop error, reconnecting:", err);
    }
    await new Promise((r) => setTimeout(r, POLL_MS));
  }
}

run().catch((err) => {
  console.error(err);
  process.exit(1);
});
