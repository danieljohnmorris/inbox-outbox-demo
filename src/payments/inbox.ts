import {
  ConditionalCheckFailedException,
  GetItemCommand,
  PutItemCommand,
  UpdateItemCommand,
} from "@aws-sdk/client-dynamodb";
import { marshall, unmarshall } from "@aws-sdk/util-dynamodb";
import { ddb, NAMES } from "../shared/aws.ts";

export const DEFAULT_LEASE_SECONDS = 30;

export type ClaimResult =
  | { kind: "claimed"; expiresAt: string }
  | { kind: "leased"; expiresAt: string }
  | { kind: "processed" };

export async function claim(
  eventId: string,
  type: string,
  leaseSeconds: number = DEFAULT_LEASE_SECONDS,
): Promise<ClaimResult> {
  const now = new Date();
  const expiresAt = new Date(now.getTime() + leaseSeconds * 1000).toISOString();
  try {
    await ddb.send(
      new PutItemCommand({
        TableName: NAMES.inboxTable,
        Item: marshall({
          eventId,
          type,
          status: "PROCESSING",
          claimedAt: now.toISOString(),
          expiresAt,
        }),
        ConditionExpression:
          "attribute_not_exists(eventId) OR (#s = :processing AND expiresAt < :nowIso)",
        ExpressionAttributeNames: { "#s": "status" },
        ExpressionAttributeValues: {
          ":processing": { S: "PROCESSING" },
          ":nowIso": { S: now.toISOString() },
        },
      }),
    );
    return { kind: "claimed", expiresAt };
  } catch (err) {
    if (!(err instanceof ConditionalCheckFailedException)) throw err;
  }

  const existing = await ddb.send(
    new GetItemCommand({
      TableName: NAMES.inboxTable,
      Key: { eventId: { S: eventId } },
    }),
  );
  if (!existing.Item) return { kind: "leased", expiresAt: now.toISOString() };
  const item = unmarshall(existing.Item);
  if (item.status === "PROCESSED") return { kind: "processed" };
  return { kind: "leased", expiresAt: String(item.expiresAt ?? "") };
}

export async function markProcessed(eventId: string): Promise<void> {
  await ddb.send(
    new UpdateItemCommand({
      TableName: NAMES.inboxTable,
      Key: { eventId: { S: eventId } },
      UpdateExpression: "SET #s = :s, processedAt = :p REMOVE expiresAt",
      ExpressionAttributeNames: { "#s": "status" },
      ExpressionAttributeValues: {
        ":s": { S: "PROCESSED" },
        ":p": { S: new Date().toISOString() },
      },
    }),
  );
}
