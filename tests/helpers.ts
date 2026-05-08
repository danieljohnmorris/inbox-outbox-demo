import { DescribeTableCommand, ResourceNotFoundException } from "@aws-sdk/client-dynamodb";
import { ListEventBusesCommand } from "@aws-sdk/client-eventbridge";
import { ddb, eb, NAMES } from "../src/shared/aws.ts";

export async function ensureBootstrap(): Promise<void> {
  try {
    await ddb.send(new DescribeTableCommand({ TableName: NAMES.outboxTable }));
  } catch (err) {
    if (err instanceof ResourceNotFoundException) {
      throw new Error(
        `Outbox table not found - run 'pnpm up && pnpm bootstrap' before 'pnpm test'`,
      );
    }
    throw err;
  }
  const buses = await eb.send(new ListEventBusesCommand({ NamePrefix: NAMES.eventBus }));
  if (!buses.EventBuses?.some((b) => b.Name === NAMES.eventBus)) {
    throw new Error(
      `EventBus '${NAMES.eventBus}' not found - run 'pnpm bootstrap' before 'pnpm test'`,
    );
  }
}
