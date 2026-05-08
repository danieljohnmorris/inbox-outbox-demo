import { claim } from "../src/payments/inbox.ts";

const eventId = process.argv[2];
const lease = Number(process.argv[3] ?? "10");
if (!eventId) {
  console.error("usage: pnpm chaos:stuck-claim <eventId> [leaseSec]");
  process.exit(1);
}

claim(eventId, "OrderCreated", lease)
  .then((r) => {
    console.log(`pre-claimed ${eventId} for ${lease}s, exiting without markProcessed:`);
    console.log(JSON.stringify(r, null, 2));
  })
  .catch((err) => {
    console.error(err);
    process.exit(1);
  });
