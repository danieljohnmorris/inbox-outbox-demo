import { createOrder } from "../src/orders/service.ts";

const customerId = process.argv[2] ?? "cus_demo";
const amountCents = Number(process.argv[3] ?? "4200");

createOrder({ customerId, amountCents })
  .then(({ orderId, eventId }) => {
    console.log(JSON.stringify({ orderId, eventId, customerId, amountCents }, null, 2));
  })
  .catch((err) => {
    console.error(err);
    process.exit(1);
  });
