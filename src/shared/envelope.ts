export type Envelope<T = unknown> = {
  id: string;
  type: string;
  source: string;
  occurredAt: string;
  data: T;
};

export type OrderCreated = {
  orderId: string;
  customerId: string;
  amountCents: number;
};
