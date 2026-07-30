const { createKafka, send } = require('./lib/kafka');
const { registerSchema, encodeConfluent, decodeConfluent } = require('./lib/avro');

const registry = process.env.SCHEMA_REGISTRY_URL || 'http://localhost:18001';
const kafka = createKafka('execution-simulator');

async function start() {
  const producer = kafka.producer();
  const consumer = kafka.consumer({ groupId: 'execution-simulator-v1' });
  await producer.connect(); await consumer.connect();
  const schemaId = await registerSchema(registry);
  await consumer.subscribe({ topic: 'orders.created', fromBeginning: false });
  await consumer.run({ eachMessage: async ({ message }) => {
    const incoming = (await decodeConfluent(message.value, registry)).decoded;
    const notional = incoming.quantity * incoming.limitPrice;
    const rejected = notional > 250000;
    const filledQuantity = rejected ? 0 : incoming.quantity <= 5 ? incoming.quantity : Math.max(1, Math.floor(incoming.quantity * 0.4));
    const status = rejected ? 'REJECTED' : filledQuantity === incoming.quantity ? 'FILLED' : 'PARTIALLY_FILLED';
    const execution = { ...incoming, eventType: rejected ? 'ORDER_REJECTED' : 'ORDER_EXECUTED', status, filledQuantity,
      riskDecision: rejected ? 'REJECTED' : 'APPROVED', reason: rejected ? 'Order notional exceeds EUR 250,000 desk limit' : '', occurredAt: new Date().toISOString() };
    await send(producer, 'orders.executed', execution, schemaId, encodeConfluent);
  }});
  console.log('execution simulator ready');
}
start().catch(error => { console.error(error); process.exit(1); });
