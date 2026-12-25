const http = require('http');
const { createKafka } = require('./lib/kafka');
const { decodeConfluent } = require('./lib/avro');
const { json } = require('./lib/http');
const { orderListing } = require('./lib/listing');

const registry = process.env.SCHEMA_REGISTRY_URL || 'http://localhost:18001';
// The projection keeps the newest orders only: it lives in memory, and a steady stream of orders would fill it.
const maxOrders = Math.max(1, Number(process.env.PROJECTION_MAX_ORDERS) || 5000);
const orders = new Map();
const kafka = createKafka('order-projection');

function apply(event) {
  if (event.eventType === 'ORDER_CREATED') {
    orders.set(event.orderId, { ...event, createdAt: event.occurredAt, openQuantity: event.quantity, events: [event] });
    // A Map keeps the order of insertion, and an update does not move an entry: the first key is the oldest order.
    while (orders.size > maxOrders) orders.delete(orders.keys().next().value);
  }
  if (event.eventType === 'ORDER_EXECUTED' || event.eventType === 'ORDER_REJECTED') {
    const current = orders.get(event.orderId);
    if (current) orders.set(event.orderId, { ...current, status: event.status, riskDecision: event.riskDecision, reason: event.reason,
      filledQuantity: event.filledQuantity, openQuantity: current.quantity - event.filledQuantity, updatedAt: event.occurredAt,
      events: [...(current.events || []), event] });
  }
}

async function start() {
  const consumer = kafka.consumer({ groupId: 'order-projection-v1' });
  await consumer.connect();
  await consumer.subscribe({ topic: 'orders.created', fromBeginning: false });
  await consumer.subscribe({ topic: 'orders.executed', fromBeginning: false });
  await consumer.run({ eachMessage: async ({ message }) => apply((await decodeConfluent(message.value, registry)).decoded) });
  http.createServer((req, res) => {
    if (req.url === '/health') return json(res, 200, { status: 'UP' });
    const url = new URL(req.url, 'http://projection');
    if (url.pathname === '/orders') return json(res, 200, orderListing(orders, url.searchParams.get('limit')));
    const match = url.pathname.match(/^\/orders\/([^/]+)$/);
    if (match) return orders.has(match[1]) ? json(res, 200, orders.get(match[1])) : json(res, 404, { error: 'order not projected yet' });
    return json(res, 404, { error: 'not found' });
  }).listen(process.env.PORT || 8082, () => console.log('order projection ready'));
}
start().catch(error => { console.error(error); process.exit(1); });
