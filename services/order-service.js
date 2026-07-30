const http = require('http');
const { createOrder } = require('./lib/orders');
const { json, readJson } = require('./lib/http');
const { createKafka, send } = require('./lib/kafka');
const { registerSchema, encodeConfluent } = require('./lib/avro');

const kafka = createKafka('order-service');
const producer = kafka.producer();
let schemaId;

async function start() {
  await producer.connect();
  schemaId = await registerSchema(process.env.SCHEMA_REGISTRY_URL || 'http://localhost:18001');
  http.createServer(async (req, res) => {
    if (req.method === 'GET' && req.url === '/health') return json(res, 200, { status: 'UP' });
    if (req.method === 'POST' && req.url === '/orders') {
      try {
        const order = createOrder(await readJson(req));
        await send(producer, 'orders.created', { ...order, eventType: 'ORDER_CREATED', riskDecision: 'PENDING', reason: '', occurredAt: order.createdAt }, schemaId, encodeConfluent);
        return json(res, 201, order);
      } catch (error) { return json(res, 400, { error: error.message }); }
    }
    return json(res, 404, { error: 'not found' });
  }).listen(process.env.PORT || 8080, () => console.log('order service ready'));
}
start().catch(error => { console.error(error); process.exit(1); });
