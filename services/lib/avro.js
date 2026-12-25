const avro = require('avsc');

const orderSchema = {
  type: 'record', name: 'OrderEvent', namespace: 'com.knippq.orders',
  fields: [
    { name: 'eventType', type: 'string' },
    { name: 'orderId', type: 'string' },
    { name: 'customerId', type: 'string' },
    { name: 'instrument', type: 'string' },
    { name: 'side', type: 'string' },
    { name: 'quantity', type: 'int' },
    { name: 'limitPrice', type: 'double' },
    { name: 'status', type: 'string' },
    { name: 'filledQuantity', type: 'int' },
    { name: 'orderType', type: 'string', default: 'LIMIT' },
    { name: 'timeInForce', type: 'string', default: 'DAY' },
    { name: 'venue', type: 'string', default: 'XETRA' },
    { name: 'trader', type: 'string', default: 'SYSTEM' },
    { name: 'riskDecision', type: 'string', default: 'PENDING' },
    { name: 'reason', type: 'string', default: '' },
    { name: 'occurredAt', type: 'string' }
  ]
};
const type = avro.Type.forSchema(orderSchema);
// One compiled type per schema id: Type.forSchema compiles new reader code on every call, and that code
// stays outside the heap. Compiling per message grew a consumer by about 10 KB per message until it was killed.
const typeCache = new Map();

async function registerSchema(url, subject = 'orders-value') {
  const response = await fetch(`${url}/subjects/${subject}/versions`, {
    method: 'POST', headers: { 'content-type': 'application/vnd.schemaregistry.v1+json' },
    body: JSON.stringify({ schema: JSON.stringify(orderSchema) })
  });
  if (!response.ok) throw new Error(`Schema registry ${response.status}: ${await response.text()}`);
  return (await response.json()).id;
}

function encodeConfluent(event, schemaId) {
  const header = Buffer.alloc(5);
  header.writeUInt8(0, 0);
  header.writeUInt32BE(schemaId, 1);
  return Buffer.concat([header, type.toBuffer(event)]);
}

async function decodeConfluent(value, registryUrl) {
  const buffer = Buffer.from(value);
  if (buffer[0] !== 0) return { encoding: 'binary', rawBase64: buffer.toString('base64') };
  const schemaId = buffer.readUInt32BE(1);
  let known = typeCache.get(schemaId);
  if (!known && registryUrl) {
    const response = await fetch(`${registryUrl}/schemas/ids/${schemaId}`);
    if (!response.ok) throw new Error(`schema ${schemaId} not found`);
    const schema = JSON.parse((await response.json()).schema);
    known = { schema, type: avro.Type.forSchema(schema) };
    typeCache.set(schemaId, known);
  }
  const { schema, type: reader } = known || { schema: orderSchema, type };
  const decoded = reader.fromBuffer(buffer.subarray(5));
  return { encoding: 'avro-confluent', schemaId, schema, decoded, rawBase64: buffer.toString('base64') };
}

module.exports = { orderSchema, registerSchema, encodeConfluent, decodeConfluent };
