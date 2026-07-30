const { Kafka, logLevel } = require('kafkajs');

function createKafka(clientId) {
  return new Kafka({ clientId, brokers: (process.env.KAFKA_BROKERS || 'localhost:19092').split(','), logLevel: logLevel.NOTHING });
}

async function send(producer, topic, order, schemaId, encode) {
  await producer.send({ topic, acks: -1, messages: [{ key: order.orderId, value: encode(order, schemaId), headers: { 'correlation-id': order.orderId, 'content-type': 'application/vnd.schemaregistry.v1+avro' } }] });
}

module.exports = { createKafka, send };

