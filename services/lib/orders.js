const crypto = require('crypto');

function createOrder(input) {
  const quantity = Number(input.quantity);
  const limitPrice = Number(input.limitPrice);
  if (!input.customerId || !input.instrument || !['BUY', 'SELL'].includes(input.side)) {
    throw new Error('customerId, instrument and side (BUY or SELL) are required');
  }
  if (!Number.isInteger(quantity) || quantity <= 0 || !Number.isFinite(limitPrice) || limitPrice <= 0) {
    throw new Error('quantity and limitPrice must be positive numbers');
  }
  return {
    orderId: input.orderId || `ord-${crypto.randomUUID()}`,
    customerId: input.customerId,
    instrument: input.instrument,
    side: input.side,
    quantity,
    limitPrice,
    orderType: input.orderType || 'LIMIT',
    timeInForce: input.timeInForce || 'DAY',
    venue: input.venue || 'XETRA',
    trader: input.trader || 'D. KNIPPING',
    status: 'NEW',
    filledQuantity: 0,
    openQuantity: quantity,
    createdAt: new Date().toISOString()
  };
}

module.exports = { createOrder };
