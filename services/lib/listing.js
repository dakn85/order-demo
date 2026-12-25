// The blotter shows the newest orders; the figures above it cover every order the projection holds.
const DEFAULT_LIMIT = 200;

function orderListing(orders, requested) {
  const all = [...orders.values()];
  const limit = Math.min(all.length, Math.max(1, Number(requested) || DEFAULT_LIMIT));
  let gross = 0, approvedQuantity = 0, filledQuantity = 0, openExposure = 0, rejected = 0;
  for (const order of all) {
    gross += order.quantity * order.limitPrice;
    if (order.status === 'REJECTED') { rejected += 1; continue; }
    approvedQuantity += order.quantity;
    filledQuantity += order.filledQuantity || 0;
    openExposure += (order.openQuantity ?? order.quantity) * order.limitPrice;
  }
  // A Map keeps the order of insertion: the last entries are the newest orders.
  return {
    orders: all.slice(all.length - limit).reverse(),
    total: all.length,
    summary: { gross, approvedQuantity, filledQuantity, openExposure, rejected }
  };
}

module.exports = { orderListing, DEFAULT_LIMIT };
