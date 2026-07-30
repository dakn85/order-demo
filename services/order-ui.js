const http = require('http');
const fs = require('fs');
const { readJson, json } = require('./lib/http');

const page = fs.readFileSync(`${__dirname}/order-ui.html`, 'utf8');

async function proxy(url, options) {
  try {
    const response = await fetch(url, options);
    return { status: response.status, body: await response.text() };
  } catch (error) {
    return { status: 503, body: JSON.stringify({ error: `Upstream unavailable: ${error.message}` }) };
  }
}

http.createServer(async (req, res) => {
  if (req.url === '/favicon.ico') { res.writeHead(204); return res.end(); }
  if (req.method === 'GET' && req.url === '/') {
    res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' });
    return res.end(page);
  }
  if (req.url === '/api/orders' && req.method === 'GET') {
    const p = await proxy(`${process.env.PROJECTION_URL}/orders`);
    res.writeHead(p.status, { 'content-type': 'application/json' });
    return res.end(p.body);
  }
  if (req.url === '/api/orders' && req.method === 'POST') {
    const p = await proxy(`${process.env.ORDER_API_URL}/orders`, {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(await readJson(req))
    });
    res.writeHead(p.status, { 'content-type': 'application/json' });
    return res.end(p.body);
  }
  if (req.url === '/api/market' && req.method === 'GET') {
    return json(res, 200, { asOf: new Date().toISOString(), instruments: [
      { symbol:'SAP', name:'SAP SE', bid:191.84, ask:191.92, change:1.24, currency:'EUR', venue:'XETRA' },
      { symbol:'SIE', name:'Siemens AG', bid:176.30, ask:176.42, change:-0.38, currency:'EUR', venue:'XETRA' },
      { symbol:'ADS', name:'adidas AG', bid:218.10, ask:218.35, change:0.71, currency:'EUR', venue:'XETRA' },
      { symbol:'AIR', name:'Airbus SE', bid:139.62, ask:139.74, change:2.08, currency:'EUR', venue:'XETRA' }
    ] });
  }
  return json(res, 404, { error: 'not found' });
}).listen(process.env.PORT || 8083, () => console.log('order UI ready'));
