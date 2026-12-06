// Author: kevingeorge
package rest

import "net/http"

func (h *handler) opsConsole(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(consoleHTML))
}

const consoleHTML = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>payments-platform-core — Ops Console</title>
<style>
  :root { --bg:#0b1120; --card:#111827; --border:#1f2937; --text:#e5e7eb; --muted:#9ca3af; --accent:#38bdf8; --ok:#22c55e; --warn:#f59e0b; --bad:#ef4444; }
  body { margin:0; font-family: ui-sans-serif, system-ui, -apple-system, sans-serif; background:var(--bg); color:var(--text); }
  header { padding:18px 28px; border-bottom:1px solid var(--border); display:flex; justify-content:space-between; align-items:center; }
  header h1 { margin:0; font-size:18px; letter-spacing:.3px; }
  header span { color:var(--muted); font-size:13px; }
  main { max-width:1200px; margin:24px auto; padding:0 20px; display:grid; grid-template-columns:repeat(auto-fit,minmax(350px,1fr)); gap:18px; }
  .card { background:var(--card); border:1px solid var(--border); border-radius:10px; padding:16px; }
  .card h2 { margin:0 0 10px; font-size:15px; color:var(--accent); display:flex; justify-content:space-between; align-items:center; }
  button { background:var(--accent); color:#04121d; border:0; border-radius:6px; padding:6px 12px; font-weight:600; cursor:pointer; font-size:12px; }
  button.secondary { background:#1f2937; color:var(--text); }
  input { background:#0b1120; border:1px solid var(--border); color:var(--text); padding:6px 8px; border-radius:6px; font-size:12px; width:100%; box-sizing:border-box; margin-bottom:6px; }
  pre { background:#060a14; border:1px solid var(--border); border-radius:6px; padding:10px; font-size:11px; overflow:auto; max-height:220px; margin:8px 0 0; }
  .row { display:grid; grid-template-columns:1fr 1fr; gap:8px; }
  .pill { display:inline-block; padding:2px 8px; border-radius:999px; font-size:11px; font-weight:600; }
  .ok { background:rgba(34,197,94,.15); color:var(--ok); }
  .bad { background:rgba(239,68,68,.15); color:var(--bad); }
</style>
</head>
<body>
<header>
  <h1>payments-platform-core <span style="color:var(--accent)">Ops Console</span></h1>
  <span>Ledger · Fraud · Inventory · Order Saga · DLQ · Reconciliation</span>
</header>
<main>
  <section class="card">
    <h2>Ledger Reconciliation <button onclick="runReconcile()">Run Now</button></h2>
    <pre id="reconcile-out">Loading...</pre>
  </section>

  <section class="card">
    <h2>Dead-Letter Queue (DLQ) <button class="secondary" onclick="loadDLQ()">Refresh</button></h2>
    <div id="dlq-list"></div>
    <pre id="dlq-out">Loading...</pre>
  </section>

  <section class="card">
    <h2>Fraud Pre-Check <button onclick="evalFraud()">Evaluate</button></h2>
    <div class="row">
      <input id="f-from" placeholder="from_account_id" value="alice" />
      <input id="f-to" placeholder="to_account_id" value="merchant" />
    </div>
    <div class="row">
      <input id="f-amt" type="number" placeholder="amount (cents)" value="95000" />
      <input id="f-cat" placeholder="category (e.g. gift_cards)" value="gift_cards" />
    </div>
    <pre id="fraud-out">Click Evaluate to score...</pre>
  </section>

  <section class="card">
    <h2>Order Saga Checkout <button onclick="placeOrder()">Place Order</button></h2>
    <div class="row">
      <input id="o-cust" placeholder="customer_account_id" value="alice" />
      <input id="o-merch" placeholder="merchant_account_id" value="merchant" />
    </div>
    <div class="row">
      <input id="o-sku" placeholder="sku" value="SKU-1" />
      <input id="o-amt" type="number" placeholder="amount (cents)" value="2500" />
    </div>
    <pre id="order-out">Click Place Order to run saga...</pre>
  </section>

  <section class="card">
    <h2>Recent Notifications <button class="secondary" onclick="loadNotifications()">Refresh</button></h2>
    <pre id="notif-out">Loading...</pre>
  </section>

  <section class="card">
    <h2>Event Schema Registry (v1) <button class="secondary" onclick="loadSchemas()">Refresh</button></h2>
    <pre id="schema-out">Loading...</pre>
  </section>

  <section class="card">
    <h2>Fraud Review Queue <button class="secondary" onclick="loadReviews()">Refresh</button></h2>
    <div id="rev-list"></div>
    <pre id="rev-out">Loading...</pre>
  </section>

  <section class="card">
    <h2>FX Rates &amp; Disputes <button class="secondary" onclick="loadFXDisputes()">Refresh</button></h2>
    <pre id="fx-out">Loading...</pre>
  </section>
</main>
<script>
async function j(url, opts){ const r = await fetch(url, opts); return r.json(); }
async function loadReconcile(){ document.getElementById('reconcile-out').textContent = JSON.stringify(await j('/v1/reconcile/runs'), null, 2); }
async function runReconcile(){ document.getElementById('reconcile-out').textContent = JSON.stringify(await j('/v1/reconcile/run', {method:'POST'}), null, 2); }
async function loadDLQ(){
  const d = await j('/v1/dlq');
  document.getElementById('dlq-out').textContent = JSON.stringify(d, null, 2);
  const el = document.getElementById('dlq-list');
  el.innerHTML = (d.dlq_events||[]).filter(x=>x.status==='pending').map(x=>
    '<div style="margin:6px 0">'+x.event_type+' ('+x.id.slice(0,8)+') <button onclick="replay(\''+x.id+'\')">Replay</button></div>'
  ).join('');
}
async function replay(id){ await j('/v1/dlq/'+id+'/replay', {method:'POST'}); loadDLQ(); }
async function evalFraud(){
  const res = await j('/v1/fraud/evaluate', {method:'POST', body:JSON.stringify({
    idempotency_key:'ui-'+Date.now(),
    from_account_id:document.getElementById('f-from').value,
    to_account_id:document.getElementById('f-to').value,
    amount:Number(document.getElementById('f-amt').value),
    metadata:{category:document.getElementById('f-cat').value}
  })});
  document.getElementById('fraud-out').textContent = JSON.stringify(res, null, 2);
}
async function placeOrder(){
  const res = await j('/v1/orders', {method:'POST', body:JSON.stringify({
    idempotency_key:'ui-ord-'+Date.now(),
    customer_account_id:document.getElementById('o-cust').value,
    merchant_account_id:document.getElementById('o-merch').value,
    sku:document.getElementById('o-sku').value,
    quantity:1,
    amount:Number(document.getElementById('o-amt').value),
    currency:'USD'
  })});
  document.getElementById('order-out').textContent = JSON.stringify(res, null, 2);
}
async function loadNotifications(){ document.getElementById('notif-out').textContent = JSON.stringify(await j('/v1/notifications'), null, 2); }
async function loadSchemas(){ document.getElementById('schema-out').textContent = JSON.stringify(await j('/v1/schemas'), null, 2); }
async function loadReviews(){
  const d = await j('/v1/fraud/reviews');
  document.getElementById('rev-out').textContent = JSON.stringify(d, null, 2);
  document.getElementById('rev-list').innerHTML = (d.reviews||[]).filter(x=>x.review_status==='pending').map(x=>
    '<div style="margin:6px 0">'+x.from_account_id+' ('+x.score+') <button onclick="rev(\''+x.id+'\',\'approve\')">Approve</button> <button class="secondary" onclick="rev(\''+x.id+'\',\'reject\')">Reject</button></div>'
  ).join('');
}
async function rev(id, action){ await j('/v1/fraud/reviews/'+id+'/'+action, {method:'POST', body:'{}'}); loadReviews(); }
async function loadFXDisputes(){
  const [fx, disp] = await Promise.all([j('/v1/fx/rates'), j('/v1/disputes')]);
  document.getElementById('fx-out').textContent = JSON.stringify({rates:fx.rates, disputes:disp.disputes}, null, 2);
}
loadReconcile(); loadDLQ(); loadNotifications(); loadSchemas(); loadReviews(); loadFXDisputes();
</script>
</body>
</html>`
