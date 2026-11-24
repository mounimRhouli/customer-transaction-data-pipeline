"""Small read-only dashboard for a local transaction snapshot."""
import html
import os
import sys
from pathlib import Path
from http.server import BaseHTTPRequestHandler, HTTPServer

import psycopg2
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'spark'))
from settings import database_password


def status_label(status, stale_count):
    if status == 'failed' and stale_count:
        return 'Latest run failed; stale run detected'
    if stale_count:
        return 'Attention: stale run detected'
    return {'success': 'Latest run succeeded', 'failed': 'Latest run failed',
            'running': 'Latest run is running'}.get(status, 'No runs yet')


def trend_svg(daily):
    if not daily:
        return '<p>No daily data loaded yet.</p>'
    values = [float(row[2]) for row in reversed(daily)]
    maximum = max(values) or 1
    points = ' '.join(f'{20 + i * 560 / max(len(values)-1, 1):.1f},{150 - value * 120 / maximum:.1f}' for i, value in enumerate(values))
    return f'<svg viewBox="0 0 600 170" role="img" aria-label="Daily transaction amount over the latest available days"><line x1="20" y1="150" x2="580" y2="150" stroke="#dce4ef"/><polyline fill="none" stroke="#4079d1" stroke-width="3" points="{points}"/></svg>'


def render():
    with psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'],
                          user=os.environ['PIPELINE_DB_USER'], password=database_password()) as conn:
        with conn.cursor() as cur:
            cur.execute('SELECT COUNT(*), COALESCE(SUM(amount),0), COUNT(DISTINCT customer_id) FROM transactions')
            count, total, customers = cur.fetchone()
            cur.execute('SELECT category, transaction_count, total_amount FROM category_metrics ORDER BY total_amount DESC')
            categories = cur.fetchall()
            cur.execute('SELECT transaction_date, transaction_count, total_amount, unique_customers FROM daily_metrics ORDER BY transaction_date DESC LIMIT 30')
            daily = cur.fetchall()
            cur.execute('SELECT status, started_at, completed_at, input_count, published_count, quality_report, error_message, load_mode FROM pipeline_runs ORDER BY started_at DESC, run_id DESC LIMIT 1')
            latest = cur.fetchone()
            threshold = max(1, int(os.environ.get('PIPELINE_STALE_MINUTES', '60')))
            cur.execute("SELECT COUNT(*) FROM pipeline_runs WHERE status='running' AND started_at < now() - (%s * interval '1 minute')", (threshold,))
            stale_count = cur.fetchone()[0]
    max_total = max((row[2] for row in categories), default=1) or 1
    bars = ''.join(f'<div class="bar-row"><span>{html.escape(str(category))}</span><div class="track"><div class="fill" style="width:{float(amount/max_total)*100:.1f}%"></div></div><strong>{amount:,.2f}</strong></div>' for category, _, amount in categories)
    rows = ''.join(f'<tr><td>{day}</td><td>{n}</td><td>{amount:,.2f}</td><td>{unique}</td></tr>' for day, n, amount, unique in daily[:10])
    status = status_label(latest[0] if latest else None, stale_count)
    report = latest[5] if latest and latest[5] else {}
    error = html.escape(str(latest[6] or '')) if latest else ''
    detail = (f"Mode: {html.escape(str(latest[7]))} · Input rows: {latest[3] if latest[3] is not None else '—'} · Published rows: {latest[4] if latest[4] is not None else '—'} · Invalid rows: {report.get('invalid_rows', '—')}" if latest else 'Run the pipeline to see quality results.')
    refreshed = html.escape(str(latest[2] or latest[1])) if latest else 'No runs yet'
    return f'''<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Transaction analytics</title><style>
    *{{box-sizing:border-box}} body{{margin:0;background:#f3f5f8;color:#14243b;font:15px system-ui,sans-serif}} main{{max-width:1100px;margin:auto;padding:42px 24px}} h1{{margin:5px 0;font-size:32px}} .muted{{color:#63748a}} .eyebrow{{color:#3064b2;text-transform:uppercase;letter-spacing:.12em;font-size:12px;font-weight:700}} .cards{{display:grid;grid-template-columns:repeat(3,1fr);gap:16px;margin:30px 0}} .card,section{{background:white;border-radius:12px;padding:22px;box-shadow:0 2px 12px #14243b0d}} .card b{{display:block;font-size:27px;margin-top:8px}} section{{margin:18px 0}} h2{{font-size:18px;margin:0 0 20px}} .bar-row{{display:grid;grid-template-columns:110px 1fr 110px;gap:12px;align-items:center;margin:14px 0}} .track{{background:#e9eef7;border-radius:6px;height:13px}} .fill{{background:#4079d1;border-radius:6px;height:13px}} .bar-row strong{{text-align:right}} svg{{width:100%;height:170px}} .warning{{color:#a23332}} table{{border-collapse:collapse;width:100%}} td,th{{padding:10px;text-align:left;border-bottom:1px solid #edf0f4}} th{{color:#63748a;font-size:12px}} @media(max-width:600px){{.cards{{grid-template-columns:1fr}} .bar-row{{grid-template-columns:80px 1fr 80px}}}}
    </style></head><body><main><p class="eyebrow">Customer transaction pipeline</p><h1>Transaction analytics</h1><p class="muted">Latest run · {refreshed}</p><section><h2>{html.escape(status)}</h2><p>{detail}</p><p class="warning">{error}</p></section><div class="cards"><div class="card"><span class="muted">Transactions</span><b>{count:,}</b></div><div class="card"><span class="muted">Total amount</span><b>{total:,.2f}</b></div><div class="card"><span class="muted">Customers</span><b>{customers:,}</b></div></div><section><h2>Daily amount trend</h2><p class="muted">Latest 30 days with transactions, oldest to newest</p>{trend_svg(daily)}</section><section><h2>Amount by category</h2>{bars or '<p>No data loaded yet.</p>'}</section><section><h2>Recent transaction days</h2><table><thead><tr><th>Date</th><th>Transactions</th><th>Amount</th><th>Customers</th></tr></thead><tbody>{rows}</tbody></table></section></main></body></html>'''


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path not in ('/', '/health'):
            self.send_error(404)
            return
        try:
            body = ('ok' if self.path == '/health' else render()).encode('utf-8')
        except Exception:
            self.send_error(503, 'Analytics database unavailable or not initialized')
            return
        self.send_response(200)
        self.send_header('Content-Type', 'text/html; charset=utf-8')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)


if __name__ == '__main__':
    HTTPServer(('0.0.0.0', 8501), Handler).serve_forever()
