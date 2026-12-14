"""Small read-only dashboard for a local transaction snapshot."""
import html
import os
import sys
from pathlib import Path
from http.server import BaseHTTPRequestHandler, HTTPServer

import psycopg2
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'spark'))
from settings import database_password, database_ssl_options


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


def compare_runs(runs, threshold=50):
    if len(runs) < 2 or any(value is None for run in runs[:2] for value in run):
        return '<p>Two successful runs with recorded totals are needed for comparison.</p>'
    (current_count, current_total), (previous_count, previous_total) = runs[:2]
    count_delta = current_count - previous_count
    amount_delta = current_total - previous_total
    changes = []
    for current, previous in ((current_count, previous_count), (current_total, previous_total)):
        changes.append(abs(float((current - previous) / previous * 100)) if previous else (float('inf') if current else 0))
    warning = '<p class="warning">Large change detected; review the input and load mode.</p>' if max(changes) >= threshold else ''
    return f'<p>Transactions: {count_delta:+,}; total amount: {amount_delta:+,.2f} compared with the previous successful run.</p>{warning}'


def analytics_tables(monthly, top_customers, categories, total):
    months = ''.join(f'<tr><td>{html.escape(str(month))}</td><td>{count:,}</td><td>{amount:,.2f}</td></tr>' for month, count, amount in monthly)
    customers = ''.join(f'<tr><td>{html.escape(str(customer))}</td><td>{count:,}</td><td>{amount:,.2f}</td></tr>' for customer, count, amount in top_customers)
    shares = ''.join(f'<tr><td>{html.escape(str(category))}</td><td>{(float(amount / total) * 100 if total else 0):.1f}%</td></tr>' for category, _, amount in categories)
    return f'''<section><h2>Monthly transaction trends</h2><table><thead><tr><th>Month</th><th>Transactions</th><th>Amount</th></tr></thead><tbody>{months or '<tr><td colspan="3">No data.</td></tr>'}</tbody></table></section><section><h2>Top customers</h2><table><thead><tr><th>Customer</th><th>Transactions</th><th>Amount</th></tr></thead><tbody>{customers or '<tr><td colspan="3">No data.</td></tr>'}</tbody></table></section><section><h2>Category share of total amount</h2><table><thead><tr><th>Category</th><th>Share</th></tr></thead><tbody>{shares or '<tr><td colspan="2">No data.</td></tr>'}</tbody></table></section>'''


def quality_details(report):
    if not isinstance(report, dict):
        return '<p>No quality report available.</p>'
    errors = report.get('errors') or {}
    examples = report.get('examples') or {}
    if not isinstance(errors, dict) or not errors:
        return '<p>No validation errors reported.</p>'
    if not isinstance(examples, dict):
        examples = {}
    rows = []
    for name, count in sorted(errors.items()):
        lines = examples.get(name, [])
        lines = lines if isinstance(lines, list) else []
        line_text = ', '.join(html.escape(str(line)) for line in lines[:5]) or 'not recorded'
        rows.append(f'<li>{html.escape(str(name))}: {html.escape(str(count))}; example lines: {line_text}</li>')
    return '<ul>' + ''.join(rows) + '</ul>'


def history_rows(runs):
    result = []
    for run_id, status, mode, started, completed, input_count, published, checksum, report, error in runs:
        duration = f'{(completed - started).total_seconds():.1f} s' if completed and started else '—'
        esc = lambda value: html.escape(str(value if value is not None else '—'))
        details = quality_details(report)
        error_html = f'<p class="warning">{esc(error)}</p>' if error else ''
        result.append(f'<tr><td>{esc(started)}</td><td>{esc(status)}</td><td>{esc(mode)}</td><td>{esc(duration)}</td><td>{esc(input_count)}</td><td>{esc(published)}</td><td><details><summary>Details</summary><p>Run ID: {esc(run_id)}</p><p>SHA-256: <code>{esc(checksum)}</code></p>{details}{error_html}</details></td></tr>')
    return ''.join(result) or '<tr><td colspan="7">No runs recorded yet.</td></tr>'


def render_history():
    with psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'],
                          user=os.environ['PIPELINE_DB_USER'], password=database_password(), **database_ssl_options()) as conn:
        conn.set_session(isolation_level='REPEATABLE READ', readonly=True)
        with conn.cursor() as cur:
            cur.execute('SELECT run_id, status, load_mode, started_at, completed_at, input_count, published_count, input_sha256, quality_report, error_message FROM pipeline_runs ORDER BY started_at DESC, run_id DESC LIMIT 50')
            runs = cur.fetchall()
    return f'''<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Pipeline run history</title><style>
    *{{box-sizing:border-box}} body{{margin:0;background:#f3f5f8;color:#14243b;font:15px system-ui,sans-serif}} main{{max-width:1300px;margin:auto;padding:42px 24px}} a{{color:#3064b2}} .muted{{color:#63748a}} .table-wrap{{overflow-x:auto;background:white;border-radius:12px;padding:20px}} table{{border-collapse:collapse;width:100%;min-width:800px}} th,td{{padding:12px;text-align:left;border-bottom:1px solid #edf0f4;vertical-align:top}} th{{color:#63748a;font-size:12px}} details{{max-width:420px;overflow-wrap:anywhere}} summary{{cursor:pointer;color:#3064b2}} .warning{{color:#a23332}}
    </style></head><body><main><a href="/">← Dashboard</a><h1>Pipeline run history</h1><p class="muted">Latest 50 attempts, newest first. Times use the database time zone; duration is elapsed time.</p><div class="table-wrap"><table><thead><tr><th>Started</th><th>Status</th><th>Mode</th><th>Duration</th><th>Input rows</th><th>Published rows</th><th>Report</th></tr></thead><tbody>{history_rows(runs)}</tbody></table></div></main></body></html>'''


def render():
    with psycopg2.connect(host=os.environ['PIPELINE_DB_HOST'], dbname=os.environ['PIPELINE_DB_NAME'],
                          user=os.environ['PIPELINE_DB_USER'], password=database_password(), **database_ssl_options()) as conn:
        conn.set_session(isolation_level='REPEATABLE READ', readonly=True)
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
            cur.execute("SELECT published_count, published_total FROM pipeline_runs WHERE status='success' ORDER BY completed_at DESC, run_id DESC LIMIT 2")
            comparison = cur.fetchall()
            cur.execute("SELECT date_trunc('month', transaction_date)::date AS month, COUNT(*), SUM(amount) FROM transactions GROUP BY 1 ORDER BY 1 DESC LIMIT 12")
            monthly = cur.fetchall()
            cur.execute('SELECT customer_id, transaction_count, total_amount FROM customer_metrics ORDER BY total_amount DESC, customer_id LIMIT 10')
            top_customers = cur.fetchall()
    max_total = max((row[2] for row in categories), default=1) or 1
    bars = ''.join(f'<div class="bar-row"><span>{html.escape(str(category))}</span><div class="track"><div class="fill" style="width:{float(amount/max_total)*100:.1f}%"></div></div><strong>{amount:,.2f}</strong></div>' for category, _, amount in categories)
    rows = ''.join(f'<tr><td>{day}</td><td>{n}</td><td>{amount:,.2f}</td><td>{unique}</td></tr>' for day, n, amount, unique in daily[:10])
    status = status_label(latest[0] if latest else None, stale_count)
    report = latest[5] if latest else None
    error = html.escape(str(latest[6] or '')) if latest else ''
    detail = (f"Mode: {html.escape(str(latest[7]))} · Input rows: {latest[3] if latest[3] is not None else '—'} · Published rows: {latest[4] if latest[4] is not None else '—'} · Invalid rows: {(report or {}).get('invalid_rows', '—')}" if latest else 'Run the pipeline to see quality results.')
    refreshed = html.escape(str(latest[2] or latest[1])) if latest else 'No runs yet'
    return f'''<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Transaction analytics</title><style>
    *{{box-sizing:border-box}} body{{margin:0;background:#f3f5f8;color:#14243b;font:15px system-ui,sans-serif}} main{{max-width:1100px;margin:auto;padding:42px 24px}} h1{{margin:5px 0;font-size:32px}} .muted{{color:#63748a}} .eyebrow{{color:#3064b2;text-transform:uppercase;letter-spacing:.12em;font-size:12px;font-weight:700}} .cards{{display:grid;grid-template-columns:repeat(3,1fr);gap:16px;margin:30px 0}} .card,section{{background:white;border-radius:12px;padding:22px;box-shadow:0 2px 12px #14243b0d}} .card b{{display:block;font-size:27px;margin-top:8px}} section{{margin:18px 0}} h2{{font-size:18px;margin:0 0 20px}} .bar-row{{display:grid;grid-template-columns:110px 1fr 110px;gap:12px;align-items:center;margin:14px 0}} .track{{background:#e9eef7;border-radius:6px;height:13px}} .fill{{background:#4079d1;border-radius:6px;height:13px}} .bar-row strong{{text-align:right}} svg{{width:100%;height:170px}} .warning{{color:#a23332}} table{{border-collapse:collapse;width:100%}} td,th{{padding:10px;text-align:left;border-bottom:1px solid #edf0f4}} th{{color:#63748a;font-size:12px}} @media(max-width:600px){{.cards{{grid-template-columns:1fr}} .bar-row{{grid-template-columns:80px 1fr 80px}}}}
    </style></head><body><main><p class="eyebrow">Customer transaction pipeline</p><h1>Transaction analytics</h1><p class="muted">Latest run · {refreshed}</p><p><a href="/runs">View run history</a></p><section><h2>{html.escape(status)}</h2><p>{detail}</p>{quality_details(report) if latest else ''}<p class="warning">{error}</p></section><div class="cards"><div class="card"><span class="muted">Transactions</span><b>{count:,}</b></div><div class="card"><span class="muted">Total amount</span><b>{total:,.2f}</b></div><div class="card"><span class="muted">Customers</span><b>{customers:,}</b></div><div class="card"><span class="muted">Average transaction</span><b>{(total / count if count else 0):,.2f}</b></div></div><section><h2>Change between successful runs</h2>{compare_runs(comparison)}</section><section><h2>Daily amount trend</h2><p class="muted">Latest 30 days with transactions, oldest to newest</p>{trend_svg(daily)}</section><section><h2>Amount by category</h2>{bars or '<p>No data loaded yet.</p>'}</section>{analytics_tables(monthly, top_customers, categories, total)}<section><h2>Recent transaction days</h2><table><thead><tr><th>Date</th><th>Transactions</th><th>Amount</th><th>Customers</th></tr></thead><tbody>{rows}</tbody></table></section></main></body></html>'''


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path not in ('/', '/runs', '/health'):
            self.send_error(404)
            return
        try:
            body = ('ok' if self.path == '/health' else render_history() if self.path == '/runs' else render()).encode('utf-8')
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
