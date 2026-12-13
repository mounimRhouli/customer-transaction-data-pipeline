import unittest
from datetime import datetime, timedelta, timezone
from http.server import HTTPServer
from threading import Thread
from unittest.mock import MagicMock, patch
from urllib.error import HTTPError
from urllib.request import urlopen
from dashboard.app import Handler, analytics_tables, compare_runs, history_rows, quality_details, render, status_label, trend_svg


class DashboardTests(unittest.TestCase):
    def test_failure_and_stale_status(self):
        self.assertEqual(status_label('failed', 0), 'Latest run failed')
        self.assertEqual(status_label('failed', 1), 'Latest run failed; stale run detected')
        self.assertEqual(status_label('success', 1), 'Attention: stale run detected')
        self.assertEqual(status_label(None, 0), 'No runs yet')

    def test_trend_empty_and_data(self):
        self.assertIn('No daily data', trend_svg([]))
        self.assertIn('<polyline', trend_svg([('2025-01-01', 1, 20, 1)]))

    def test_comparison_handles_missing_zero_and_large_changes(self):
        self.assertIn('Two successful runs', compare_runs([(10, None)]))
        self.assertIn('Large change', compare_runs([(10, 10), (0, 0)]))
        self.assertIn('+2', compare_runs([(12, 120), (10, 100)]))
        self.assertNotIn('Large change', compare_runs([(12, 120), (10, 100)]))

    def test_analytics_escape_customer_names_and_handle_zero_total(self):
        page = analytics_tables([('2025-01-01', 1, 0)], [('<customer>', 1, 0)], [('Books', 1, 0)], 0)
        self.assertIn('&lt;customer&gt;', page)
        self.assertIn('0.0%', page)
        self.assertIn('Monthly transaction trends', page)

    def test_quality_details_support_old_reports_and_escape_values(self):
        self.assertIn('No quality report', quality_details(None))
        self.assertIn('not recorded', quality_details({'errors': {'bad': 2}}))
        self.assertIn('&lt;script&gt;', quality_details({'errors': {'<script>': 1}, 'examples': {'<script>': [2]}}))

    def test_history_handles_failed_running_and_empty_runs(self):
        started = datetime(2025, 1, 1, tzinfo=timezone.utc)
        report = {'errors': {'invalid_amount': 1}, 'examples': {'invalid_amount': [2]}}
        runs = [('<id>', 'failed', 'snapshot', started, started + timedelta(seconds=2), 1, None, 'abc', report, '<bad>'),
                ('other', 'running', 'incremental', started, None, None, None, None, None, None)]
        page = history_rows(runs)
        for expected in ('2.0 s', '&lt;id&gt;', '&lt;bad&gt;', 'invalid_amount', 'example lines: 2', 'running'):
            self.assertIn(expected, page)
        self.assertIn('No runs recorded', history_rows([]))

    def test_history_http_route_and_unknown_route(self):
        server = HTTPServer(('127.0.0.1', 0), Handler)
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            base = f'http://127.0.0.1:{server.server_port}'
            with patch('dashboard.app.render_history', return_value='history page'):
                with urlopen(base + '/runs', timeout=5) as response:
                    self.assertEqual(response.read(), b'history page')
            with self.assertRaises(HTTPError) as error:
                urlopen(base + '/missing', timeout=5)
            self.assertEqual(error.exception.code, 404)
        finally:
            server.shutdown()
            thread.join()
            server.server_close()

    def test_database_failure_returns_503_without_leaking_error(self):
        server = HTTPServer(('127.0.0.1', 0), Handler)
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with patch('dashboard.app.render_history', side_effect=RuntimeError('private-database-detail')):
                with self.assertRaises(HTTPError) as error:
                    urlopen(f'http://127.0.0.1:{server.server_port}/runs', timeout=5)
            self.assertEqual(error.exception.code, 503)
            self.assertNotIn(b'private-database-detail', error.exception.read())
        finally:
            server.shutdown()
            thread.join()
            server.server_close()

    def test_dashboard_uses_read_only_repeatable_read_transaction(self):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchone.side_effect = [(0, 0, 0), None, (0,)]
        cursor.fetchall.side_effect = [[], [], [], [], []]
        client = MagicMock()
        client.__enter__.return_value = connection
        env = {'PIPELINE_DB_HOST': 'db', 'PIPELINE_DB_NAME': 'analytics',
               'PIPELINE_DB_USER': 'reader', 'PIPELINE_DB_PASSWORD': 'test'}
        with patch.dict('os.environ', env, clear=True), patch('dashboard.app.psycopg2.connect', return_value=client):
            self.assertIn('Transaction analytics', render())
        connection.set_session.assert_called_once_with(isolation_level='REPEATABLE READ', readonly=True)
