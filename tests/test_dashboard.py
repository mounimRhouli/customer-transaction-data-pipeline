import unittest
from dashboard.app import status_label, trend_svg


class DashboardTests(unittest.TestCase):
    def test_failure_and_stale_status(self):
        self.assertEqual(status_label('failed', 0), 'Latest run failed')
        self.assertEqual(status_label('failed', 1), 'Latest run failed; stale run detected')
        self.assertEqual(status_label('success', 1), 'Attention: stale run detected')
        self.assertEqual(status_label(None, 0), 'No runs yet')

    def test_trend_empty_and_data(self):
        self.assertIn('No daily data', trend_svg([]))
        self.assertIn('<polyline', trend_svg([('2025-01-01', 1, 20, 1)]))
