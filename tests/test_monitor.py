import unittest
from datetime import datetime, timedelta, timezone
from spark.monitor import assess_runs


class MonitorTests(unittest.TestCase):
    def test_success_failed_and_stale_runs(self):
        now = datetime.now(timezone.utc)
        success = {'run_id': 'ok', 'status': 'success', 'started_at': now}
        self.assertTrue(assess_runs([success], now, 60)['healthy'])
        self.assertFalse(assess_runs([], now, 60)['healthy'])
        self.assertFalse(assess_runs([{**success, 'status': 'failed'}], now, 60)['healthy'])
        stale = {'run_id': 'stale', 'status': 'running', 'started_at': now - timedelta(hours=2)}
        result = assess_runs([success, stale], now, 60)
        self.assertFalse(result['healthy'])
        self.assertEqual(result['stale_run_ids'], ['stale'])


if __name__ == '__main__':
    unittest.main()
