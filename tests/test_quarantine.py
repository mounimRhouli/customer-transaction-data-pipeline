import json
import tempfile
import unittest
from pathlib import Path

from spark.quarantine import QuarantineWriter
from spark.validation import ValidationError, validate_csv


class QuarantineTests(unittest.TestCase):
    def test_invalid_rows_are_saved_and_batch_still_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'input.csv'
            path.write_text('transaction_id,customer_id,transaction_date,category,amount\nT1,C1,2025-01-01,Books,-1\nT2,C2,2025-01-01,Home,12\n')
            with QuarantineWriter(directory, 'run-1') as writer:
                with self.assertRaises(ValidationError):
                    validate_csv(path, writer.write)
            rows = [json.loads(line) for line in (Path(directory) / 'run-1.jsonl').read_text().splitlines()]
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]['line'], 2)
            self.assertEqual(rows[0]['reasons'], ['invalid_amount'])
            self.assertEqual(rows[0]['fields'][0], 'T1')

    def test_valid_input_does_not_create_a_quarantine_file(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'input.csv'
            path.write_text('transaction_id,customer_id,transaction_date,category,amount\nT1,C1,2025-01-01,Books,1\n')
            with QuarantineWriter(directory, 'run-2') as writer:
                validate_csv(path, writer.write)
            self.assertFalse((Path(directory) / 'run-2.jsonl').exists())

    def test_quarantine_write_failure_stops_processing(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'input.csv'
            path.write_text('transaction_id,customer_id,transaction_date,category,amount\nT1,C1,2025-01-01,Books,-1\n')
            def cannot_write(*_):
                raise OSError('quarantine unavailable')
            with self.assertRaisesRegex(OSError, 'quarantine unavailable'):
                validate_csv(path, cannot_write)

    def test_malformed_csv_reports_parser_error(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'input.csv'
            path.write_text('transaction_id,customer_id,transaction_date,category,amount\nT1,C1,2025-01-01,"unclosed')
            with self.assertRaises(ValidationError) as failure:
                validate_csv(path)
            self.assertIn('malformed_csv', failure.exception.report['errors'])
