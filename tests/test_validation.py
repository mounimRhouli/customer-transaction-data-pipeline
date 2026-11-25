import tempfile
import unittest
from pathlib import Path

from spark.validation import ValidationError, validate_csv

HEADER = 'transaction_id,customer_id,transaction_date,category,amount\n'


class ValidationTests(unittest.TestCase):
    def validate(self, text, mode='snapshot'):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'input.csv'
            path.write_text(text, encoding='utf-8')
            return validate_csv(path, mode=mode)

    def test_valid_file(self):
        report = self.validate(HEADER + 'T1,C1,2025-01-01,Books,1.00\n')
        self.assertEqual((report['input_rows'], report['valid_rows']), (1, 1))

    def test_reports_multiple_row_errors(self):
        with self.assertRaises(ValidationError) as failure:
            self.validate(HEADER + 'T1,,2025-02-30,Books,-1\nT1,C1,2025-01-01,Books,1.234\n')
        report = failure.exception.report
        self.assertEqual(report['invalid_rows'], 2)
        self.assertEqual(report['errors']['invalid_amount'], 2)
        self.assertEqual(report['errors']['duplicate_transaction_id'], 1)
        self.assertEqual(report['errors']['invalid_date'], 1)
        self.assertEqual(report['examples']['invalid_amount'], [2, 3])
        self.assertEqual(report['examples']['duplicate_transaction_id'], [3])

    def test_reordered_header_rejected(self):
        with self.assertRaises(ValidationError) as failure:
            self.validate('customer_id,transaction_id,transaction_date,category,amount\nC1,T1,2025-01-01,Books,1\n')
        self.assertIn('invalid_header', failure.exception.report['errors'])
        self.assertNotIn('empty_input', failure.exception.report['errors'])

    def test_examples_are_bounded_and_do_not_include_values(self):
        rows = ''.join(f'T{i},private-customer,2025-01-01,Books,-1\n' for i in range(10))
        with self.assertRaises(ValidationError) as failure:
            self.validate(HEADER + rows)
        report = failure.exception.report
        self.assertEqual(report['errors']['invalid_amount'], 10)
        self.assertEqual(report['examples']['invalid_amount'], [2, 3, 4, 5, 6])
        self.assertNotIn('private-customer', str(report))

    def test_multiline_record_reports_its_starting_line(self):
        with self.assertRaises(ValidationError) as failure:
            self.validate(HEADER + 'T1,C1,2025-01-01,"Book\nCategory",-1\nT2,C2,2025-01-01,Books,-2\n')
        self.assertEqual(failure.exception.report['examples']['invalid_amount'], [2, 4])

    def test_versioned_incremental_contract(self):
        header = 'transaction_id,customer_id,transaction_date,category,amount,version,operation\n'
        self.assertEqual(self.validate(header + 'T1,,,,,3,DELETE\n', 'incremental')['valid_rows'], 1)
        with self.assertRaises(ValidationError) as failure:
            self.validate(header + 'T1,C1,,,,0,DELETE\n', 'incremental')
        self.assertIn('invalid_version', failure.exception.report['errors'])
        self.assertIn('delete_payload_not_empty', failure.exception.report['errors'])

    def test_malformed_record_and_empty_input(self):
        for text in (HEADER, HEADER + 'T1,C1,2025-01-01,Books\n'):
            with self.subTest(text=text), self.assertRaises(ValidationError):
                self.validate(text)


if __name__ == '__main__':
    unittest.main()
