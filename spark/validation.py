"""Validate the CSV contract and summarize all data quality violations."""
import csv
import json
import re
from datetime import date
from decimal import Decimal, InvalidOperation

HEADER = ['transaction_id', 'customer_id', 'transaction_date', 'category', 'amount']
INCREMENTAL_HEADER = HEADER + ['version', 'operation']
AMOUNT = re.compile(r'^\d{1,16}(?:\.\d{1,2})?$')
MAX_EXAMPLES = 5


class ValidationError(ValueError):
    def __init__(self, report):
        self.report = report
        super().__init__(json.dumps(report, sort_keys=True))


def validate_csv(path, reject_callback=None, mode='snapshot'):
    if mode not in ('snapshot', 'incremental'):
        raise ValueError('Invalid load mode')
    expected_header = INCREMENTAL_HEADER if mode == 'incremental' else HEADER
    report = {'input_rows': 0, 'valid_rows': 0, 'invalid_rows': 0, 'errors': {}, 'examples': {}}
    seen = set()

    def error(name, line=None):
        report['errors'][name] = report['errors'].get(name, 0) + 1
        if line is not None:
            examples = report['examples'].setdefault(name, [])
            if len(examples) < MAX_EXAMPLES:
                examples.append(line)

    with open(path, encoding='utf-8-sig', newline='') as source:
        reader = csv.reader(source, strict=True)
        try:
            header = next(reader, None)
            if header is None:
                error('empty_input')
            elif header != expected_header:
                error('invalid_header', 1)
            else:
                while True:
                    start_line = reader.line_num + 1
                    try:
                        row = next(reader)
                    except StopIteration:
                        break
                    report['input_rows'] += 1
                    problems = []
                    if len(row) != len(expected_header):
                        problems.append('wrong_field_count')
                    else:
                        values = [item.strip() for item in row]
                        transaction_id, customer_id, transaction_date, category, amount = values[:5]
                        operation = values[6].upper() if mode == 'incremental' else 'UPSERT'
                        if mode == 'incremental':
                            version = values[5]
                            if not re.fullmatch(r'[0-9]{1,19}', version) or int(version) < 1 or int(version) > 9223372036854775807:
                                problems.append('invalid_version')
                            if operation not in ('UPSERT', 'DELETE'):
                                problems.append('invalid_operation')
                            if operation == 'DELETE' and any((customer_id, transaction_date, category, amount)):
                                problems.append('delete_payload_not_empty')
                        if not transaction_id:
                            problems.append('missing_transaction_id')
                        elif transaction_id in seen:
                            problems.append('duplicate_transaction_id')
                        else:
                            seen.add(transaction_id)
                        if operation != 'DELETE' and not customer_id:
                            problems.append('missing_customer_id')
                        if operation != 'DELETE' and not category:
                            problems.append('missing_category')
                        if operation != 'DELETE':
                            try:
                                if not re.fullmatch(r'\d{4}-\d{2}-\d{2}', transaction_date):
                                    raise ValueError
                                date.fromisoformat(transaction_date)
                            except ValueError:
                                problems.append('invalid_date')
                            try:
                                if not AMOUNT.fullmatch(amount) or Decimal(amount) < 0:
                                    raise InvalidOperation
                            except InvalidOperation:
                                problems.append('invalid_amount')
                    for problem in problems:
                        error(problem, start_line)
                    if problems and reject_callback:
                        reject_callback(start_line, row, problems)
                    report['invalid_rows' if problems else 'valid_rows'] += 1
                if not report['input_rows']:
                    error('empty_input')
        except csv.Error:
            error('malformed_csv', max(1, reader.line_num))
    if report['errors']:
        raise ValidationError(report)
    return report
