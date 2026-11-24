"""Validate the CSV contract and summarize all data quality violations."""
import csv
import json
import re
from datetime import date
from decimal import Decimal, InvalidOperation

HEADER = ['transaction_id', 'customer_id', 'transaction_date', 'category', 'amount']
AMOUNT = re.compile(r'^\d{1,16}(?:\.\d{1,2})?$')


class ValidationError(ValueError):
    def __init__(self, report):
        self.report = report
        super().__init__(json.dumps(report, sort_keys=True))


def validate_csv(path):
    report = {'input_rows': 0, 'valid_rows': 0, 'invalid_rows': 0, 'errors': {}}
    seen = set()

    def error(name):
        report['errors'][name] = report['errors'].get(name, 0) + 1

    with open(path, encoding='utf-8-sig', newline='') as source:
        reader = csv.reader(source, strict=True)
        try:
            header = next(reader, None)
            if header != HEADER:
                error('invalid_header')
            else:
                for row in reader:
                    report['input_rows'] += 1
                    problems = []
                    if len(row) != len(HEADER):
                        problems.append('wrong_field_count')
                    else:
                        transaction_id, customer_id, transaction_date, category, amount = [item.strip() for item in row]
                        if not transaction_id:
                            problems.append('missing_transaction_id')
                        elif transaction_id in seen:
                            problems.append('duplicate_transaction_id')
                        else:
                            seen.add(transaction_id)
                        if not customer_id:
                            problems.append('missing_customer_id')
                        if not category:
                            problems.append('missing_category')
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
                        error(problem)
                    report['invalid_rows' if problems else 'valid_rows'] += 1
        except csv.Error:
            error('malformed_csv')
    if not report['input_rows']:
        error('empty_input')
    if report['errors']:
        raise ValidationError(report)
    return report
