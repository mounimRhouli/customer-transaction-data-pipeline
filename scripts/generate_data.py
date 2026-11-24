"""Generate reproducible synthetic transaction snapshots (no personal data)."""
import argparse
import csv
import random
from datetime import date, timedelta
from pathlib import Path


def generate(path, count=1200, seed=42):
    rng = random.Random(seed)
    categories = ['Books', 'Home', 'Electronics', 'Clothing', 'Sports']
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('w', encoding='utf-8', newline='') as output:
        writer = csv.writer(output, lineterminator='\n')
        writer.writerow(['transaction_id', 'customer_id', 'transaction_date', 'category', 'amount'])
        for index in range(1, count + 1):
            cents = rng.randrange(500, 30001)
            writer.writerow([f'T{index:06}', f'C{rng.randrange(1, 151):04}',
                             (date(2025, 1, 1) + timedelta(days=rng.randrange(365))).isoformat(),
                             rng.choice(categories), f'{cents // 100}.{cents % 100:02}'])


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', default='data/transactions.csv')
    parser.add_argument('--count', type=int, default=1200)
    parser.add_argument('--seed', type=int, default=42)
    args = parser.parse_args()
    if args.count < 1:
        parser.error('--count must be positive')
    generate(args.output, args.count, args.seed)
