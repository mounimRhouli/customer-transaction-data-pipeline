"""Make a private, checksummed copy that remains stable throughout a run."""
import hashlib
import tempfile
from contextlib import contextmanager
from pathlib import Path


@contextmanager
def input_snapshot(source):
    with tempfile.TemporaryDirectory(prefix='transaction-snapshot-') as directory:
        destination = Path(directory) / 'transactions.csv'
        digest = hashlib.sha256()
        with open(source, 'rb') as input_file, destination.open('wb') as output_file:
            while chunk := input_file.read(1024 * 1024):
                digest.update(chunk)
                output_file.write(chunk)
        yield str(destination), digest.hexdigest()
