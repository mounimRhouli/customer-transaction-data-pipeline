"""Write rejected records locally; callers must protect and retain them appropriately."""
import json
import os
from pathlib import Path


class QuarantineWriter:
    def __init__(self, directory, run_id):
        self.path = Path(directory) / f'{run_id}.jsonl'
        self.handle = None

    def __enter__(self):
        return self

    def write(self, line, fields, reasons):
        if self.handle is None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            descriptor = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            self.handle = os.fdopen(descriptor, 'w', encoding='utf-8')
        self.handle.write(json.dumps({'line': line, 'fields': fields, 'reasons': reasons}, ensure_ascii=False) + '\n')

    def __exit__(self, *args):
        if self.handle is not None:
            self.handle.close()
