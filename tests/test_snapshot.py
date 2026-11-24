import hashlib
import tempfile
import unittest
from pathlib import Path
from spark.snapshot import input_snapshot


class SnapshotTests(unittest.TestCase):
    def test_copy_survives_source_change_and_is_removed_after_use(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / 'source.csv'
            source.write_bytes(b'original')
            with input_snapshot(source) as (snapshot, checksum):
                source.write_bytes(b'changed')
                self.assertEqual(Path(snapshot).read_bytes(), b'original')
                self.assertEqual(checksum, hashlib.sha256(b'original').hexdigest())
            self.assertFalse(Path(snapshot).exists())


if __name__ == '__main__':
    unittest.main()
