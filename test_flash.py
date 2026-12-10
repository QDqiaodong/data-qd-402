from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import tempfile
import unittest

from demo import main, payload
from flash import Flash, WornOut


class FlashTests(unittest.TestCase):
    def test_real_transaction_interruption(self):
        main()

    def test_identical_write_spends_no_wear(self):
        with tempfile.TemporaryDirectory() as tmp:
            area = Flash(Path(tmp) / 'area', physical=2, endurance=2)
            with area.batch() as writer:
                writer.write(1, payload(1))
                writer.write(1, payload(1))
                writer.write(1, payload(2))
            self.assertEqual(area.layout(), ((0, 2, 1), (1, 0, None)))

    def test_concurrent_writers_cannot_share_last_spare(self):
        with tempfile.TemporaryDirectory() as tmp:
            area = Flash(Path(tmp) / 'area', physical=2, endurance=1)
            with area.batch() as writer:
                writer.write(1, payload(7))
            def write(index):
                try:
                    with area.batch() as writer:
                        writer.write(index, payload(index))
                    return index
                except WornOut:
                    return None
            with ThreadPoolExecutor(max_workers=2) as pool:
                result = list(pool.map(write, (2, 3)))
            self.assertEqual(result.count(None), 1)
            self.assertEqual(area.read(1), payload(7))
            self.assertEqual(area.layout()[1][2], next(index for index in result if index is not None))
