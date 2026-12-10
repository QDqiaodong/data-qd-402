import os
from pathlib import Path
import subprocess
import sys
import tempfile

from flash import Flash, PAGE_SIZE, WornOut


def payload(value):
    return bytes([value]) * PAGE_SIZE


def interrupt(path):
    child = subprocess.run([sys.executable, '-B', __file__, 'exit', str(path)], timeout=6)
    assert child.returncode == 74


def main():
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / 'flash.sqlite'
        store = Flash(path, physical=2, endurance=1)
        with store.batch() as writer:
            assert writer.write(7, payload(1)) == 0
        interrupt(path)
        store = Flash(path)
        assert store.layout() == ((0, 1, 7), (1, 0, None)) and store.read(7) == payload(1)
        with store.batch() as writer:
            assert writer.write(7, payload(2)) == 1
        try:
            with store.batch() as writer:
                writer.write(7, payload(3))
        except WornOut:
            assert store.read(7) == payload(2)
        else:
            raise AssertionError('exhausted media accepted write')
        assert store.layout() == ((0, 1, None), (1, 1, 7))
        print('Exit 74 recovered page 0; committed remap to page 1; exhausted write preserved content')


if __name__ == '__main__':
    if len(sys.argv) == 3 and sys.argv[1] == 'exit':
        with Flash(sys.argv[2]).batch() as writer:
            assert writer.write(7, payload(2)) == 1
            os._exit(74)
    else:
        main()
