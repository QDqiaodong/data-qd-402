# Durable flash page remapping

A lab storage emulator keeps logical pages, physical assignments and wear in SQLite WAL. Each changed write consumes one unit of wear. A mapped page at its endurance limit remains readable. Updating it requires a writable spare, selected by least wear and then physical ID. Retirement, remapping and the new data commit together. An unchanged write consumes no wear. `Flash.layout()` reports `(physical_id, writes, logical_id)` and `read()` returns exact page bytes. The model accounts for logical commits in an emulator and makes no claim about actual NAND behavior.

Python 3.11 with standard-library SQLite. The synthetic demo interrupts a separate writer during a remap, verifies the old bytes and wear on reopen, commits a replacement and rejects a write after spare exhaustion.

```sh
python3 -B -m unittest -v
python3 -B demo.py
```
