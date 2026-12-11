# Durable flash page remapping

A lab storage emulator keeps logical pages, physical assignments and wear in SQLite WAL. Each changed write consumes one unit of wear. A mapped page at its endurance limit remains readable. Updating it requires a writable spare, selected by least wear and then physical ID. Retirement, remapping and the new data commit together. An unchanged write consumes no wear. `Flash.layout()` reports `(physical_id, writes, logical_id)` and `read()` returns exact page bytes. The model accounts for logical commits in an emulator and makes no claim about actual NAND behavior.

Batches are atomic and may outlive a single call: a writer process can suspend with a batch open while another process reopens the image, performs maintenance, and closes again. Open batches keep their tentative writes, occupied pages and wear in dedicated side tables that readers never see; a process that dies mid-batch leaves no mapping, content or wear behind.

## Page retirement

A maintainer retires suspected-bad physical pages in resumable steps:

- `Flash.start_retirement(ids)` registers one non-empty group of unique, currently mapped physical page ids. Each page immediately gets its own writable spare (never a page an open batch occupies); a group is the only one in flight per image, and replaying the same group just reports the state. Insufficient spares raise `WornOut` without changing state.
- `Flash.retire_one()` copies at most one unoccupied pending page's bytes onto its spare (one unit of wear on the target only) and permanently retires the source; pages occupied by an open batch are skipped.
- `Flash.retirement()`, `start_retirement()` and `retire_one()` all return `(pending, retired)`: ascending tuples of pages still awaiting retirement and pages permanently retired.

From registration on, a change write to a pending page's logical must land on that page's reserved spare, and confirming it completes the retirement. Ordinary writes never consume reserved spares and fail with `WornOut` when nothing else is writable. If a batch confirmation leaves a pending page without a confirmed mapping, the page retires directly and its unused reserve returns to the free pool. Pending pages, retired pages and copied bytes all survive an image reopen, and retired pages are never allocated again.

Python 3.11 with standard-library SQLite. The synthetic demo interrupts a separate writer during a remap, verifies the old bytes and wear on reopen, commits a replacement and rejects a write after spare exhaustion.

```sh
python3 -B -m unittest -v
python3 -B demo.py
```
