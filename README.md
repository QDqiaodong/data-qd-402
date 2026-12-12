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

## Concurrent edits

`Flash.begin_edit()` opens a process-local edit; several edits may be open on
one image at once. An edit exposes `read(logical, offset, length)`,
`write(logical, offset, data)`, `commit()` and `abort()` over the usual logical
pages and 32-byte page length. Offsets are zero-based and lengths positive;
writes must be non-empty `bytes`, ranges may not cross a page, and an edit may
touch at most 64 distinct logical pages. Invalid parameters raise `ValueError`.
Only pages readable when the edit opened can be edited; a missing or unservable
page keeps the `read` error it had then.

Opening an edit freezes the confirmed image: the first read of any page, even
after another batch has confirmed, returns the bytes in the confirmed view the
edit started from, overlaid with this edit's own staged writes (a later
overlapping write wins). Staged writes are invisible to ordinary `read` and
`layout`. `commit()` merges independent changes: bytes outside the edit's own
writes keep their latest confirmed values, so edits that touch different bytes
of one page both survive. Every byte the edit read or wrote participates in the
conflict check; if a confirmed batch changed any of them since the edit opened,
even if a later batch restored the old value, `commit()` raises `EditConflict`.
Only real confirmed byte changes count, so a same-batch revert, an identical
write, a rollback or a pure carrier swap does not conflict. A touched page that
became unservable also conflicts.

Confirmation checks the conflict first, then whether an older still-open batch
has tentatively written any logical page this edit would change (`EditBusy`;
that batch still finishes by its original page numbers), then capacity
(`WornOut`). The ordinary allocation rules apply at confirmation time: a
reserved spare is used for a pending page, otherwise the carrier when it still
has endurance budget, otherwise the least-worn writable spare, and each actually
changed logical page is charged one wear unit exactly once. `EditConflict`,
`EditBusy` and `WornOut` leave no bytes, mapping or wear behind. A successful
`commit()` returns `None` and takes effect at a single instant. Either outcome of
`commit()` closes the edit; `abort()` may be called repeatedly, and any read,
write or commit afterwards raises `RuntimeError`. A process killed before
commit leaves the image untouched, and an interrupted confirmation leaves either
the whole edit or the prior state. `begin_edit()` raises `NotImplementedError`
in block mode; images created before edits existed keep working unchanged.

## Page move between two images

Two `Flash` images (source and target) exchange a group of 1–64 distinct mapped logical pages through an opaque bytes transport supplied by the caller:

- `Flash.image_id()` returns a persisted 32-hex-char identifier that survives reopen and is unique per image.
- `Flash.move_pages(request_id, target_id, logicals, exchange)` initiates or resumes a one-way handoff. `request_id` is a caller-chosen globally unique 32-char lowercase hex id; reusing it with a different target or page set raises `ValueError`, and a finished id replays its original result. `exchange(bytes)` delivers a protocol frame to the target's `Flash.accept_move(message)` and returns its byte answer; it may raise `ConnectionError`, and frames/replies may be late or duplicated.
- `Flash.accept_move(message)` is the target endpoint's frame processor.
- `Flash.cancel_move(request_id, exchange=None)` withdraws an initiated handoff (or queries its state with `exchange=None`).

Semantics:

- If a live batch has already changed a group page at the source, `move_pages` returns `"busy"` without sending; the same id retries after the batch confirms or rolls back, and the old batch still commits by its original page numbers.
- The source arms durable `MovePending` markers for the group before sending the offer, so a lost receipt, killed call or reopen never lets the source serve the group again; reads and change writes then raise `MovePending` until the same id resumes.
- The target validates the group (`ValueError` if it already maps one of the logicals), then allocates distinct writable live pages using the same least-wear-then-id order as ordinary writes, excluding pages occupied by open batches and retirement pages/reserved spares. Insufficient capacity raises `WornOut` with no state, layout or wear change; a new id may be used afterwards.
- Target acceptance is one atomic transaction: the whole group's last confirmed bytes are written, each actual carrier is charged exactly one wear unit, and the request is recorded as accepted. Duplicate offers replay the verdict without reapplying bytes, so post-takeover target rewrites survive retries.
- A cancel reaching a target that has not accepted plants a durable cancellation tombstone; the source releases its markers and returns `"cancelled"`, and any offer delivered afterwards (however late) cannot make the target take the group. A cancel after target acceptance settles the handoff and returns `"moved"`.
- On the success receipt (or recovery with the original id), the source records `Moved` for the logicals, releases their original carriers while keeping the accumulated wear, and thereafter `read`/`Writer.write` raise `Moved`. If an original carrier was pending retirement, its permanent retirement is honoured and its unused reserved spare returns to the free pool.

`test_move_acceptance_mirror.py` reproduces the full mandated scenario (busy batch, target capacity squeeze with retirement plus an open batch, a withheld first message with sub-two-second unrelated commits, cancel then late delivery, and the accepted-but-receipt-lost kill/recover beat); `test_move_process_mirror.py` exercises the kill-and-resume path across a process pipe.

## Experimental block-erase media

`Flash(path, physical=…, endurance=…, medium=…)` opens the same image against an
experimental device instead of the emulated per-page store. `medium.block_size`
is 2–64; physical slots are grouped into consecutive equal blocks from 0 and the
slot count must be a multiple of the block size (the geometry bounds above still
apply). `medium.read(slot)` returns 32 bytes or `None` for an erased slot,
`medium.program(slot, data)` accepts only an erased slot, and
`medium.erase(block)` blanks a whole block and increments
`medium.erase_count(block)`; both erase effects persist together. Erasing may
raise `ConnectionError` before or after it takes effect, and the device keeps
serving reads and programmes of other blocks meanwhile. Reopen with
`Flash(path, medium=…)` and the same medium.

Block mode keeps `image_id`, `read`, `layout`, `batch` and `Writer.write`, and
adds `Writer.discard(logical)`. Within a batch the batch's own last result
decides value identity; every differing change write returns a programmable slot
number, programs it once on confirmation and charges one wear unit. Discarding
an unmapped page is a no-op. A discarded slot cannot be programmed again until
its whole block is erased, and erasing never resets wear. A rolled-back batch
publishes no content and programs nothing. Ordinary allocation reuses erased
slots in least-wear-then-id order within the wear limit and raises `WornOut`
when none is available. Existing page-mode images reopen unchanged and with
their old behaviour; the two modes are not interchangeable. Retirement and page
move entry points raise `NotImplementedError` in block mode; `discard` and
`reclaim` raise it in page mode.

`Flash.reclaim(block, cycle)` performs the block's `cycle`-th erase (integers,
counting from 1). Replaying a completed round, including the first success,
returns `"reclaimed"`; a skipped round or a block with nothing to reclaim raises
`ValueError`. One reclaim runs per image at a time: a block occupied by an open
batch, or a call still holding the round, raises `ReclaimBusy`. With in-use
pages, opening the round needs enough erased writable slots outside the block
for all of them plus one more, otherwise `WornOut` is raised and the medium is
untouched. While the round runs, change writes and discards of its logical pages
raise `ReclaimBusy`, and reads still return the last confirmed bytes. If an
erase answer is lost while the original call is unresolved, ordinary writes
never allocate that block's slots. Reopening after a lost answer resumes the
same round without repeating an erase that already happened; once finished,
every `layout` carrier holds its logical page's bytes on the device and the
blanked slots become allocatable again.

`test_block_mode.py` reproduces the two-block, four-slot acceptance scenario in
both erase-boundary orders, including sub-two-second unrelated commits from
another process while the erase hangs, resume/retry replays, and the final
five-slot fill and `WornOut`.

```sh
python3 -B -m unittest -v
python3 -B demo.py
```
