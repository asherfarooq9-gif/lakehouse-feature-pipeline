"""Landing zone: download the source, split it into monthly batches, and choose which batches to load.

A batch is a folder with `sales.csv` and `manifest.json`. The manifest is written last, so a folder
without one is an unfinished delivery and is ignored. A delivered batch never changes.
"""

from __future__ import annotations

import csv
import datetime as dt
import hashlib
import io
import json
import logging
import re
import urllib.request
import zipfile
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

from python_calamine import CalamineWorkbook

from lakehouse.contract import load_contract

SOURCE_URL = "https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip"
SOURCE_SHA256 = "572e36277c2390fbfde10664750731e0a86f55e33470d91919085f0408e67bfb"
SOURCE_FILE = "online_retail_ii.zip"
DOWNLOAD_ATTEMPTS = 3

BATCH_ID = re.compile(r"^[0-9]{4}-[0-9]{2}-[a-z0-9]+(-[a-z0-9]+)*$")
MONTH = re.compile(r"^[0-9]{4}-[0-9]{2}$")
TIME = "%Y-%m-%d %H:%M:%S"

log = logging.getLogger(__name__)


class LandingError(RuntimeError):
    """The landing zone or the source is not in a state that can be loaded."""


@dataclass(frozen=True)
class Batch:
    batch_id: str
    path: Path
    rows: int
    sha256: str
    known_at: str  # when the batch arrived, so when its rows could first be used

    def verified_header(self) -> list[str]:
        """Check the file against its manifest and the contract, then return its header."""
        content = self.path.read_bytes()
        if hashlib.sha256(content).hexdigest() != self.sha256:
            raise LandingError(f"{self.batch_id}: the file does not match the sha256 in its manifest")
        header = next(csv.reader(io.StringIO(content.decode("utf-8"), newline="")), [])
        new = load_contract().check_header(header)
        if new:
            log.warning("batch %s has columns the contract does not know: %s", self.batch_id, new)
        return header


def download() -> bytes:
    for attempt in range(1, DOWNLOAD_ATTEMPTS + 1):
        try:
            with urllib.request.urlopen(SOURCE_URL, timeout=120) as response:
                return bytes(response.read())
        except OSError as error:
            log.warning("download attempt %d failed: %s", attempt, error)
    raise LandingError(f"could not download {SOURCE_URL} after {DOWNLOAD_ATTEMPTS} attempts")


def fetch(folder: Path) -> Path:
    """Download the UCI archive once and check that it is the exact file this project was built on."""
    target = folder / SOURCE_FILE
    if target.exists() and _sha256(target.read_bytes()) == SOURCE_SHA256:
        return target
    content = download()
    if _sha256(content) != SOURCE_SHA256:
        raise LandingError("the downloaded file has an unexpected sha256; the source may have changed")
    folder.mkdir(parents=True, exist_ok=True)
    target.write_bytes(content)
    return target


def land_source(archive: Path, landing: Path) -> None:
    """Split the workbook into batches. Sheet 1 and sheet 2 overlap in December 2010; both are kept."""
    if not archive.exists():
        raise LandingError(f"{archive} is missing; run `lakehouse fetch` first")
    done = landing / "landed-source.sha256"  # written last, so it means every batch is there
    version = _sha256(archive.read_bytes())
    if done.exists() and done.read_text(encoding="utf-8") == version:
        log.info("the workbook was landed before; nothing to do")
        return
    with zipfile.ZipFile(archive) as bundle:
        workbook = CalamineWorkbook.from_filelike(io.BytesIO(bundle.read(bundle.namelist()[0])))
    for number, name in enumerate(workbook.sheet_names, start=1):
        rows = iter(workbook.get_sheet_by_name(name).iter_rows())
        next(rows)  # the header
        land_rows(landing, f"s{number}", rows)
    done.write_text(version, encoding="utf-8")


def land_rows(landing: Path, source: str, rows: Iterable[Sequence[object]]) -> None:
    months: dict[str, list[list[str]]] = {}
    for number, row in enumerate(rows, start=2):  # row 1 of the sheet is the header
        when = row[4]
        if not isinstance(when, dt.datetime):
            raise LandingError(f"sheet {source}, row {number}: the invoice date is not a date")
        months.setdefault(f"{when:%Y-%m}", []).append([str(number), *(cell_text(cell) for cell in row)])
    for month, lines in sorted(months.items()):
        first = dt.datetime.strptime(month, "%Y-%m")
        arrival = (first + dt.timedelta(days=32)).replace(day=1)
        write_batch(landing, f"{month}-{source}", load_contract().required, lines, arrival.strftime(TIME))


def cell_text(cell: object) -> str:
    if cell is None:
        return ""
    if isinstance(cell, dt.datetime):
        return cell.strftime(TIME)
    if isinstance(cell, float):
        return str(int(cell)) if cell.is_integer() else format(Decimal(repr(cell)), "f")
    return str(cell)


def write_batch(
    landing: Path, batch_id: str, header: Sequence[str], lines: Iterable[Sequence[str]], known_at: str
) -> Batch:
    if not BATCH_ID.match(batch_id):
        raise LandingError(f"bad batch id: {batch_id!r}")
    buffer = io.StringIO(newline="")
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(header)
    count = 0
    for count, line in enumerate(lines, start=1):  # noqa: B007 - the last value is the row count
        writer.writerow(line)
    content = buffer.getvalue().encode("utf-8")
    batch = Batch(batch_id, landing / batch_id / "sales.csv", count, _sha256(content), known_at)
    manifest = batch.path.with_name("manifest.json")
    if manifest.exists():
        if _read_manifest(manifest) != batch:
            raise LandingError(f"{batch_id} was already delivered with different content")
        return batch
    batch.path.parent.mkdir(parents=True, exist_ok=True)
    batch.path.write_bytes(content)
    unfinished = manifest.with_suffix(".tmp")
    unfinished.write_text(json.dumps({"rows": count, "sha256": batch.sha256, "known_at": known_at}))
    unfinished.replace(manifest)
    return batch


def list_batches(landing: Path) -> list[Batch]:
    return [_read_manifest(path) for path in sorted(landing.glob("*/manifest.json"))]


def select(
    batches: Sequence[Batch],
    loaded: Mapping[str, str],
    first: str = "",
    last: str = "",
    replay: bool = False,
) -> list[Batch]:
    """New batches in the range of months, plus the already loaded ones when `replay` is set.

    `loaded` maps batch ids to the sha256 they had when they were loaded.
    """
    if any(month and not MONTH.match(month) for month in (first, last)) or (first and last and first > last):
        raise LandingError(f"bad month range: {first!r} to {last!r}; use YYYY-MM")
    for batch in batches:
        if loaded.get(batch.batch_id, batch.sha256) != batch.sha256:
            raise LandingError(f"{batch.batch_id} changed after it was loaded; send a new batch instead")
    return [
        batch
        for batch in batches
        if (replay or batch.batch_id not in loaded)
        and (not first or batch.batch_id[:7] >= first)
        and (not last or batch.batch_id[:7] <= last)
    ]


def _read_manifest(path: Path) -> Batch:
    batch_id = path.parent.name
    if not BATCH_ID.match(batch_id):
        raise LandingError(f"bad batch id: {batch_id!r}")
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        dt.datetime.strptime(raw["known_at"], TIME)
        return Batch(batch_id, path.with_name("sales.csv"), int(raw["rows"]), raw["sha256"], raw["known_at"])
    except (KeyError, TypeError, ValueError) as error:
        raise LandingError(f"{batch_id}: unreadable manifest: {error}") from error


def _sha256(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()
