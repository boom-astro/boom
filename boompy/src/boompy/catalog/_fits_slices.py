"""One large published FITS table, fetched a slice of rows at a time.

For a catalog published as a single binary table too large to keep on disk. The
header comes from one small range request and each chunk's rows from another,
wrapped in a FITS header of its own, so peak disk is one slice rather than the
whole file.
"""

from __future__ import annotations

from pathlib import Path

from astropy.io import fits

from .base import Chunk, ensure_dir
from .http import CONNECT_TIMEOUT, READ_TIMEOUT, download, log, session


def _header_at(
    buffer: bytes, offset: int, label: str
) -> tuple[fits.Header, int]:
    """The header starting at `offset`, and the offset just past it."""
    for card in range(offset, len(buffer), 80):
        if buffer[card : card + 8] == b"END     ":
            end = card + 80
            return (
                fits.Header.fromstring(buffer[offset:end].decode("ascii")),
                -(-end // 2880) * 2880,
            )
    raise RuntimeError(f"{label}: no header end in {len(buffer)} bytes")


def table_header(
    buffer: bytes, columns: list[str], label: str
) -> tuple[fits.Header, int]:
    """The binary table's header, and the byte offset its rows start at."""
    primary, offset = _header_at(buffer, 0, label)
    data = abs(primary["BITPIX"]) // 8 if primary["NAXIS"] else 0
    for axis in range(1, primary["NAXIS"] + 1):
        data *= primary[f"NAXIS{axis}"]
    header, start = _header_at(buffer, offset + -(-data // 2880) * 2880, label)

    if header.get("XTENSION") != "BINTABLE":
        raise RuntimeError(f"{label}: the second HDU is not a binary table")
    # Each slice reuses this header with only NAXIS2 changed.
    if header.get("PCOUNT") != 0:
        raise RuntimeError(f"{label}: a table with a heap cannot be sliced")
    published = {header[f"TTYPE{i}"] for i in range(1, header["TFIELDS"] + 1)}
    missing = [c for c in columns if c not in published]
    if missing:
        raise RuntimeError(f"{label} is missing expected columns {missing}")
    return header, start


def fetch_header_bytes(url: str, size: int, label: str) -> bytes:
    """The first `size` bytes of `url`, which must hold both headers."""
    with session().get(
        url,
        headers={"Range": f"bytes=0-{size - 1}"},
        stream=True,
        timeout=(CONNECT_TIMEOUT, READ_TIMEOUT),
    ) as response:
        response.raise_for_status()
        # A server ignoring the range would send the whole file.
        served = response.headers.get("content-range", "no range")
        if response.status_code != 206 or not served.startswith("bytes 0-"):
            raise RuntimeError(
                f"{label}: asked for the header bytes, got "
                f"{response.status_code} with {served}"
            )
        buffer = b""
        for block in response.iter_content(chunk_size=size):
            buffer += block
            if len(buffer) >= size:
                break
    return buffer[:size]


def row_chunks(rows: int, per_chunk: int) -> list[Chunk]:
    """Fixed slices of `per_chunk` rows, named by their first row."""
    return [
        Chunk(
            id=f"rows-{start:09d}",
            label=f"rows {start} to {min(start + per_chunk, rows) - 1}",
        )
        for start in range(0, rows, per_chunk)
    ]


def slice_to_fits(
    header: fits.Header, rows_path: Path, out_path: Path, label: str
) -> Path:
    """Wrap raw table rows in a FITS file whose header counts only them."""
    width = header["NAXIS1"]
    size = rows_path.stat().st_size
    if size % width:
        raise RuntimeError(f"{label}: {size} bytes is not whole rows")
    header = header.copy()
    header["NAXIS2"] = size // width

    with open(out_path, "wb") as out:
        out.write(fits.PrimaryHDU().header.tostring().encode("ascii"))
        out.write(header.tostring().encode("ascii"))
        with open(rows_path, "rb") as rows:
            while block := rows.read(1024 * 1024):
                out.write(block)
        out.write(b"\0" * (-size % 2880))
    return out_path


def fetch_rows(
    url: str,
    header: fits.Header,
    data_start: int,
    chunk_id: str,
    per_chunk: int,
    dest: Path,
    label: str,
) -> tuple[Path, int]:
    """Download the rows of `chunk_id` as a FITS file, and the first row's index."""
    start = int(chunk_id.removeprefix("rows-"))
    width, total = header["NAXIS1"], header["NAXIS2"]
    count = min(per_chunk, total - start)
    if start < 0 or count <= 0:
        raise RuntimeError(f"{label} has no {chunk_id}; it has {total} rows")

    dest = ensure_dir(dest)
    rows_path = dest / f"{chunk_id}.rows"
    fits_path = dest / f"{chunk_id}.fits"

    first = data_start + start * width
    log(f"{label}: downloading rows {start} to {start + count - 1}")
    download(url, rows_path, byte_range=(first, first + count * width - 1))
    slice_to_fits(header, rows_path, fits_path, label)
    rows_path.unlink(missing_ok=True)
    return fits_path, start
