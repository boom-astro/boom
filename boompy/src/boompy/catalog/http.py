"""Shared HTTP fetching for catalogs published as plain files.

Two things every archive needs and none of them provide the same way: reading
an Apache-style directory index, and getting a large file down over a link that
will drop partway.
"""

from __future__ import annotations

import re
import sys
import time
from pathlib import Path, PurePosixPath

import requests

#: How BOOM identifies itself to the archives.
#:
#: Not cosmetic: at least one archive (quasars.org) answers 406 Not Acceptable
#: to the default `python-requests/x.y` agent, so a download that is otherwise
#: perfectly valid fails. Naming the project and linking it is also the polite
#: thing to do -- an archive operator who sees this traffic can tell what it is
#: and who to contact.
USER_AGENT = "boom/0.1 (+https://github.com/boom-astro/boom)"

#: One session for the process, so the agent and connection pooling apply
#: everywhere rather than having to be remembered at each call site.
_session: requests.Session | None = None


def session() -> requests.Session:
    global _session
    if _session is None:
        _session = requests.Session()
        _session.headers["User-Agent"] = USER_AGENT
    return _session


#: Read in 1 MiB blocks -- these files are hundreds of megabytes each, and the
#: default 1 KiB makes the syscall overhead visible.
BLOCK_SIZE = 1024 * 1024

DEFAULT_ATTEMPTS = 5

#: Ask before pulling a gigabyte, and let a hung archive fail rather than stall
#: an ingest for the rest of the day. Generous on read because these servers can
#: take a while to start a large transfer.
CONNECT_TIMEOUT = 30
READ_TIMEOUT = 300


def log(message: str) -> None:
    """Progress goes to stderr; stdout carries the JSON result only."""
    print(message, file=sys.stderr, flush=True)


def stays_inside(href: str) -> bool:
    """Whether `href` names something at or below the listing it came from.

    These names become chunk ids, and a catalog module joins a chunk id onto
    the directory it was told to write into. The listing is scraped from the
    archive's own HTML over plain HTTP for some catalogs, so an entry like
    `../../../etc/cron.d/x.csv.gz` is not hypothetical -- and it matches any
    pattern written with `.*`, because `.` matches a slash. Refused here rather
    than relying on every module's pattern being careful, which is the kind of
    thing that is right until someone adds the thirteenth catalog.
    """
    if href.startswith(("/", "~")) or "://" in href or "\\" in href:
        return False
    return ".." not in PurePosixPath(href).parts


def list_index(url: str, pattern: str) -> list[str]:
    """Filenames in an Apache-style directory index matching `pattern`.

    Returned sorted so chunk ordering is stable between runs -- the ingest
    records progress by chunk id, and a shuffled listing would still be correct
    but would make a resumed run's logs impossible to follow.
    """
    response = session().get(url, timeout=(CONNECT_TIMEOUT, READ_TIMEOUT))
    response.raise_for_status()
    matcher = re.compile(pattern)
    names = {
        href
        for href in re.findall(r'href="([^"]+)"', response.text)
        if matcher.fullmatch(href) and stays_inside(href)
    }
    return sorted(names)


def content_length(url: str) -> int | None:
    """The size the archive advertises for `url`, if it advertises one."""
    try:
        response = session().head(
            url, allow_redirects=True, timeout=(CONNECT_TIMEOUT, READ_TIMEOUT)
        )
        response.raise_for_status()
    except requests.RequestException as e:
        log(f"HEAD {url} failed ({e}); downloading without a size check")
        return None
    size = response.headers.get("content-length")
    return int(size) if size else None


def download(
    url: str,
    dest: Path,
    expected_size: int | None = None,
    attempts: int = DEFAULT_ATTEMPTS,
    byte_range: tuple[int, int] | None = None,
) -> Path:
    """Download `url` to `dest`, resuming and retrying.

    Downloads into a `.part` file and renames on success, so an interrupted
    transfer is never mistaken for a complete file by the next run. Retries with
    a `Range` header where the server supports it, since re-fetching a gigabyte
    because the connection dropped at 90% is the common failure here.

    `byte_range` is an inclusive `(first, last)` slice of `url`, for a catalog
    published as one file too large to fetch whole.
    """
    partial = dest.with_suffix(dest.suffix + ".part")
    last_error: Exception | None = None
    first, last = byte_range if byte_range else (0, None)
    if byte_range and expected_size is None:
        expected_size = last - first + 1

    for attempt in range(attempts):
        try:
            downloaded = partial.stat().st_size if partial.exists() else 0
            if expected_size is not None and downloaded > expected_size:
                partial.unlink()
                downloaded = 0
            # Complete but not renamed, as when killed in between: asking for
            # the rest would be an empty range, which servers refuse.
            if downloaded and downloaded == expected_size:
                partial.replace(dest)
                return dest
            headers = {}
            if byte_range:
                headers["Range"] = f"bytes={first + downloaded}-{last}"
            elif downloaded:
                headers["Range"] = f"bytes={downloaded}-"
            with session().get(
                url,
                stream=True,
                allow_redirects=True,
                headers=headers,
                timeout=(CONNECT_TIMEOUT, READ_TIMEOUT),
            ) as response:
                # A server that ignores Range answers 200 with the whole file,
                # so appending to what we have would corrupt it. Start over.
                if (
                    downloaded
                    and response.status_code != requests.codes.partial_content
                ):
                    log(f"{url}: server ignored Range, restarting the download")
                    downloaded = 0
                response.raise_for_status()
                # Ignoring the range here means sending the whole file, and a
                # Content-Range starting elsewhere would splice in wrong bytes.
                served = response.headers.get("content-range", "no range")
                if byte_range and not served.startswith(
                    f"bytes {first + downloaded}-"
                ):
                    raise OSError(
                        f"asked for bytes {first + downloaded}-{last}, "
                        f"got {response.status_code} with {served}"
                    )

                with open(partial, "ab" if downloaded else "wb") as f:
                    f.writelines(response.iter_content(chunk_size=BLOCK_SIZE))

            size = partial.stat().st_size
            if expected_size is not None and size != expected_size:
                raise OSError(f"got {size} bytes, expected {expected_size}")
            partial.replace(dest)
            return dest
        except (requests.RequestException, OSError) as e:
            last_error = e
            if attempt == attempts - 1:
                break
            delay = 2**attempt
            log(
                f"{url}: attempt {attempt + 1} failed ({e}); retrying in {delay}s"
            )
            time.sleep(delay)

    partial.unlink(missing_ok=True)
    raise RuntimeError(
        f"failed to download {url} after {attempts} attempts: {last_error}"
    )
