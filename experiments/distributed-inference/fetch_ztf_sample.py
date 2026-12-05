"""Stream a bounded sample from the public ZTF alert archive."""

import argparse
import shutil
import tarfile
import urllib.request
from datetime import datetime
from pathlib import Path


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("date")
    parser.add_argument("directory", type=Path)
    parser.add_argument("--packets", type=int, default=512)
    args = parser.parse_args()
    date = datetime.strptime(args.date, "%Y%m%d").strftime("%Y%m%d")
    if args.packets < 1:
        parser.error("packet count must be positive")
    args.directory.mkdir()
    archive_url = f"https://ztf.uw.edu/alerts/public/ztf_public_{date}.tar.gz"
    count = 0
    with (
        urllib.request.urlopen(archive_url, timeout=45) as stream,
        tarfile.open(fileobj=stream, mode="r|gz") as archive,
    ):
        for member in archive:
            name = Path(member.name).name
            if not member.isfile() or not name.endswith(".avro"):
                continue
            if not 1 <= member.size <= 5_000_000:
                raise ValueError(f"Unexpected ZTF packet size for {name}")
            with (
                archive.extractfile(member) as source,
                (args.directory / name).open("xb") as output,
            ):
                shutil.copyfileobj(source, output)
            count += 1
            if count == args.packets:
                break
    if not count:
        raise SystemExit("No public ZTF alerts received")
    print(f"Downloaded {count} public ZTF packets from {date}")


if __name__ == "__main__":
    main()
