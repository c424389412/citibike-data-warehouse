"""Safe extraction of trip CSVs from an officially downloaded monthly ZIP."""
from __future__ import annotations

# Allow direct execution of this layer entry point.
import sys as _sys
from pathlib import Path as _Path
_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))


import shutil
import zipfile
from pathlib import Path

REQUIRED = {
    "ride_id", "rideable_type", "started_at", "ended_at",
    "start_station_id", "end_station_id", "member_casual",
    "start_station_name", "end_station_name",
    "start_lat", "start_lng", "end_lat", "end_lng",
}


def extract_csv_members(
    zip_path: Path,
    output_dir: Path
) -> list[Path]:

    output_dir.mkdir(parents=True, exist_ok=True)

    paths: list[Path] = []

    with zipfile.ZipFile(zip_path) as archive:

        members = [
            x for x in archive.infolist()
            if not x.is_dir()
            and x.filename.lower().endswith(".csv")
        ]

        if not members:
            raise ValueError(f"No CSV files in {zip_path}")

        seen: set[str] = set()

        for member in members:

            filename = Path(
                member.filename.replace("\\", "/")
            ).name

            if filename in seen:
                raise ValueError(
                    f"Duplicate CSV filename within ZIP: {filename}"
                )

            seen.add(filename)

            destination = output_dir / filename

            with archive.open(member) as reader, \
                    destination.open("wb") as writer:

                shutil.copyfileobj(
                    reader,
                    writer,
                    length=1024 * 1024
                )

            paths.append(destination)

    return paths