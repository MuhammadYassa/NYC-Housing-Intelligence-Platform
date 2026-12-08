from pathlib import Path
from zipfile import ZipFile
from ..files import calculate_sha256 as calculate_sha256
from .errors import MissingGeodatabase


def verify_bronze_artifact(
    path: Path,
    expected_sha256: str,
) -> None:
    """Check that the stored source file exists and matches its expected checksum."""
    if not path.is_file():
        raise FileNotFoundError(f"Bronze artifact not found: {path}")

    actual_sha256 = calculate_sha256(path)

    # Hex letter casing does not change the checksum's value.
    if actual_sha256 != expected_sha256.upper():
        raise ValueError("SHA256 Hash do not match!")


def extract_mappluto(
    archive_path: Path,
    working_directory: Path,
) -> Path:
    """Extract into a NEW directory; never delete or reuse an existing workspace."""
    if not archive_path.is_file():
        raise FileNotFoundError("Archive File Not Found!")

    working_directory.mkdir(parents=True, exist_ok=False)
    destination = working_directory.resolve()

    with ZipFile(archive_path, "r") as archive:
        for entry in archive.infolist():
            target = (destination / entry.filename).resolve()
            if not target.is_relative_to(destination):
                raise ValueError("Archive member escapes the run workspace")
            if (entry.external_attr >> 16) & 0o170000 == 0o120000:
                raise ValueError("Archive symlinks are not supported")
        archive.extractall(working_directory)

    # A file geodatabase is a directory and may be nested inside the archive.
    gdb_list = [path for path in working_directory.rglob("*.gdb") if path.is_dir()]

    # Require one source geodatabase so the next stage has an unambiguous input.
    if len(gdb_list) < 1:
        raise MissingGeodatabase("GeoSpatial Database File Not Found!")
    elif len(gdb_list) > 1:
        raise ValueError("Multiple GeoSpatial Database Files Found")

    return gdb_list[0]
