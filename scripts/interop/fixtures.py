"""Private, trackerless fixtures and independent per-file SHA-256 verification."""

from dataclasses import dataclass
import hashlib
import os
from pathlib import Path
import stat

MIB = 1024 * 1024
PIECE_SIZE = 256 * 1024
LAYOUTS = {
    "single": {"single.bin": MIB},
    "multi": {
        "multi/01-prefix.bin": 17,
        "multi/nested/02-middle.bin": MIB + 3,
        "multi/nested/03-payload.bin": 63 * MIB + 103,
    },
}


@dataclass(frozen=True)
class Payload:
    size: int
    sha256: str


@dataclass(frozen=True)
class Fixture:
    seed_dir: Path
    files: dict[str, Payload]

    @property
    def size(self):
        return sum(payload.size for payload in self.files.values())

    def verify(self, directory, check_deadline=None):
        """Check the file layout before verifying sizes and SHA-256 hashes."""
        actual = {}
        directories = [directory]
        while directories:
            for path in directories.pop().iterdir():
                if check_deadline:
                    check_deadline()
                entry = path.lstat()
                if stat.S_ISDIR(entry.st_mode):
                    directories.append(path)
                else:
                    actual[path.relative_to(directory).as_posix()] = entry

        errors = [f"{relative}: missing file" for relative in sorted(self.files.keys() - actual.keys())]
        errors.extend(
            f"{relative}: unexpected file" for relative in sorted(actual.keys() - self.files.keys())
        )
        errors.extend(
            f"{relative}: expected a regular file"
            for relative in self.files
            if relative in actual and not stat.S_ISREG(actual[relative].st_mode)
        )
        if errors:
            raise ValueError("; ".join(errors))

        for relative, expected in self.files.items():
            path = directory / relative
            try:
                size = actual[relative].st_size
                if size != expected.size:
                    errors.append(f"{relative}: got {size} bytes, expected {expected.size}")
                    continue
                digest = hashlib.sha256()
                with path.open("rb") as stream:
                    for data in iter(lambda: stream.read(MIB), b""):
                        if check_deadline:
                            check_deadline()
                        digest.update(data)
                if digest.hexdigest() != expected.sha256:
                    errors.append(f"{relative}: SHA-256 mismatch")
            except OSError as error:
                errors.append(f"{relative}: {error.strerror}")
        if errors:
            raise ValueError("; ".join(errors))

    def write_torrent(self, lt, target, hybrid):
        storage = lt.file_storage()
        for relative, payload in self.files.items():
            storage.add_file(relative, payload.size)
        flags = 0 if hybrid else lt.create_torrent.v1_only
        builder = lt.create_torrent(storage, PIECE_SIZE, flags)
        builder.set_priv(True)
        lt.set_piece_hashes(builder, str(self.seed_dir))
        encoded = lt.bencode(builder.generate())
        validate_metadata(lt, encoded, hybrid)
        target.write_bytes(encoded)


def validate_metadata(lt, encoded, hybrid=None, *, allow_v2_only=False):
    metadata = lt.bdecode(encoded)
    info = metadata[b"info"]
    discovery = (b"announce", b"announce-list", b"nodes", b"url-list", b"httpseeds")
    if any(key in container for container in (metadata, info) for key in discovery):
        raise ValueError("interop metainfo must have no trackers, DHT nodes or web seeds")
    if info.get(b"private") != 1:
        raise ValueError("interop metainfo must be private")
    if not info.get(b"pieces") and not (allow_v2_only and info.get(b"meta version") == 2):
        raise ValueError("interop metainfo is missing piece hashes for the requested format")
    torrent = lt.torrent_info(encoded)
    if hybrid is not None and torrent.info_hashes().has_v2() != hybrid:
        raise ValueError("generated metainfo does not have the requested hash versions")
    return torrent


def make_fixture(directory, layout):
    return make_fixture_files(directory, LAYOUTS[layout])


def make_fixture_files(directory, sizes, check_stop=None):
    """Write a trusted layout of relative paths and sizes using bounded random chunks."""
    seed_dir = directory / "seed"
    files = {}
    for relative, size in sizes.items():
        path = seed_dir / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        digest = hashlib.sha256()
        remaining = size
        with path.open("xb") as stream:
            while remaining:
                if check_stop:
                    check_stop()
                data = os.urandom(min(remaining, MIB))
                stream.write(data)
                digest.update(data)
                remaining -= len(data)
        files[relative] = Payload(size, digest.hexdigest())
    (directory / "SHA256SUMS").write_text(
        "".join(f"{payload.sha256}  {path}\n" for path, payload in files.items()),
        encoding="utf-8",
    )
    return Fixture(seed_dir, files)
