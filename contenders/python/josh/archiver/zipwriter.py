"""Streaming ZIP64 writer. Method=Stored only. ZIP64 records written unconditionally
so local (small) and production (15 GB) exercise the identical code path."""
import struct

# Fixed DOS timestamp: 1980-01-01 00:00:00 (year-offset=0 (=> 1980), month=1, day=1).
_DOS_TIME = 0
_DOS_DATE = (1 << 5) | 1  # 0x0021
_VERSION = 45  # 4.5 => ZIP64 support

_SIG_LOCAL = 0x04034B50
_SIG_CENTRAL = 0x02014B50
_SIG_Z64_EOCD = 0x06064B50
_SIG_Z64_LOC = 0x07064B50
_SIG_EOCD = 0x06054B50


def local_file_header(name: bytes, crc: int, size: int) -> bytes:
    # Sizes are inline (every object is < 4 GB), so the local header needs no ZIP64 extra.
    return struct.pack(
        "<IHHHHHIIIHH",
        _SIG_LOCAL, _VERSION, 0x0800, 0, _DOS_TIME, _DOS_DATE,  # bit 11 = filename is UTF-8
        crc & 0xFFFFFFFF, size, size, len(name), 0,
    ) + name


def central_dir_header(name: bytes, crc: int, size: int, offset: int) -> bytes:
    # Offset can exceed 4 GB at full scale, so it always goes in a ZIP64 extra field
    # (the base offset field is set to the 0xFFFFFFFF sentinel). Unconditional ZIP64.
    z64_extra = struct.pack("<HHQ", 0x0001, 8, offset)
    return struct.pack(
        "<IHHHHHHIIIHHHHHII",
        _SIG_CENTRAL, _VERSION, _VERSION, 0x0800, 0, _DOS_TIME, _DOS_DATE,  # bit 11 = filename is UTF-8
        crc & 0xFFFFFFFF, size, size, len(name), len(z64_extra),
        0, 0, 0, 0, 0xFFFFFFFF,
    ) + name + z64_extra


def zip64_eocd(count: int, cd_size: int, cd_offset: int) -> bytes:
    return struct.pack(
        "<IQHHIIQQQQ",
        _SIG_Z64_EOCD, 44, _VERSION, _VERSION, 0, 0,
        count, count, cd_size, cd_offset,
    )


def zip64_eocd_locator(z64_eocd_offset: int) -> bytes:
    return struct.pack("<IIQI", _SIG_Z64_LOC, 0, z64_eocd_offset, 1)


def eocd(count: int) -> bytes:
    n = min(count, 0xFFFF)
    return struct.pack("<IHHHHIIH", _SIG_EOCD, 0, 0, n, n, 0xFFFFFFFF, 0xFFFFFFFF, 0)


class Zip64Assembler:
    """Appends entries to a single linear stream in completion order and finalizes
    with ZIP64 records. `sink` must implement write(bytes) and tell() -> int."""

    def __init__(self, sink):
        self._sink = sink
        self._central = []  # list[bytes]
        self._count = 0

    @property
    def total_bytes(self) -> int:
        return self._sink.tell()

    def add_entry(self, name: str, crc: int, data: bytes) -> None:
        """Build header + write data. Used directly in tests."""
        name_b = name.encode("utf-8")
        offset = self._sink.tell()
        self._sink.write(local_file_header(name_b, crc, len(data)))
        self._sink.write(data)
        self._record(name_b, crc, len(data), offset)

    def add_prebuilt(self, name: str, crc: int, size: int, payload: bytes) -> None:
        """Write a worker-prebuilt [local header + data] blob; record central entry.
        This is the hot path used by the pipeline (header built off the assembler).

        Precondition: `size`, `crc`, and `name` MUST match the values baked into the
        local header inside `payload`. A mismatch makes the local and central-directory
        records disagree and silently corrupts that entry. The caller (archive.py)
        builds payload and these args together from the same source, upholding this.
        """
        offset = self._sink.tell()
        self._sink.write(payload)
        self._record(name.encode("utf-8"), crc, size, offset)

    def add_segments(self, name: str, crc: int, size: int, header, body) -> None:
        """Hot path for the slab pool: write the local `header` then the `body`
        (a memoryview over a recycled slab, or bytes) as two segments -- no fresh
        per-object payload concat. The combined bytes are identical to add_prebuilt
        with payload == header + body, so the produced archive is byte-for-byte the
        same. Same precondition as add_prebuilt: size/crc/name must match `header`."""
        offset = self._sink.tell()
        self._sink.write(header)
        self._sink.write(body)
        self._record(name.encode("utf-8"), crc, size, offset)

    def _record(self, name_b: bytes, crc: int, size: int, offset: int) -> None:
        self._central.append(central_dir_header(name_b, crc, size, offset))
        self._count += 1

    def finish(self) -> None:
        cd_offset = self._sink.tell()
        for h in self._central:
            self._sink.write(h)
        cd_size = self._sink.tell() - cd_offset
        z64_offset = self._sink.tell()
        self._sink.write(zip64_eocd(self._count, cd_size, cd_offset))
        self._sink.write(zip64_eocd_locator(z64_offset))
        self._sink.write(eocd(self._count))
