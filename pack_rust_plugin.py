import json
import os
import struct
import zipfile

PROJ = os.path.dirname(os.path.abspath(__file__))
MANIFEST_PATH = os.path.join(PROJ, "plugin.json")
DIST = os.path.join(PROJ, "dist")
os.makedirs(DIST, exist_ok=True)

TARGETS = {
    "armv7": ("armv7-unknown-linux-musleabihf", (1, 40)),
    "arm64": ("aarch64-unknown-linux-musl", (2, 183)),
}


def check_elf(data: bytes, expected: tuple[int, int]):
    assert len(data) >= 20 and data[:4] == b"\x7fELF" and data[5] == 1, "Not a valid little-endian ELF"
    cls = data[4]
    mach = struct.unpack("<H", data[18:20])[0]
    assert (cls, mach) == expected, f"ELF mismatch: got {(cls, mach)}, expected {expected}"


base_manifest = json.loads(open(MANIFEST_PATH, encoding="utf-8").read())
bin_name = base_manifest["main"]

for arch, (triple, elf_sig) in TARGETS.items():
    bin_path = os.path.join(PROJ, "target", triple, "release", bin_name)
    if not os.path.isfile(bin_path):
        print(f"Skipping {arch}: {bin_path} not built yet")
        continue
    raw = open(bin_path, "rb").read()
    check_elf(raw, elf_sig)

    m = dict(base_manifest)
    m["arch"] = arch
    m_bytes = (json.dumps(m, ensure_ascii=False, indent=2) + "\n").encode("utf-8")

    out_zip = os.path.join(DIST, f"jarvis-plugin-{arch}.zip")
    with zipfile.ZipFile(out_zip, "w", zipfile.ZIP_DEFLATED, compresslevel=9) as zf:
        zf.writestr("plugin.json", m_bytes)
        zi = zipfile.ZipInfo(bin_name)
        zi.external_attr = 0o100755 << 16
        zf.writestr(zi, raw, compress_type=zipfile.ZIP_DEFLATED)

    print(
        f"OK {arch}: binary={len(raw)/1024/1024:.2f} MB | zip={os.path.getsize(out_zip)/1024/1024:.2f} MB -> {out_zip}"
    )
