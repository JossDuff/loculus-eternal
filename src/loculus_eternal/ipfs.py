"""IPFS: per-blob objects, the snapshot directory, and pinning.

Every pinner must derive identical content identifiers from identical bytes, so the rules
are fixed by `spec/ipfs-profile.md` and encoded here:

- a **blob object** is the blob's 131,072 bytes as one raw block: CIDv1, codec raw (0x55),
  multihash sha2-256. Its CID is computed locally and Kubo's answer must agree;
- a **snapshot** is a UnixFS directory added with CIDv1, raw leaves, chunker size-262144,
  sha2-256, holding `manifest.json`, the container spec, and each organism's file compressed
  with zstd. Its CID is what the contract stores as the application pointer, whole, so a
  reader learns it from the chain and never from configuration.
"""

from __future__ import annotations

import base64
import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

import httpx

from loculus_eternal.format import varint
from loculus_eternal.format.chunks import BLOB_BYTES

CODEC_RAW = 0x55
CODEC_DAG_PB = 0x70
MULTIHASH_SHA2_256 = 0x12
SNAPSHOT_ADD_PARAMS = {
    "cid-version": "1",
    "raw-leaves": "true",
    "chunker": "size-262144",
    "hash": "sha2-256",
    "pin": "true",
    "wrap-with-directory": "false",
}
MANIFEST_NAME = "manifest.json"
SPEC_NAME = "container-spec.md"


class IpfsError(RuntimeError):
    pass


# --- CIDs -------------------------------------------------------------------------------------


def _b32(data: bytes) -> str:
    return base64.b32encode(data).decode("ascii").lower().rstrip("=")


def _unb32(text: str) -> bytes:
    padded = text.upper() + "=" * (-len(text) % 8)
    return base64.b32decode(padded)


def cid_v1(codec: int, digest: bytes) -> str:
    """A CIDv1 string in base32 (multibase prefix 'b') for a sha2-256 digest."""
    raw = varint.encode(1) + varint.encode(codec) + bytes([MULTIHASH_SHA2_256, len(digest)]) + digest
    return "b" + _b32(raw)


def cid_bytes(cid: str) -> bytes:
    """The binary form of a base32 CIDv1 string: version, codec, multihash."""
    if not cid.startswith("b"):
        raise IpfsError(f"only base32 CIDv1 strings are used here, got {cid!r}")
    return _unb32(cid[1:])


def blob_cid(blob: bytes) -> str:
    if len(blob) != BLOB_BYTES:
        raise IpfsError(f"a blob object is exactly {BLOB_BYTES} bytes, got {len(blob)}")
    return cid_v1(CODEC_RAW, hashlib.sha256(blob).digest())


# --- Kubo RPC ---------------------------------------------------------------------------------


_shared: dict[float, httpx.Client] = {}


def shared_client(timeout: float) -> httpx.Client:
    """One connection pool per timeout for every Kubo endpoint in the process."""
    if timeout not in _shared:
        _shared[timeout] = httpx.Client(timeout=timeout)
    return _shared[timeout]


class KuboClient:
    """The subset of the Kubo RPC API (`POST /api/v0/…`) this project uses."""

    def __init__(self, api_url: str, *, timeout: float = 300.0, client: httpx.Client | None = None):
        self.api_url = api_url.rstrip("/")
        self.client = client or shared_client(timeout)

    def _post(self, path: str, params: dict | None = None, files=None, data=None) -> httpx.Response:
        # An address httpx cannot parse (a mistyped port, an unclosed bracket) raises
        # InvalidURL, which is not an HTTPError. It is a failed endpoint like one that cannot
        # be reached: left uncaught it would end a publish over a node that is optional.
        try:
            r = self.client.post(f"{self.api_url}/api/v0/{path}", params=params, files=files, data=data)
        except (httpx.HTTPError, httpx.InvalidURL) as e:
            raise IpfsError(f"{self.api_url}: {e}") from e
        if r.status_code != 200:
            raise IpfsError(f"{self.api_url}: {path} returned HTTP {r.status_code}: {r.text[:200]}")
        return r

    def _object(self, r: httpx.Response, path: str) -> dict:
        """The JSON object an answer carries. An endpoint that says 200 and sends something
        else (a proxy's page, another service on that port) has failed like any other, and
        is reported as such: a decoding error would end a publish over a node that is
        optional."""
        try:
            body = r.json()
        except ValueError:
            body = None
        if not isinstance(body, dict):
            raise IpfsError(f"{self.api_url}: {path} did not answer as a Kubo node does: {r.text[:100]!r}")
        return body

    def _field(self, r: httpx.Response, path: str, key: str) -> str:
        body = self._object(r, path)
        if not isinstance(body.get(key), str):
            raise IpfsError(f"{self.api_url}: {path} answered without {key!r}: {r.text[:100]!r}")
        return body[key]

    def version(self) -> str:
        return self._field(self._post("version"), "version", "Version")

    def block_put(self, data: bytes) -> str:
        """Store one raw block and pin it. Returns the CID, which must match blob_cid(data)."""
        r = self._post("block/put", params={"cid-codec": "raw", "mhtype": "sha2-256", "pin": "true"}, files={"file": ("blob", data)})
        return self._field(r, "block/put", "Key")

    # A read is given a deadline on the node's side: a block the node must find on the
    # public network either arrives within it or the read fails and the next source is
    # tried, instead of a lost object stalling a recovery for minutes.
    READ_DEADLINE = "60s"

    def block_get(self, cid: str) -> bytes:
        return self._post("block/get", params={"arg": cid, "timeout": self.READ_DEADLINE}).content

    def cat(self, path: str) -> bytes:
        return self._post("cat", params={"arg": path, "timeout": self.READ_DEADLINE}).content

    def pin_add(self, cid: str) -> None:
        self._post("pin/add", params={"arg": cid, "recursive": "true"})

    def pin_rm(self, cid: str, *, recursive: bool = True) -> None:
        """Drop a pin (recursive for a snapshot directory, direct for a blob object). The
        blocks stay until the node's next garbage collection."""
        self._post("pin/rm", params={"arg": cid, "recursive": "true" if recursive else "false"})

    def pinned_cids(self) -> set[str]:
        """Every CID the node pins, directly or recursively, in one request."""
        return set(self._object(self._post("pin/ls", params={"type": "all"}), "pin/ls").get("Keys") or {})

    def is_pinned(self, cid: str) -> bool:
        try:
            self._post("pin/ls", params={"arg": cid, "type": "all"})
            return True
        except IpfsError:
            return False

    def add_directory(self, name: str, files: dict[str, bytes | Path]) -> str:
        """Add a directory with the snapshot profile's fixed parameters; returns its CID."""
        parts = []
        for filename in sorted(files):
            content = files[filename]
            if isinstance(content, Path):
                parts.append(("file", (f"{name}/{filename}", open(content, "rb"), "application/octet-stream")))
            else:
                parts.append(("file", (f"{name}/{filename}", content, "application/octet-stream")))
        try:
            r = self._post("add", params=SNAPSHOT_ADD_PARAMS, files=parts)
        finally:
            for _, (_, handle, _) in parts:
                if hasattr(handle, "close"):
                    handle.close()
        root = None
        for line in r.text.splitlines():
            if not line.strip():
                continue
            try:
                item = json.loads(line)
            except ValueError as e:
                raise IpfsError(f"{self.api_url}: add did not answer as a Kubo node does: {line[:100]!r}") from e
            if isinstance(item, dict) and item.get("Name") == name:
                root = item.get("Hash")
        if not root:
            raise IpfsError(f"{self.api_url}: Kubo did not report the directory's CID")
        return root


# --- publishing -------------------------------------------------------------------------------


@dataclass
class IpfsResult:
    endpoint: str
    blob_cids: list[str]
    snapshot_cid: str | None
    error: str | None = None


def publish_blobs(client: KuboClient, blobs: Iterable[bytes]) -> list[str]:
    """Put every blob as a raw block, checking Kubo's CID against the locally computed one."""
    cids = []
    for blob in blobs:
        expected = blob_cid(blob)
        got = client.block_put(blob)
        if got != expected:
            raise IpfsError(f"Kubo returned CID {got} for a blob whose profile CID is {expected}; the node is not following the profile")
        cids.append(got)
    return cids


def snapshot_manifest(*, chain_id: int, contract: str, blob_count: int, head: bytes, batches: list[dict], blobs: list[dict]) -> bytes:
    """manifest.json: enough to recover with nothing but IPFS, verified against the chain.

    Each blob entry has `seq`, `versionedHash`, `cid`, and, when known at build time,
    `blockNumber` and `blockTimestamp`, which let beacon-style sources locate the blob too.
    """
    doc = {
        "chainId": chain_id,
        "contract": contract,
        "blobCount": blob_count,
        "head": "0x" + head.hex(),
        "batches": batches,
        "blobs": blobs,
        "profile": "spec/ipfs-profile.md",
    }
    return (json.dumps(doc, indent=1, sort_keys=True) + "\n").encode()


def parse_manifest(data: bytes) -> dict:
    doc = json.loads(data.decode("utf-8"))
    for k in ("blobCount", "head", "blobs"):
        if k not in doc:
            raise IpfsError(f"snapshot manifest lacks {k!r}")
    return doc
