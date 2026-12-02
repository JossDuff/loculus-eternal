"""The TOML configuration file shared by the upload and recover subcommands.

One file describes one deployment: the chain and contract, where to find blob bytes, the
Loculus backend to publish from, and where to keep local state. The publisher private key is never
in this file; it comes from the environment variable named below.
"""

from __future__ import annotations

import os
import re
import tomllib
from dataclasses import dataclass, field
from pathlib import Path

from loculus_eternal.sources import BeaconSource, BlobArchiverSource, BlobscanSource, BlockscoutSource, IpfsSource, LocalDirectorySource
from loculus_eternal.sources.beacon import MAINNET_GENESIS_TIME, SECONDS_PER_SLOT, SEPOLIA_GENESIS_TIME
from loculus_eternal.rpc import DEFAULT_MAX_REQUESTS_PER_SECOND

PUBLISHER_KEY_ENV = "LOCULUS_ETERNAL_PUBLISHER_PRIVATE_KEY"
KNOWN_GENESIS = {1: MAINNET_GENESIS_TIME, 11155111: SEPOLIA_GENESIS_TIME}


class ConfigError(SystemExit):
    """A configuration problem, reported to the operator and ending the command."""

    def __init__(self, message: str):
        super().__init__(f"configuration error: {message}")


@dataclass
class ChainConfig:
    rpc_url: str
    contract: str
    chain_id: int | None
    beacon_genesis_time: int
    seconds_per_slot: int
    deployment_block: int
    max_requests_per_second: float


@dataclass
class BackendConfig:
    url: str
    min_age_days: int = 0         # an entry is eligible only this many days after that version was submitted; 0 is no delay


@dataclass
class UploadConfig:
    data_dir: Path
    tooling_paths: list[str]
    max_blob_fee_gwei: float          # refuse to publish when the blob base fee is above this
    max_priority_fee_gwei: float
    finality_timeout_seconds: int
    inclusion_timeout_blocks: int
    escalation_attempts: int
    max_in_flight: int
    max_blobs_per_transaction: int   # the protocol's per-transaction cap; 6 since Fusaka, re-check at every fork


@dataclass
class IpfsConfig:
    endpoints: list[str]          # Kubo RPC API URLs that receive every blob object and snapshot
    spec_path: Path               # the container spec to include in the snapshot


@dataclass
class RecoverSettings:
    data_dir: Path
    out_dir: Path
    manifest_sources: list[str]
    skip_decode: bool


@dataclass
class Config:
    path: Path
    chain: ChainConfig
    sources: list
    backend: BackendConfig | None
    upload: UploadConfig | None
    ipfs: IpfsConfig | None
    recover: RecoverSettings
    raw: dict = field(repr=False, default_factory=dict)


# The keys each source type takes besides `type`. Anything else is refused rather than
# ignored, so a misspelt key cannot silently leave a source on its defaults.
SOURCE_KEYS = {"beacon": {"endpoints"}, "blobscan": {"url"}, "blockscout": {"url"}, "blob-archiver": {"url"}, "local": {"path"}, "ipfs": {"endpoints"}}


# The public instance of each hash-keyed archive per network, the one place these URLs are
# kept. A source of these types may leave `url` out on mainnet and Sepolia; anywhere else it
# must name one.
ARCHIVE_URLS = {
    "blobscan": {1: "https://api.blobscan.com", 11155111: "https://api.sepolia.blobscan.com"},
    "blockscout": {1: "https://eth.blockscout.com", 11155111: "https://eth-sepolia.blockscout.com"},
}


# The public archives a recovery asks when it is given only a contract address and an RPC
# on the command line: for each chain, every source that needs neither a key nor a node of
# the reader's own, roughly fastest first. Every byte from any of them is checked against the
# contract, so this list is a convenience and nothing in it is trusted. Surveyed 2026-10-13.
# Asked again on 2026-12-01 for a mainnet blob two months old: Pinax, Blockscout and Blobscan
# returned it, and the Greenfield Blob Hub answered HTTP 503 to every request.
PUBLIC_SOURCES: dict[int, list[dict]] = {
    1: [
        {"type": "beacon", "endpoints": ["https://ethereum-beacon-api.publicnode.com"]},  # the last 18 days only
        {"type": "beacon", "endpoints": ["https://eth.blobs.pinax.network"]},
        {"type": "blob-archiver", "url": "https://gnfd-blobhub.bnbchain.org"},
        {"type": "blockscout"},
        {"type": "blobscan"},
    ],
    11155111: [
        {"type": "beacon", "endpoints": ["https://ethereum-sepolia-beacon-api.publicnode.com"]},  # the last 18 days only
        {"type": "beacon", "endpoints": ["https://sepolia.blobs.pinax.network"]},
        {"type": "blockscout"},
        {"type": "blobscan"},
    ],
}

# What stands where the RPC goes wherever the recovery command is written out. The command
# has no default of its own: the RPC is the one input a recovery's result depends on, so the
# reader names it and can see whom they are trusting. No real endpoint is shown as an
# example either. A recovery reads the contract's event logs back to the block it was
# deployed in, and the keyless public endpoints tried on 2026-12-02 refused logs more than a
# few days old, so a command naming one failed for whoever pasted it. The placeholder is not
# a name that resolves: pasted unchanged, it is refused at once as an RPC that cannot be used.
RPC_PLACEHOLDER = "https://your-ethereum-rpc"


def source_from_flag(text: str) -> dict:
    """One `--source` value as a `[[sources]]` entry: `TYPE=VALUE`, where the value is the
    type's URL (or directory, for a local source). The two archives with a known public
    instance may be named alone."""
    kind, _, value = text.partition("=")
    if kind not in SOURCE_KEYS:
        raise ConfigError(f"--source {text}: unknown source type {kind!r} (known: {', '.join(SOURCE_KEYS)})")
    (key,) = SOURCE_KEYS[kind]
    if not value:
        if kind in ARCHIVE_URLS:
            return {"type": kind}
        raise ConfigError(f"--source {kind} needs a value: --source {kind}=<{'directory' if key == 'path' else 'url'}>")
    return {"type": kind, key: [value] if key == "endpoints" else value}


def recovery_sources(given: list[dict], chain_id: int, only_given: bool) -> list[dict]:
    """The `[[sources]]` entries of a recovery run from the command line: the reader's own
    first, then the public archives known for the chain, unless the reader asked for theirs
    alone. An archive the reader named is not asked a second time."""
    if only_given:
        return list(given)
    return list(given) + [s for s in PUBLIC_SOURCES.get(chain_id, []) if s not in given]


def _archive_url(s: dict, chain_id: int | None) -> str:
    kind = s["type"]
    if "url" in s and not s["url"]:
        raise ConfigError(f"a source of type {kind!r} has an empty url; give one or leave the key out")
    url = s.get("url") or ARCHIVE_URLS[kind].get(chain_id)
    if not url:
        raise ConfigError(f"a source of type {kind!r} needs a url: no public instance is known for chain id {chain_id} (mainnet and Sepolia have one)")
    return url


# The keys the [backend], [upload] and [ipfs] tables take. Anything else is refused rather
# than ignored: the first two decide what is published, and a misspelt or misplaced key (the
# minimum age written under [upload], say) would silently leave its default in force and send
# out entries that can never be taken back. A misspelt `endpoints` under [ipfs] would leave
# the pinning off while its author believed copies were being kept.
TABLE_KEYS = {
    "backend": {"url", "min_age_days"},
    "ipfs": {"endpoints", "spec_path"},
    "upload": {"data_dir", "tooling_paths", "max_blob_fee_gwei", "max_priority_fee_gwei", "finality_timeout_seconds", "inclusion_timeout_blocks", "escalation_attempts", "max_in_flight", "max_blobs_per_transaction"},
}


def check_table_keys(table: str, given: dict) -> None:
    unknown = sorted(set(given) - TABLE_KEYS[table])
    if not unknown:
        return
    elsewhere = [f"{key} belongs under [{other}]" for key in unknown for other, keys in TABLE_KEYS.items() if other != table and key in keys]
    raise ConfigError(f"[{table}] has unknown key(s) {', '.join(unknown)}; it takes {', '.join(sorted(TABLE_KEYS[table]))}" + (f" ({'; '.join(elsewhere)})" if elsewhere else ""))


def build_sources(spec: list[dict], genesis_time: int, seconds_per_slot: int, chain_id: int | None = None) -> list:
    """Turn the `[[sources]]` entries into source objects, in the order given."""
    out = []
    for s in spec:
        kind = s.get("type")
        if kind not in SOURCE_KEYS:
            raise ConfigError(f"unknown source type {kind!r} (known: {', '.join(SOURCE_KEYS)})")
        if kind == "ipfs" and "snapshot_cid" in s:
            # The snapshot is never configured: its CID is read from the contract at the start
            # of every run, so it cannot go stale. The retired key gets its own message, so
            # that nobody believes it still does something.
            raise ConfigError("snapshot_cid is no longer configured: the snapshot CID is read from the contract's appPointer; remove the key")
        unknown = sorted(set(s) - {"type"} - SOURCE_KEYS[kind])
        if unknown:
            raise ConfigError(f"a source of type {kind!r} has unknown key(s) {', '.join(unknown)}; it takes {', '.join(sorted(SOURCE_KEYS[kind]))}")
        if kind == "beacon":
            out.append(BeaconSource(s["endpoints"], genesis_time=genesis_time, seconds_per_slot=seconds_per_slot))
        elif kind == "blobscan":
            out.append(BlobscanSource(_archive_url(s, chain_id)))
        elif kind == "blockscout":
            out.append(BlockscoutSource(_archive_url(s, chain_id)))
        elif kind == "blob-archiver":
            out.append(BlobArchiverSource(s["url"], genesis_time=genesis_time, seconds_per_slot=seconds_per_slot))
        elif kind == "local":
            out.append(LocalDirectorySource(s["path"]))
        elif kind == "ipfs":
            out.append(IpfsSource(s["endpoints"]))
    return out


_ENV_REF = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


def _expand(value):
    """Replace ${NAME} in string values with the environment variable NAME, so that an RPC
    URL carrying an API key can be written as https://…/v3/${RPC_API} and the file stays
    free of secrets. A missing variable is a configuration error, not an empty string."""
    if isinstance(value, str):
        def sub(m):
            name = m.group(1)
            if name not in os.environ:
                raise ConfigError(f"the config refers to ${{{name}}} but that environment variable is not set")
            return os.environ[name]

        return _ENV_REF.sub(sub, value)
    if isinstance(value, list):
        return [_expand(v) for v in value]
    if isinstance(value, dict):
        return {k: _expand(v) for k, v in value.items()}
    return value


def load(path: str | Path) -> Config:
    path = Path(path)
    try:
        raw = _expand(tomllib.loads(path.read_text()))
    except (OSError, tomllib.TOMLDecodeError) as e:
        raise ConfigError(f"cannot read {path}: {e}") from e
    try:
        chain_raw = raw["chain"]
        chain_id = chain_raw.get("chain_id")
        genesis = chain_raw.get("beacon_genesis_time", KNOWN_GENESIS.get(chain_id))
        if genesis is None:
            raise ConfigError("chain.beacon_genesis_time is needed unless chain.chain_id is 1 or 11155111")
        chain = ChainConfig(
            rpc_url=chain_raw["rpc_url"],
            contract=chain_raw["contract"],
            chain_id=chain_id,
            beacon_genesis_time=genesis,
            seconds_per_slot=chain_raw.get("seconds_per_slot", SECONDS_PER_SLOT),
            deployment_block=chain_raw.get("deployment_block", 0),
            max_requests_per_second=float(chain_raw.get("max_requests_per_second", DEFAULT_MAX_REQUESTS_PER_SECOND)),
        )
        sources = build_sources(raw.get("sources", []), chain.beacon_genesis_time, chain.seconds_per_slot, chain.chain_id)
        backend = None
        if "backend" in raw:
            if "organisms" in raw["backend"]:
                # The record follows the whole database, so which organisms are published is
                # not a setting any more. The retired key gets its own message, so that
                # nobody believes a list written there still limits what is published.
                raise ConfigError("backend.organisms is no longer configured: every organism the backend serves is published; remove the key")
            check_table_keys("backend", raw["backend"])
            min_age_days = raw["backend"].get("min_age_days", 0)
            if isinstance(min_age_days, bool) or not isinstance(min_age_days, int) or min_age_days < 0:
                raise ConfigError("backend.min_age_days must be a whole number of days, 0 or more")
            backend = BackendConfig(url=raw["backend"]["url"].rstrip("/"), min_age_days=min_age_days)
        upload = None
        if "upload" in raw:
            u = raw["upload"]
            check_table_keys("upload", u)
            upload = UploadConfig(
                data_dir=Path(u.get("data_dir", "upload-data")),
                tooling_paths=list(u.get("tooling_paths", [])),
                max_blob_fee_gwei=float(u.get("max_blob_fee_gwei", 5.0)),
                max_priority_fee_gwei=float(u.get("max_priority_fee_gwei", 1.0)),
                finality_timeout_seconds=int(u.get("finality_timeout_seconds", 1800)),
                inclusion_timeout_blocks=int(u.get("inclusion_timeout_blocks", 6)),
                escalation_attempts=int(u.get("escalation_attempts", 8)),
                max_in_flight=int(u.get("max_in_flight", 8)),
                max_blobs_per_transaction=int(u.get("max_blobs_per_transaction", 6)),
            )
            if not 1 <= upload.max_blobs_per_transaction <= 64:
                raise ConfigError("upload.max_blobs_per_transaction must be between 1 and 64")
        ipfs = None
        if "ipfs" in raw:
            i = raw["ipfs"]
            if "required" in i:
                # IPFS is only ever optional, so a publish never waits on it. The key that
                # once made it a condition is refused rather than ignored: a config that
                # still says `required = true` must not go on publishing where its author
                # expected a refusal.
                raise ConfigError("ipfs.required is no longer configured: IPFS is always optional and a publish never waits on it; remove the key")
            check_table_keys("ipfs", i)
            ipfs = IpfsConfig(
                endpoints=list(i.get("endpoints", [])),
                spec_path=(path.parent / i.get("spec_path", "spec/container-spec.md")),
            )
        r = raw.get("recover", {})
        recover = RecoverSettings(
            data_dir=Path(r.get("data_dir", "recovery-data")),
            out_dir=Path(r.get("out_dir", "recovered")),
            manifest_sources=list(r.get("manifest_sources", ["logs"])),
            skip_decode=bool(r.get("skip_decode", False)),
        )
    except KeyError as e:
        raise ConfigError(f"{path} is missing {e.args[0]!r}") from e
    return Config(path=path, chain=chain, sources=sources, backend=backend, upload=upload, ipfs=ipfs, recover=recover, raw=raw)


def publisher_key(required: bool = True) -> str | None:
    """The publisher private key from the environment. Without one this is a configuration
    error, unless the caller can do without it, in which case it gets None."""
    key = os.environ.get(PUBLISHER_KEY_ENV)
    if not key:
        if not required:
            return None
        raise ConfigError(f"the publisher private key must be in the environment variable {PUBLISHER_KEY_ENV}; it is never read from a file")
    return key
