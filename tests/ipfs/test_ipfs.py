"""IPFS: CID rules against real Kubo nodes, snapshot publishing from the upload command,
and recovery from IPFS alone."""

import hashlib
import json
import zstandard
import pytest

from loculus_eternal import config as configuration
from loculus_eternal.format.chunks import pack_blobs
from loculus_eternal.ipfs import KuboClient, blob_cid, cid_bytes, cid_v1, parse_manifest, publish_blobs, CODEC_RAW
from loculus_eternal.recover import ManifestSource, Recovery, RecoveryConfig
from loculus_eternal.sources import IpfsSource
from loculus_eternal.sources.base import BlobContext, SourceChain, SourceError
from loculus_eternal.testkit import Anvil, ArchiveStub, BackendStub, preconditions_met, released_line
from loculus_eternal.testkit.kubo import Kubo, kubo_available
from loculus_eternal.upload.upload import Uploader

pytestmark = [pytest.mark.slow, pytest.mark.xdist_group("ipfs"), pytest.mark.skipif(not (kubo_available() and preconditions_met()), reason="Docker (for Kubo), anvil and forge are needed")]


@pytest.fixture(scope="module")
def kubo_pair():
    with Kubo() as a, Kubo() as b:
        yield KuboClient(a.api_url), KuboClient(b.api_url)


def test_I1_blob_object_cid_is_computable_locally_and_kubo_agrees(kubo_pair):
    a, _ = kubo_pair
    blob = pack_blobs(b"loculus eternal " * 5000)[0]
    local = blob_cid(blob)
    assert local == cid_v1(CODEC_RAW, hashlib.sha256(blob).digest())
    assert local.startswith("bafkrei")
    assert publish_blobs(a, [blob]) == [local]
    assert a.block_get(local) == blob and a.is_pinned(local)
    assert len(cid_bytes(local)) == 36 and cid_bytes(local)[:4] == bytes([0x01, 0x55, 0x12, 0x20])


def test_I2_snapshot_directory_cid_is_the_same_on_two_nodes(kubo_pair):
    a, b = kubo_pair
    files = {"manifest.json": b'{\n "x": 1\n}\n', "container-spec.md": b"# spec\n", "zika.ndjson.zst": zstandard.ZstdCompressor(level=19).compress(b'{"a":1}\n' * 50000)}
    ca, cb = a.add_directory("snapshot", files), b.add_directory("snapshot", files)
    assert ca == cb and ca.startswith("bafybei")
    assert a.cat(f"{ca}/manifest.json") == files["manifest.json"]
    assert zstandard.ZstdDecompressor().decompress(b.cat(f"{ca}/zika.ndjson.zst")) == b'{"a":1}\n' * 50000
    # A different file set is a different directory, and the name of the directory does not matter.
    assert a.add_directory("elsewhere", files) == ca
    assert a.add_directory("snapshot", {**files, "extra": b"x"}) != ca


# --- through the upload command ------------------------------------------------------------------


@pytest.fixture
def world(tmp_path, kubo_pair):
    import threading

    a, b = kubo_pair

    class Miner:
        def __init__(self, anvil):
            self.anvil, self.stop = anvil, threading.Event()
            self.t = threading.Thread(target=self.run, daemon=True)

        def run(self):
            while not self.stop.is_set():
                try:
                    self.anvil.mine(1)
                except Exception:
                    pass
                self.stop.wait(0.2)

    with Anvil() as anvil, ArchiveStub() as archive, BackendStub() as backend:
        miner = Miner(anvil)
        miner.t.start()
        try:
            anvil.mine(3)
            repo = tmp_path / "repo"
            (repo / "docs").mkdir(parents=True)
            (repo / "docs" / "container-spec.md").write_text("# Container specification (sample)\n")
            cfg_path = repo / "loculus-eternal.toml"
            cfg_path.write_text(
                f"""
[chain]
rpc_url = "{anvil.url}"
contract = "{anvil.contract.address}"
chain_id = {anvil.chain_id}
max_requests_per_second = 1000
beacon_genesis_time = 0
seconds_per_slot = 1
deployment_block = 1

[backend]
url = "{backend.url}"

[upload]
data_dir = "{tmp_path / 'upload-data'}"
tooling_paths = ["docs/container-spec.md"]
inclusion_timeout_blocks = 3
finality_timeout_seconds = 60

[ipfs]
endpoints = ["{a.api_url}", "{b.api_url}"]
spec_path = "docs/container-spec.md"

[[sources]]
type = "beacon"
endpoints = ["{archive.url}"]
"""
            )
            backend.set_lines("zika", [released_line("zika", "PP_1", 1), released_line("zika", "PP_2", 1)])
            backend.set_lines("mpox", [released_line("mpox", "PP_3", 1)])
            yield {"anvil": anvil, "archive": archive, "backend": backend, "cfg_path": cfg_path, "tmp": tmp_path, "kubo": (a, b)}
        finally:
            miner.stop.set()


def uploader(world):
    return Uploader(configuration.load(world["cfg_path"]), account=world["anvil"].publisher, log=lambda s: None, poll_interval=0.1)


def test_I3_upload_publishes_blob_objects_and_a_snapshot_the_chain_points_at(world):
    anvil = world["anvil"]
    a, b = world["kubo"]
    report = uploader(world).run()
    assert report.outcome == "published", report.message
    snap = report.ipfs
    assert snap["snapshotCid"] and all(e["snapshot"] == "ok" for e in snap["endpoints"]) and all(e["blobs"] == report.batch["blobs"] for e in snap["endpoints"])
    assert anvil.contract.functions.appPointer().call() == snap["snapshotCid"], "the batch end stores the snapshot CID whole"
    manifest = parse_manifest(a.cat(f"{snap['snapshotCid']}/manifest.json"))
    assert manifest["blobCount"] == report.batch["blobCountAfter"] and manifest["head"] == "0x" + bytes(anvil.contract.functions.head().call()).hex()
    assert [b_["seq"] for b_ in manifest["blobs"]] == list(range(manifest["blobCount"]))
    for entry in manifest["blobs"]:
        blob = b.block_get(entry["cid"])
        assert blob_cid(blob) == entry["cid"]
    assert set(snap["files"]) == {"manifest.json", "container-spec.md", "mpox.ndjson.zst", "zika.ndjson.zst"}
    zika = zstandard.ZstdDecompressor().decompress(a.cat(f"{snap['snapshotCid']}/zika.ndjson.zst"), max_output_size=10**8)
    assert [json.loads(l)["metadata"]["accessionVersion"] for l in zika.splitlines()] == ["PP_1.1", "PP_2.1"]


def test_I4_recovery_from_ipfs_alone_with_logs_unavailable(world, tmp_path):
    from web3 import Web3

    from loculus_eternal.testkit import FlakyProvider

    anvil = world["anvil"]
    a, _ = world["kubo"]
    first = uploader(world).run()
    assert first.outcome == "published"
    world["backend"].add("zika", released_line("zika", "PP_1", 2))
    second = uploader(world).run()
    assert second.outcome == "published" and second.ipfs["snapshotCid"] != first.ipfs["snapshotCid"]
    cid = second.ipfs["snapshotCid"]

    source = IpfsSource([a.api_url])   # learns the snapshot from the contract, like any reader
    flaky = FlakyProvider(Web3.HTTPProvider(anvil.url), fail_methods={"eth_getLogs"}, fail_count=10**6)
    cfg = RecoveryConfig(rpc_url=anvil.url, contract=anvil.contract.address, data_dir=tmp_path / "rec-data", out_dir=tmp_path / "rec-out", sources=[source], manifest_sources=[ManifestSource(ipfs=source)], deployment_block=1, max_requests_per_second=1000, log=lambda s: None)
    recovery = Recovery(cfg, w3=Web3(flaky))
    recovery.reader.sleep = lambda s: None   # logs are gone for good; no need to sit through the backoff
    report = recovery.run()
    assert report.manifest_source == f"IPFS snapshot {cid}" and report.missing == []
    assert report.decode["allArtifactsMatch"]
    recovered = (tmp_path / "rec-out" / "zika.ndjson").read_bytes()
    assert [json.loads(l)["metadata"]["accessionVersion"] for l in recovered.splitlines()] == ["PP_1.1", "PP_1.2", "PP_2.1"]
    # The snapshot's compressed file decompresses to exactly the recovered file.
    assert zstandard.ZstdDecompressor().decompress(a.cat(f"{cid}/zika.ndjson.zst"), max_output_size=10**8) == recovered


def test_I5_unreachable_ipfs_does_not_block_publishing_and_keeps_the_pointer(world):
    anvil = world["anvil"]
    first = uploader(world).run()
    assert first.outcome == "published"
    pointer_before = anvil.contract.functions.appPointer().call()
    assert pointer_before == first.ipfs["snapshotCid"]
    a, b = world["kubo"]
    text = world["cfg_path"].read_text().replace(f'endpoints = ["{a.api_url}", "{b.api_url}"]', 'endpoints = ["http://127.0.0.1:9", "http://127.0.0.1:10"]')
    world["cfg_path"].write_text(text)
    world["backend"].add("mpox", released_line("mpox", "PP_9", 1))
    second = uploader(world).run()
    assert second.outcome == "published", second.message
    assert second.ipfs["snapshotCid"] is None and all(e["snapshot"].startswith("error") for e in second.ipfs["endpoints"])
    assert anvil.contract.functions.appPointer().call() == pointer_before


def test_I6_the_ipfs_source_reads_the_snapshot_the_contract_names_and_nothing_else(world):
    anvil = world["anvil"]
    a, _ = world["kubo"]
    source = IpfsSource([a.api_url])
    # Before any batch is committed the contract names nothing, and the source says so
    # rather than guessing; the same when it has not been given the pointer at all.
    with pytest.raises(SourceError, match="names no IPFS snapshot"):
        source.blob_refs()
    source.set_app_pointer(anvil.contract.functions.appPointer().call())
    with pytest.raises(SourceError, match="names no IPFS snapshot"):
        source.blob_refs()
    result = SourceChain([source]).acquire(BlobContext(1, 1), [bytes(32)])
    assert result.attempts[0].outcome == "error" and "names no IPFS snapshot" in result.attempts[0].detail

    first = uploader(world).run()
    assert first.outcome == "published"
    source.set_app_pointer(anvil.contract.functions.appPointer().call())
    assert source.snapshot_cid == first.ipfs["snapshotCid"]
    assert len(source.blob_refs()) == first.batch["blobCountAfter"]

    # The next batch moves the pointer; the source follows it and drops the old manifest.
    world["backend"].add("zika", released_line("zika", "PP_1", 2))
    second = uploader(world).run()
    assert second.outcome == "published" and second.ipfs["snapshotCid"] != first.ipfs["snapshotCid"]
    source.set_app_pointer(anvil.contract.functions.appPointer().call())
    assert source.snapshot_cid == second.ipfs["snapshotCid"]
    assert len(source.blob_refs()) == second.batch["blobCountAfter"] > first.batch["blobCountAfter"]

    # A directory without a manifest is not a snapshot, whatever the contract says.
    not_a_snapshot = a.add_directory("snapshot", {"container-spec.md": b"tampered\n"})
    source.set_app_pointer(not_a_snapshot)
    with pytest.raises(SourceError, match="cannot read the snapshot manifest"):
        source.blob_refs()


def test_I7_previous_snapshot_is_unpinned_once_the_new_batch_is_final(world):
    a, b = world["kubo"]
    first = uploader(world).run()
    assert first.outcome == "published"
    old = first.ipfs["snapshotCid"]
    assert a.is_pinned(old) and b.is_pinned(old)
    world["backend"].add("zika", released_line("zika", "PP_1", 2))
    second = uploader(world).run()
    assert second.outcome == "published"
    new = second.ipfs["snapshotCid"]
    assert new != old
    assert second.ipfs_finalised["previousUnpinned"] == {a.api_url: old, b.api_url: old}
    for node in (a, b):
        assert node.is_pinned(new) and not node.is_pinned(old)
        # Every blob object, old and new, keeps its own pin.
        manifest = parse_manifest(node.cat(f"{new}/manifest.json"))
        assert all(node.is_pinned(entry["cid"]) for entry in manifest["blobs"])
    # A third run with nothing new leaves everything as it is.
    third = uploader(world).run()
    assert third.outcome == "nothing-to-publish" and a.is_pinned(new)


def test_I8_refused_batch_takes_its_snapshot_and_blob_objects_back(world):
    """IPFS work happens before the dry run; a refusal must not leave orphan pins."""
    anvil = world["anvil"]
    a, b = world["kubo"]
    saved = anvil.w3.eth.get_balance(anvil.publisher.address)
    up = uploader(world)
    real_dry_run = up.submitter.dry_run

    def drained_meanwhile(journal):
        # The wallet covered the batch when the run first looked, before the snapshot was
        # built, and no longer does at the dry run that comes right before sending.
        anvil.fund(anvil.publisher.address, 10**12)
        try:
            return real_dry_run(journal)
        finally:
            anvil.fund(anvil.publisher.address, saved)

    up.submitter.dry_run = drained_meanwhile
    report = up.run()
    assert report.outcome == "refused" and "holds" in report.message
    assert report.ipfs["snapshotCid"], "the snapshot was built and added before the refusal"
    orphan = report.ipfs["snapshotCid"]
    for node in (a, b):
        assert not node.is_pinned(orphan)
    manifest = parse_manifest(a.cat(f"{orphan}/manifest.json"))  # blocks linger until GC, but unpinned
    assert all(not a.is_pinned(entry["cid"]) for entry in manifest["blobs"][1:])
    # Blob 0 holds the stream header, which the next genesis attempt relies on: it stays pinned.
    assert a.is_pinned(manifest["blobs"][0]["cid"]) and b.is_pinned(manifest["blobs"][0]["cid"])
    assert anvil.contract.functions.appPointer().call() == "", "a refused batch leaves the contract naming no snapshot"
    # And a fee refusal happens before any IPFS work at all.
    world["cfg_path"].write_text(world["cfg_path"].read_text().replace("inclusion_timeout_blocks = 3", "inclusion_timeout_blocks = 3\nmax_blob_fee_gwei = 0"))
    cheap = uploader(world).run()
    assert cheap.outcome == "refused" and "blob base fee" in cheap.message and cheap.ipfs is None


def test_I9_an_endpoint_that_missed_a_batch_still_ends_with_one_snapshot(world):
    a, b = world["kubo"]
    cfg = world["cfg_path"]
    both = cfg.read_text()
    only_a = both.replace(f'endpoints = ["{a.api_url}", "{b.api_url}"]', f'endpoints = ["{a.api_url}"]')
    first = uploader(world).run()
    s1 = first.ipfs["snapshotCid"]
    # Endpoint b is away for the second batch.
    cfg.write_text(only_a)
    world["backend"].add("zika", released_line("zika", "PP_1", 2))
    second = uploader(world).run()
    s2 = second.ipfs["snapshotCid"]
    assert second.ipfs_finalised["previousUnpinned"] == {a.api_url: s1}
    assert b.is_pinned(s1) and not b.is_pinned(s2) and not a.is_pinned(s1)
    # b is back for the third: it lets go of s1, which is what it actually held.
    cfg.write_text(both)
    world["backend"].add("zika", released_line("zika", "PP_1", 3))
    third = uploader(world).run()
    s3 = third.ipfs["snapshotCid"]
    assert third.ipfs_finalised["previousUnpinned"] == {a.api_url: s2, b.api_url: s1}
    for node in (a, b):
        assert node.is_pinned(s3) and not node.is_pinned(s1) and not node.is_pinned(s2)


def test_I12_a_needed_blob_object_an_endpoint_lost_is_added_again(world):
    a, b = world["kubo"]
    first = uploader(world).run()
    assert first.outcome == "published", first.message
    manifest = parse_manifest(a.cat(f"{first.ipfs['snapshotCid']}/manifest.json"))
    lost = manifest["blobs"][0]["cid"]
    a.pin_rm(lost)
    assert not a.is_pinned(lost) and b.is_pinned(lost)
    world["backend"].add("zika", released_line("zika", "PP_9", 1))
    second = uploader(world).run()
    assert second.outcome == "published", second.message
    assert a.is_pinned(lost) and b.is_pinned(lost)
    assert all("cid" in entry for entry in parse_manifest(a.cat(f"{second.ipfs['snapshotCid']}/manifest.json"))["blobs"])


def test_I14_an_endpoint_added_after_earlier_batches_gets_the_whole_record(world, tmp_path):
    """IPFS is optional from the first day to the last: a dataset published with no IPFS at
    all can be given endpoints later, and the next batch brings them every earlier blob
    object as well as its own, so the copy on IPFS is complete."""
    from loculus_eternal.store import BlobStore

    anvil = world["anvil"]
    a, b = world["kubo"]
    cfg = world["cfg_path"]
    with_ipfs = cfg.read_text()
    table = f'[ipfs]\nendpoints = ["{a.api_url}", "{b.api_url}"]\nspec_path = "docs/container-spec.md"\n'
    assert table in with_ipfs
    # Entries no other test publishes, so their blob objects cannot already be on the nodes.
    world["backend"].set_lines("zika", [released_line("zika", "PP_70", 1), released_line("zika", "PP_71", 1)])
    cfg.write_text(with_ipfs.replace(table, ""))
    first = uploader(world).run()
    assert first.outcome == "published", first.message
    assert first.ipfs is None and anvil.contract.functions.appPointer().call() == ""
    with BlobStore(world["tmp"] / "upload-data" / "stream") as store:
        early = [blob_cid(store.read_blob(seq)) for seq in range(first.batch["blobCountAfter"])]
    assert early and not any(node.is_pinned(cid) for node in (a, b) for cid in early)

    cfg.write_text(with_ipfs)
    world["backend"].add("zika", released_line("zika", "PP_70", 2))
    second = uploader(world).run()
    assert second.outcome == "published", second.message
    cid = second.ipfs["snapshotCid"]
    assert cid and anvil.contract.functions.appPointer().call() == cid, "the first batch end with IPFS sets the pointer"
    manifest = parse_manifest(a.cat(f"{cid}/manifest.json"))
    assert [entry["cid"] for entry in manifest["blobs"]][: len(early)] == early
    assert all(node.is_pinned(entry["cid"]) for node in (a, b) for entry in manifest["blobs"])

    # The copy is complete: a reader with nothing but one of the nodes gets the whole dataset.
    source = IpfsSource([b.api_url])
    recovery = Recovery(RecoveryConfig(rpc_url=anvil.url, contract=anvil.contract.address, data_dir=tmp_path / "rec-data", out_dir=tmp_path / "rec-out", sources=[source], manifest_sources=[ManifestSource(ipfs=source)], deployment_block=1, max_requests_per_second=1000, log=lambda s: None))
    report = recovery.run()
    assert report.manifest_source == f"IPFS snapshot {cid}" and report.missing == [] and report.decode["allArtifactsMatch"]
    recovered = (tmp_path / "rec-out" / "zika.ndjson").read_bytes()
    assert [json.loads(l)["metadata"]["accessionVersion"] for l in recovered.splitlines()] == ["PP_70.1", "PP_70.2", "PP_71.1"]


def test_I11_upload_ipfs_source_follows_the_snapshot_the_contract_names(world, tmp_path):
    """An [[sources]] ipfs entry in the upload configuration reads the snapshot the contract
    names at the start of the run, so the upload command can take its own blobs back from
    IPFS without any CID in its configuration."""
    a, _ = world["kubo"]
    cfg = world["cfg_path"]
    cfg.write_text(cfg.read_text() + f'\n[[sources]]\ntype = "ipfs"\nendpoints = ["{a.api_url}"]\n')
    first = uploader(world).run()
    assert first.outcome == "published"
    # Wipe the local stream copy so the next run must fetch its own blobs back; the beacon
    # stub has nothing, so IPFS is the only source that can answer.
    import shutil

    shutil.rmtree(world["tmp"] / "upload-data" / "stream")
    world["backend"].add("mpox", released_line("mpox", "PP_8", 1))
    second = uploader(world).run()
    assert second.outcome == "published", second.message
    assert second.batch["firstBlobSeq"] == first.batch["blobCountAfter"]
