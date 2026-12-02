"""The Kubo client and the `[ipfs]` table without a Kubo node: what an endpoint that is not
one, and a table that is written wrongly, turn into."""

import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from loculus_eternal import config as configuration
from loculus_eternal.ipfs import IpfsError, KuboClient


@pytest.fixture
def not_kubo():
    """Something that answers 200 to everything with a web page, as a proxy or another
    service listening on the port would."""

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers.get("Content-Length", 0)))
            body = b"<html><body>welcome</body></html>"
            self.send_response(200)
            self.send_header("Content-Type", "text/html")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        server.server_close()


@pytest.mark.parametrize(
    "call",
    [lambda c: c.version(), lambda c: c.block_put(b"blob"), lambda c: c.pinned_cids(), lambda c: c.add_directory("snapshot", {"manifest.json": b"{}"})],
    ids=["version", "block_put", "pinned_cids", "add_directory"],
)
def test_I5_an_endpoint_that_does_not_answer_like_kubo_is_a_failed_endpoint(not_kubo, call):
    # Every caller treats IpfsError as "this endpoint did not take it" and carries on. Any
    # other exception would end a publish over a node that is optional.
    with pytest.raises(IpfsError, match="did not answer as a Kubo node does"):
        call(KuboClient(not_kubo))


@pytest.mark.parametrize("url", ["http://kubo-2:50o1", "http://[::1:5001"], ids=["mistyped port", "unclosed bracket"])
def test_I5_an_endpoint_whose_address_cannot_be_parsed_is_a_failed_endpoint(url):
    # httpx refuses such an address before any connection, with an exception that is not one
    # of its HTTP errors. It has to reach the callers as IpfsError like every other failure.
    with pytest.raises(IpfsError, match="Invalid port") as raised:
        KuboClient(url).version()
    assert str(raised.value).startswith(url), "the message names the endpoint that was mistyped"


def config_with_ipfs_table(tmp_path, lines: str):
    cfg = tmp_path / "loculus-eternal.toml"
    cfg.write_text(f'[chain]\nrpc_url = "http://127.0.0.1:1"\ncontract = "0x0000000000000000000000000000000000000001"\nchain_id = 31337\nbeacon_genesis_time = 0\n\n[ipfs]\n{lines}\n')
    return cfg


def test_I10_an_ipfs_table_with_its_two_keys_loads(tmp_path):
    loaded = configuration.load(config_with_ipfs_table(tmp_path, 'endpoints = ["http://127.0.0.1:5001"]\nspec_path = "spec/container-spec.md"'))
    assert loaded.ipfs.endpoints == ["http://127.0.0.1:5001"] and loaded.ipfs.spec_path == tmp_path / "spec/container-spec.md"


@pytest.mark.parametrize("value", ["true", "false"])
def test_I10_the_retired_required_key_is_a_configuration_error(tmp_path, value):
    # Refused whatever it says: ignoring `required = true` would publish where a refusal was expected.
    with pytest.raises(configuration.ConfigError, match="ipfs.required is no longer configured: IPFS is always optional"):
        configuration.load(config_with_ipfs_table(tmp_path, f'endpoints = ["http://127.0.0.1:5001"]\nrequired = {value}'))


def test_I10_an_unknown_key_in_the_ipfs_table_is_a_configuration_error(tmp_path):
    # A misspelt `endpoints` would otherwise leave the pinning off without a word.
    with pytest.raises(configuration.ConfigError, match=r"\[ipfs\] has unknown key\(s\) endpoint; it takes endpoints, spec_path"):
        configuration.load(config_with_ipfs_table(tmp_path, 'endpoint = ["http://127.0.0.1:5001"]'))
