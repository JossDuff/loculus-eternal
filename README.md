# Loculus Eternal

A permanent, verifiable backup of any [Loculus](https://github.com/loculus-project/loculus) dataset that anyone can recover.

Data is published in Ethereum blobs ([What's a blob?](#whats-a-blob)) and their hashes anchored in an immutable contract. The data is recovered by fetching the blobs from anyone who has them (a beacon node, a blob archive such as Blobscan, IPFS) and checking every byte against the contract.

```bash
uv run loculus-eternal upload --config loculus-eternal.toml    # publish the loculus dataset
uv run loculus-eternal recover 0x… --rpc https://your-ethereum-rpc   # anyone can rebuild and verify the whole dataset from Ethereum
```

## Uploading

For the Loculus dataset maintainer. You'll need:

- [uv](https://docs.astral.sh/uv/)
- for the one-time contract deployment, [Foundry](https://getfoundry.sh/)
- an Ethereum RPC endpoint (ex: [dRPC](https://drpc.org/chainlist/ethereum-mainnet-rpc), [Alchemy](https://www.alchemy.com/), [Infura](https://www.infura.io/), etc). It has to serve the contract's event logs back to the block it was deployed in, a few thousand blocks per request, and accept blob transactions of about 1.7 MB. Free plans differ on both, and most keyless public endpoints do neither; Infura's free plan does both.
- optional, for the one-time contract deployment: an [Etherscan](https://etherscan.io/apis) API key, to publish the contract's source there
- a wallet (ex: [Ambire](https://www.ambire.com/)) that holds some Ether on the network you publish to.  Its private key is the publisher private key below.
- optional: a [Kubo](https://docs.ipfs.tech/install/command-line/) IPFS node you control, reachable over its RPC API (`http://127.0.0.1:5001` by default). The `upload` then adds and pins every blob and a snapshot of the dataset there as well. Without it the blobs live only where Ethereum and the public archives keep them. It can be added at any later time: the first batch published after that brings it every earlier blob too.

Start by cloning the repository:

```
git clone https://github.com/JossDuff/loculus-eternal
cd loculus-eternal
```

### 1. Deploy the contract (once)

Each dataset gets one `LoculusEternal` contract, deployed once onto Ethereum and never changed. The wallet
you name as the publisher is the only one that can ever publish to it. If that wallet ever has
to change, see [What can the publisher change in the contract?](#what-can-the-publisher-change-in-the-contract).

```
export LOCULUS_ETERNAL_PUBLISHER_PRIVATE_KEY=0x…   # the wallet's private key
export LOCULUS_ETERNAL_PUBLISHER_PUBLIC_KEY=0x…    # the wallet's address
cd contracts
forge script script/Deploy.s.sol \
  --rpc-url "https://your-ethereum-rpc" \
  --private-key "$LOCULUS_ETERNAL_PUBLISHER_PRIVATE_KEY" \
  --broadcast
cd ..
```

The output names the contract address and the block it was deployed in. Copy both for the
config file in the next step. If the deployment runs out of gas, add `--gas-estimate-multiplier 800`: Foundry's local simulation does not know every network's
gas schedule.

To have the contract's source verified on Etherscan in the same step, so that anyone can read
it on the contract's page and call the contract from there, export an Etherscan API key
before the command and add `--verify` to it:

```
export ETHERSCAN_API_KEY=…
```

The deployment stands whether or not the verification goes through. A contract that is
already deployed can be verified at any time, from `contracts/`, with the publisher address
it was deployed with:

```
forge verify-contract 0x…contract… src/LoculusEternal.sol:LoculusEternal \
  --chain mainnet --watch \
  --constructor-args "$(cast abi-encode "constructor(address)" 0x…publisher at deployment…)"
```

### 2. Upload data (repeatable)

> **Where the data comes from.** `upload` reads it live from the Loculus backend named in
the config's `[backend]` section by its `url`. It asks that backend which organisms it serves
and publishes all of them; there is no list to keep. For each organism it downloads the
backend's released-data feed, the same feed the Loculus website serves its downloads from. The feed is cached in the upload data directory by ETag, so an
organism that has not changed since the last run is not downloaded again. From the feed it
keeps only entries whose data use terms are OPEN, drops the four bookkeeping fields about
version status and data use terms, and publishes every entry that is not on the chain yet. A
restricted entry is published only when it turns open.

Copy the example config into the repository directory and fill in the lines marked CHANGE,
including the contract address and deployment block from the step above:

```
cp config/mainnet.example.toml loculus-eternal.toml
```

That one is for Ethereum mainnet. To try things out on the Sepolia test network first, copy
`config/sepolia.example.toml` instead. Each example names its own network's blob sources and
its own data directory. Keep one data directory per contract: the copy of the published
stream kept in it belongs to that contract alone.

Both read the RPC endpoint from the `RPC_URL` environment variable, as a whole URL with any
key it carries, so that no key is written into the file.

Then, with the RPC URL and the publisher private key in the environment:

```
export RPC_URL=https://…                            # your Ethereum RPC endpoint, the whole URL
export LOCULUS_ETERNAL_PUBLISHER_PRIVATE_KEY=0x…
uv run loculus-eternal upload --config loculus-eternal.toml --dry-run   # See what would be published, its size, cost and time.  Nothing gets uploaded
uv run loculus-eternal upload --config loculus-eternal.toml           # publish it
```

Once it has worked out what to send, and before it sends anything, the command names the
database it read, the contract it publishes to and what the batch does, and asks you to
confirm:

```
You are publishing a copy of the Loculus database located at https://backend.pathoplexus.org
to contract 0x… on chain 11155111.
  new entries:  1,204
  withdrawn:    3  (published, not in this copy)
  reinstated:   0  (withdrawn, in this copy again)
  not yet open: 212  (restricted data use terms)
  held back:    96  (submitted less than 90 days ago)
Continue? (Y/n)
```

Enter or `y` goes ahead; `n` stops with nothing sent. Where there is no terminal to ask on,
the batch is shown and not sent unless `--yes` confirmed in advance.

**The published record follows the database.** After an upload, `recover` produces exactly
the entries that were eligible in the database that upload read: an entry that is new is
published, a published entry that is no longer there is withdrawn, and a withdrawn entry
that is there again is reinstated. Nothing is double-uploaded, and an entry that returns
costs a short record, not its data again. An entry keeps the content it was first published
with; later changes to it are not followed.

New submissions are held back for a while before they reach the permanent record. The
example config sets a minimum age of 90 days: an entry is eligible only once that version was
submitted that many days ago. Change the number to suit, or write 0 (or remove the line) for
no delay:

```toml
[backend]
min_age_days = 90
```

Run it whenever you want to update the dataset on Ethereum. With nothing to change it does nothing.  Feel free to run it as frequent or as rarely as you want. If it is interrupted, run it again.

> The first upload of a dataset could take awhile.  It might take over an hour.

To check what you published, recover it with the same config file. This only reads, so it
needs no private key:

```
uv run loculus-eternal recover --config loculus-eternal.toml
```

It reads the contract through the file's RPC, asks the blob sources listed in the file, and
writes the dataset to the `out_dir` named under `[recover]`.
[With a config file](#with-a-config-file) below has the details.

## Recovering

For anyone to run. No key and no account. You need git, [uv](https://docs.astral.sh/uv/),
the dataset's contract address, and an Ethereum RPC endpoint:

```
git clone https://github.com/JossDuff/loculus-eternal
cd loculus-eternal
uv run loculus-eternal recover 0x… --rpc https://your-ethereum-rpc
```

- **`0x…`** is the address of the dataset's `LoculusEternal` contract, the one from
  [the deploy section](#1-deploy-the-contract-once). Ask the dataset's maintainer for it, or
  copy the whole command from the dataset's [health page](#health-check), which writes it out
  with the address filled in.
- **`--rpc`** is the one input the result depends on: the contract is read through it, and
  every blob is checked against what it says. Put an endpoint you trust in place of
  `https://your-ethereum-rpc`. It has to serve the contract's event logs back to the block
  the contract was deployed in, which most keyless public endpoints do not;
  [Uploading](#uploading) names some providers. The network is asked from the RPC, so for the
  Sepolia test network give a Sepolia endpoint.

That is all it needs. The blob bytes are fetched from the public archives the tool knows for
that network (a beacon node, Pinax, Blockscout, Blobscan, and on mainnet the BNB Greenfield
Blob Hub). Each is an independent operator, none needs a key, and every byte from any of them
is checked against the contract, so a wrong or missing answer from one just means the next is
asked.

Add to the same command as you need:

| Flag | What it does |
|---|---|
| `--from-block N` | Starts reading the contract's history at block `N`, the block it was deployed in, instead of at the chain's first block. Optional, and much quicker. |
| `--source TYPE=URL` | Asks a source of your own before the public ones. Repeat it for several. `beacon=URL`, `ipfs=URL`, `blob-archiver=URL`, `blockscout=URL`, `blobscan=URL`, or `local=DIRECTORY` for blobs on disk. |
| `--only-given-sources` | Leaves the public archives out and asks only your `--source` ones. |
| `--out DIR` | Puts the recovered files in `DIR` instead of `recovered/`. |

For example, with your own node and a copy on IPFS asked first:

```
uv run loculus-eternal recover 0x… --rpc http://my-node:8545 --from-block 21000000 \
  --source beacon=http://my-node:5052 --source ipfs=http://127.0.0.1:5001
```

The IPFS source talks to a [Kubo](https://docs.ipfs.tech/install/command-line/) node over its
RPC API, so it needs a node you run or are allowed to use. The node fetches the blobs from
the IPFS network, so it need not hold them already.

### With a config file

For a network other than mainnet and Sepolia, or to set everything yourself, write a config
file, `loculus-eternal.toml`, and pass it instead of the address and `--rpc`:

```toml
[chain]
rpc_url = "https://your-ethereum-rpc"
contract = "0x…"                  # the dataset's LoculusEternal contract, from whoever deployed it
chain_id = 1                      # 1 for Ethereum mainnet, 11155111 for the Sepolia test network
deployment_block = 21000000       # optional: the block the contract was deployed in, which makes reading its history much quicker

[recover]                         # optional
data_dir = "recovery-data"        # the command's working state
out_dir = "recovered"             # where the recovered files go

[[sources]]                       # tried in order, add as many as you like
type = "beacon"                   # a beacon node only holds recent blobs, about 18 days
endpoints = ["https://ethereum-beacon-api.publicnode.com"]

[[sources]]
type = "beacon"                   # Pinax: beacon-shaped archive with every blob since blobs began
endpoints = ["https://eth.blobs.pinax.network"]

[[sources]]
type = "blob-archiver"            # BNB Greenfield Blob Hub: another archive back to the start, mainnet only
url = "https://gnfd-blobhub.bnbchain.org"

[[sources]]
type = "blockscout"               # Blockscout archives every blob, a week or two after inclusion (eth-sepolia.blockscout.com for Sepolia)
url = "https://eth.blockscout.com"

[[sources]]
type = "blobscan"                 # Blobscan's archive, pinned on IPFS (api.sepolia.blobscan.com for Sepolia)
url = "https://api.blobscan.com"

[[sources]]
type = "ipfs"                     # copies pinned on IPFS, found through the contract; needs a Kubo node
endpoints = ["http://127.0.0.1:5001"]
```

```
uv run loculus-eternal recover --config loculus-eternal.toml
```

With a config file, only the sources written in it are asked, in the order written. The
public archives the short form knows are not added, so list every source you want. Leave the
IPFS source out if you have no Kubo node.

The file takes the place of the contract address, `--rpc` and the flags in the table above;
the command refuses a mix of the two forms. The config file used for uploading works here as
it is.

### What you get

The dataset lands in `recovered/`, one file per organism in [NDJSON](https://github.com/ndjson/ndjson-spec)
(one JSON object per line, in the same shape as the Loculus backend's released-data feed) plus
a `recovery-report.json`. The command exits 0 only when every blob was found and every file
matches the publisher's digest. `recovery-data/` is the command's working state: the verified
blobs, the blob list, and `missing.json` listing anything it could not get and every source it
tried. It is safe to interrupt and run again, it picks up where it left off.

## Health check

For anyone to run. No key and no wallet. You'll need:

- [uv](https://docs.astral.sh/uv/)
- an Ethereum RPC endpoint
- the same config file as for [recovering](#recovering): the contract and the blob sources to check

```
uv run loculus-eternal health --config loculus-eternal.toml
```

Opens a page at <http://127.0.0.1:8765> that checks the contract, fetches every blob from
every source, and answers one question: "is the dataset still recoverable?" Add `--once` to
print the result as JSON instead, for scripts.

## FAQ

### What's Ethereum?  What's a blockchain?  Why would I want this?

Reasonable questions!  "Blockchain" is a bit of a buzzword term.

A blockchain is essentially a database kept by thousands of independent computers that all check each
other's work. Once something is written into it, nobody can change or delete it. That is exactly the property a backup wants and that ordinary
hosting cannot give. A server can be switched off, a bucket can be deleted, a maintainer can
leave, but a hash written into Ethereum in 2026 is still there, unchanged, for as long as
Ethereum runs.

[Ethereum](https://ethereum.org/en/what-is-ethereum/) is the largest and most secure blockchain and allows for
general-purpose programs on it. It has run without interruption since 2015, and its
[blobs](#whats-a-blob) give it a cheap lane for bulk data. Using it here gives three things. A record of every published entry that
no one can alter. A way for anyone to prove a copy of the data is genuine. And copies spread
across parties who do not know each other, so the dataset outlives its publisher.

### What's a blob?

A blob is a 128 KB chunk of data attached to an Ethereum transaction. Ethereum keeps the
bytes for about eighteen days and keeps the blob's hash forever. Blobs were added in 2024
([EIP-4844](https://eips.ethereum.org/EIPS/eip-4844), the "proto-danksharding" upgrade) as a cheaper data storage.   Loculus Eternal uses them as its publication lane: the dataset is
split into blobs, each blob's hash is recorded in the contract, and anyone holding the bytes
can prove they are the ones that were published. More on
[ethereum.org](https://ethereum.org/en/roadmap/danksharding/).

### Who's storing the data?

- **Ethereum itself**, for about eighteen days after each upload, on every consensus node.
- **Blob archives** such as [Blobscan](https://blobscan.com), which keep blobs past that
  window and serve them by hash. (See [What's a blob?](#whats-a-blob).)
- **IPFS** (if enabled), where the maintainer's nodes pin a copy of every blob and a snapshot of the
  dataset, and anyone else may pin them too.
- **Anyone who ever ran `recover`**, since the verified blobs stay in their `recovery-data/`
  and can be offered as a source to others.

The hashes in the contract are what make all of these interchangeable: a copy from any of
them is checked against the chain before it is trusted. The data is lost only if every one of
them loses the same bytes.

### How can I check if a dataset is still recoverable?

Use the [health check](#health-check)!

### How much does this cost?

For the [Pathoplexus](https://pathoplexus.org/) dataset, measured in 2026: about 15 GB of released data compresses to under 50 MB, which is about 375 blobs in 63 transactions.

At the usual blob price of well under 0.1 gwei, the whole thing costs a few
hundredths of an ETH, mostly ordinary transaction fees: tens of dollars. At 1 gwei (a busy
period) about 0.05 ETH. The upload command shows the live price before sending, and
nothing about a backup is urgent, so the maintainer can wait for a quiet day.

Each later upload publishes only the new entries, so it costs a fraction of the initial upload.

### What can the publisher change in the contract?

Very little, on purpose. There is no upgrade, no pause and no delete, so a published blob is in
the record for good. The publisher wallet can do exactly three things, each a single call made
with Foundry's `cast` and the private key in the environment.

- **Hand over to a new wallet**, for a team change or to retire a key before it leaks. From the
  current wallet:

  ```
  cast send 0x…contract… "setPublisher(address)" 0x…new wallet address… \
    --rpc-url "https://your-ethereum-rpc" --private-key "$LOCULUS_ETERNAL_PUBLISHER_PRIVATE_KEY"
  ```

  The old wallet loses access at once. Export the new wallet's private key before the next
  upload. This does not help after a theft, since whoever holds the key can hand over first.
- **Re-point the IPFS snapshot**, with `setAppPointer(string)` and a CID, if the snapshot the
  contract names was lost and you pinned a new one. An upload that pins to IPFS sets it anyway.
- **Leave a breadcrumb to a replacement contract**, once, ever, with `setSuccessor(address)`.
  The health check reports it. Nothing follows it automatically. The old contract keeps
  serving its data, and `recover` still works against it.

If the private key is lost, nothing more can be published to that contract, but everything in
it stays recoverable forever. Deploy a new contract and upload the dataset to it afresh.

### What does the data look like on-chain?

The published entries are written as one canonical JSON line each, concatenated in a fixed
order and compressed with zstd. Aligned sequences of one organism are nearly identical to
each other, so the compression ratio is over 300 to 1: 15 GB of feed becomes under 50 MB of
blobs. No compression dictionary is used; each batch stands on its own, so a reader needs
nothing but the blobs. Batches are self-describing: every batch carries a header, a manifest
with the digest of every file it produces, and now and then an index so a reader need not
replay the whole stream. Nothing is ever deleted. An entry that leaves the database stays in
the blobs forever, but a withdrawal record tells every `recover` to leave it out of the files
it produces; if the entry comes back, a reinstatement record puts it in again.

## License

AGPL-3.0-only. See [LICENSE](LICENSE).
