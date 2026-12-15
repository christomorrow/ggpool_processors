# GG Pool backend

GG Pool lets Chia farmers share block rewards. A farmer can earn XCH for contributing storage to the pool even if another member finds the block. These Python services measure each farm's contribution, claim the pool's share of block rewards, and pay farmers through the Chia wallet.

The [GG Pool dashboard](https://github.com/christomorrow/ggpool_frontend) shows farmers how their harvesters are performing, what they earned from each block, and which payouts have reached their wallets.

## How a contribution becomes a payout

1. A farmer's Chia client sends signed proofs of space, called *partials*, to the [pool server](pool/pool_server.py). The server checks the signature, proof, difficulty, and arrival time.
2. The [partial processor](pool/partial_processor.py) checks the chain and the farmer's pool membership, rejects duplicates, and credits each valid partial with **points** based on its difficulty.
3. The [reward processor](pool/reward_processor.py) finds and claims the pool's portion of confirmed **block rewards**. The partial processor divides each reward according to each farmer's share of points in a rolling time window. It applies fees and discounts, then credits each farmer's unpaid balance.
4. The [payment processor](pool/payment_processor.py) batches balances that meet the **payout threshold**, submits transactions through the Chia wallet, and tracks confirmations.

For example, a farm with 2% of the points in the window earns roughly 2% of the pool's portion of that block before fees. Several block rewards can contribute to one wallet payout.

## How the dashboard gets its data

The [pool service](pool/pool_service.py) calculates netspace, harvester health, farmer statistics, and leaderboard rankings. It stores the results in MySQL. The [dashboard API](pool/api_server.py) serves that data under `/api/` and handles account settings and payout exports.

Chia clients submit partials to `POST /partial` on the pool server. When a farmer opens their farm in the dashboard, the browser requests `GET /api/farmer_info?launcher_id=<launcher_id>` from the dashboard API.

## Install dependencies

These are the project's original development instructions for Chia `1.2.11`. Start in the parent directory of `ggpool_processors` so the two repositories sit side by side.

```sh
git clone https://github.com/Chia-Network/chia-blockchain.git --branch 1.2.11
```

### Linux

```sh
cd ggpool_processors
python3 -m venv ./venv
source ./venv/bin/activate
pip install --upgrade pip
pip install ../chia-blockchain/
pip install discord.py==1.7.3
pip install -r requirements.txt
```

### Windows PowerShell

```powershell
cd ggpool_processors
python -m venv ./venv
.\venv\Scripts\activate.ps1
python -m pip install --upgrade pip
pip install ../chia-blockchain/
pip install discord.py==1.7.3
pip install -r requirements.txt
```

## Runtime secrets

Set `GGPOOL_SESSION_KEY` before starting the dashboard API. Generate 32 random bytes once per deployment (for example, with `secrets.token_hex(32)` in Python). Store the resulting 64 hex characters in your secret manager and supply the same value to each API instance. Changing this key invalidates existing sessions.

Keep wallet private keys and recovery phrases outside the repository. The wallet examples in [TESTWALLETS.md](TESTWALLETS.md) use placeholders.

| Environment variable | Used by |
| --- | --- |
| `GGPOOL_CMC_API_KEY` | CoinMarketCap price updates |
| `GGPOOL_LOKI_PASSWORD` | Remote logging to Loki |
| `GGPOOL_SAMPLE_DB_HOST` | Staging database hostname for the standalone MySQL example |
| `GGPOOL_SAMPLE_DB_PASSWORD` | Staging database password for the standalone MySQL example |
| `GGPOOL_DISCORD_WEBHOOK` | Discord block notifications |
| `GGPOOL_DISCORD_BOT_TOKEN` | Discord direct messages |
| `GGPOOL_DISCORD_STAGING_WEBHOOK` | Block notifications outside production |

The Discord integration tests send real messages. They skip unless you supply `GGPOOL_TEST_DISCORD_WEBHOOK` for the webhook test or both `GGPOOL_TEST_DISCORD_BOT_TOKEN` and `GGPOOL_TEST_DISCORD_USER` for the direct message test.

## Run the dashboard API

The API reads `config.yaml` from the repository root and loads pool settings from MySQL. The default `test` mode expects an initialized `chia_staging` database with pool configuration and data. For local development, set the API to listen on `http://localhost:8080` to match the dashboard.

The commands below start only the dashboard API. Running the full pool also requires the pool server, background processors, and RPC connections to a Chia full node and wallet.

### Linux

```sh
./venv/bin/python -m pool.api_server
```

### Windows

```powershell
.\venv\Scripts\python -m pool.api_server
```

### Check the connection

Open [the pool info endpoint](http://localhost:8080/api/pool_info) to check that the API returns pool data. To inspect a farm, start the [dashboard](https://github.com/christomorrow/ggpool_frontend), open [http://localhost:4200](http://localhost:4200), and search for a launcher ID from your development database.

## Run Pyflakes

```sh
pip install --upgrade pyflakes
find . -name "*.py" -exec python3 -m pyflakes {} \; | grep undefined
```

## Protocol reference

GG Pool builds on the [Chia pool reference implementation](REFERENCE.md). See the [pooling protocol specification](SPECIFICATION.md) for the messages exchanged between Chia clients and the pool server.
