
# Install pool processors
Checkout the main branch of chia-blockchain, and install it. Checkout this repo in another directory next to (not inside) ggpool_processors.  
```
git clone https://github.com/Chia-Network/chia-blockchain.git --branch 1.2.11
cd ggpool_processors
python3 -m venv ./venv
source ./venv/bin/activate
pip install --upgrade pip
pip install ../chia-blockchain/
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

The Discord integration tests send real messages. They skip unless you supply `GGPOOL_TEST_DISCORD_WEBHOOK` for the webhook test or both `GGPOOL_TEST_DISCORD_BOT_TOKEN` and `GGPOOL_TEST_DISCORD_USER` for the direct message test.

## Run
### Linux
```
./venv/bin/python -m pool.api_server
```

### Windows
```
.\venv\Scripts\python -m pool.api_server
```

### Windows PowerShell
To enable script execution permission; as admin execute:
```
Set-ExecutionPolicy RemoteSigned
```
Install requirements
```
cd ggpool_processors  
python -m venv ./venv
.\venv\Scripts\activate.ps1
python -m pip install --upgrade pip
pip install ../chia-blockchain/
pip install -r requirements.txt
```

### Run pyflakes
```
pip install --upgrade pyflakes
find . -name "*.py" -exec python3 -m pyflakes {} \; | grep undefined
```
