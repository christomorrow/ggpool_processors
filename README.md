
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
