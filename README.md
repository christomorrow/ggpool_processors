
# Install block-chain

```
cd chia-blockchain
sh install.sh
. ./activate
```

# Install pool processors
```
cd ggpool_processors  
python3 -m venv ./venv  
source ./venv/bin/activate  
pip install --upgrade pip  
pip install ../chia-blockchain/  
pip install -r requirements.txt  
```

# Run pyflakes
```
pip install --upgrade pyflakes
find . -name "*.py" -exec python3 -m pyflakes {} \; | grep undefined
```

# API Server

## Install
### Linux
```
cd ggpool_processors  
python3 -m venv ./venv
source ./venv/bin/activate  
pip install --upgrade pip  
pip install -r requirements.txt  
```

### Windows PowerShell
To enable script execution permission; as admin execute:
```
Set-ExecutionPolicy RemoteSigned
```
Install requirements
```
cd ggpool_api_server  
python -m venv ./venv
.\venv\Scripts\activate.ps1
python -m pip install --upgrade pip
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
