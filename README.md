
# Install pool processors
Checkout the main branch of chia-blockchain, and install it. Checkout this repo in another directory next to (not inside) ggpool_processors.  
```
git clone https://github.com/Chia-Network/chia-blockchain.git --branch 1.2.11
cd ggpool_processors
python3 -m venv ./venv
source ./venv/bin/activate
pip install --upgrade pip
pip install ../chia-blockchain/
pip install discord.py==1.7.3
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
C:\Users\chris\venv\Scripts\python -m pool.api_server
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
pip install discord.py==1.7.3
pip install -r requirements.txt
```

### Run pyflakes
```
pip install --upgrade pyflakes
find . -name "*.py" -exec python3 -m pyflakes {} \; | grep undefined
```


### Api Server Tests

```
http://localhost:4200/api/redirect_login?launcher_id=20708ff7c8b109080e0de56621361f2a3766ee5d2247e57fbbc1778cf4dc7173&authentication_token=5484972&signature=93f3091a58478f9248760a86523c52599bb155fd3a22d52699b3ca5ee76969ab8c0f1b5ecc284f63368af89ba8e156da0a2d35cfe3e4b690678b5912f6748ed1a4161463422d9b88f2bc1235ed95eb5eda6f354af9007754cf410b3ce3aaa904
```
Note: redirecting to farmer's page does not work locally; instead, click search and enter launcher_id.
