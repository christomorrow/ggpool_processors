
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
