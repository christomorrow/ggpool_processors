"# ggpool_processors"

TODO: Write this.

# INSTALL BLOCK-CHAIN

cd chia-blockchain
sh install.sh
. ./activate

# INSTALL POOL PROCESSORS

cd ggpool_processors
python3 -m venv ./venv
source ./venv/bin/activate
pip install --upgrade pip
pip install ../chia-blockchain/
pip install -r requirements.txt
