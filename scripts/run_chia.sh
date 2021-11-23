#!/bin/bash
#  Script to launcher Chia testnet GUI.

LOCAL_SRC_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"
BLOCKCHAIN_PATH=~/chia-blockchain

# Exit when any command fails.
set -e

cd $LOCAL_SRC_DIR

# Enable vmware folder mount.
sudo vmhgfs-fuse .host:/ /mnt/hgfs/ -o allow_other -o uid=1000 || true

# Launch Chia GUI.
cd "${BLOCKCHAIN_PATH}"
. ./activate
export CHIA_ROOT=~/.chia/testnet7
chia configure -t true
chia stop -d all  || true
cd chia-blockchain-gui
npm run electron &
