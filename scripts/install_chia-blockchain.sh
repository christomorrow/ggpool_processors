#!/bin/bash
#  Script to checkout and install chia-blockchain.
#  This will be installed in home directory.

BLOCKCHAIN_PATH="$HOME/chia-blockchain"
GITHUB_PROJECT="https://github.com/Chia-Network/chia-blockchain.git"

# Exit when any command fails.
set -e

release=$1
net_version=$2

if [ -z "$release" ]; then
    echo "Requires a chia-blockchain release version."
fi
if [ "${MACHINE_TYPE}" == "prod" ]; then
    export CHIA_ROOT=/home/ubuntu/.chia/mainnet
else
    export CHIA_ROOT=/home/ubuntu/.chia/testnet7
fi

CHIA_ROOT="$HOME/.chia/$net_type"

if [ -d "$BLOCKCHAIN_PATH" ]; then
    pushd "$BLOCKCHAIN_PATH"
    set +e
    . ./activate
    export CHIA_ROOT=${CHIA_ROOT}
    chia configure -t true
    chia stop -d all
    sudo rm -rf "$BLOCKCHAIN_PATH"
    set -e
    popd
fi

# Clone to home directory.
pushd ~/
git clone "$GITHUB_PROJECT" --branch "$release"
current_version=$(git --git-dir="$BLOCKCHAIN_PATH"/.git describe --tags)
[ "$current_version" == "$release" ] || (echo "Unexpected version number: $current_version != $release" && exit 1)

# Continue with installation.
cd "$BLOCKCHAIN_PATH"
sudo sh install.sh
. ./activate
export CHIA_ROOT=${CHIA_ROOT}
chia init --fix-ssl-permissions
chia configure -t true
deactivate
popd
echo "Succesfully installed chia-blockchain."
