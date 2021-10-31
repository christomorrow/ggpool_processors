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
if [[ -z "${CHIA_ROOT}" ]]; then
  echo "Expect environment variable CHIA_ROOT to be set to either '~/.chia/mainnet' or '~/.chia/testnet7'." && exit 1
fi


if [ -d "$BLOCKCHAIN_PATH" ]; then
    pushd "$BLOCKCHAIN_PATH"
    set +e
    . ./activate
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
chia init --fix-ssl-permissions
chia configure -t true
deactivate
popd
echo "Succesfully installed chia-blockchain."
