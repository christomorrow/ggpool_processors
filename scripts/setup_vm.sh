#!/bin/bash
#  Script to start pool processes.
#
#  Example:
#  pool.sh payment start
#  pool.sh node start

LOCAL_SRC_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"
export CHIA_ROOT=~/.chia/testnet7
CHIA_BLOCKCHAIN_PATH=~/chia-blockchain

# Exit when any command fails.
set -e

cd $LOCAL_SRC_DIR

ensure_command () {
  if command -v "$1" 1>/dev/null 2>&1; then
    return 0
  else
    echo "$1 is not installed. Please install it to proceed." 1>&2
    exit 1
  fi
}
ensure_command "ls"

usage() {
  echo "usage: $(basename $0) [command] [args]"
}

all_args=("$@")
command=$1
command_args=("${all_args[@]:1}")
echo -e "Executing command: ${command} ${command_args[@]}"


function node {



}

$command
