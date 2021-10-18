#!/bin/bash
#  Script to start pool processes.
#
#  Example:
#  pool.sh payment start
#  pool.sh node start

LOCAL_SRC_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"
CHIA_ROOT=~/.chia/testnet7
CHIA_BLOCKCHAIN_PATH=~/chia-blockchain
WALLET_ID=3844841818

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
  echo "server                       Run pool_server.py"
  echo "    [start|stop|restart]     Program args."
  echo "    [--mode=[test]]     Program args."
  echo "payment                      Run pool_server.py"
  echo "    [start|stop|restart]     Program args."
  echo "partial                      Run pool_server.py"
  echo "    [start|stop|restart]     Program args."
  echo "reward                       Run pool_server.py"
  echo "    [start|stop|restart]     Program args."
  echo "test                         Run pool_server.py"
  echo "    [pool.store.mysql_store_stress_test MysqlStoreStressTest.test_insert_testdata]     Python test path"
  echo "db                           MySQL commands."
  echo "    [create_table|create_db|simple_connect]    Program args."
  echo "    [clear_tables]           Whether to clear all table data."
}

all_args=("$@")
command=$1
command_args=("${all_args[@]:1}")
echo -e "Executing command: ${command} ${command_args[@]}"

function run_program {
    local bin_name=$1
    local arg=$2
    local arg2=$3
    if [ -z "$arg" ]; then
        arg="start"
    fi
    if [ "$arg" == "start" ]; then
        if pgrep -af python | grep -q  $bin_name; then
            echo "$bin_name is already running..."
            return
        fi
    elif [ "$arg" == "stop" ]; then
        local output=$(pgrep -af "$bin_name")
        if ! [ -z "$output" ] ; then
            pgrep -af $bin_name | tail -1 | awk {'print $1'} | sudo xargs kill -SIGTERM
        fi
        return
    elif [ "$arg" == "restart" ]; then
        local output=$(pgrep -af "$bin_name")
        if ! [ -z "$output" ] ; then
            pgrep -af $bin_name | tail -1 | awk {'print $1'} | sudo xargs kill -SIGTERM
        fi
    else
       echo "Uknown args." && exit
    fi
    sudo CHIA_ROOT="$CHIA_ROOT" ./venv/bin/python -m "$bin_name" "$arg2" &
}

function server {
    run_program "pool.pool_server" "${command_args[0]}" "${command_args[1]}"
}

function payment {
    run_program "pool.payment_processor" "${command_args[0]}" "${command_args[1]}"
}

function reward {
    run_program "pool.reward_processor" "${command_args[0]}" "${command_args[1]}"
}

function partial {
    run_program "pool.partial_processor" "${command_args[0]}" "${command_args[1]}"
}

function test {
    ./venv/bin/python -m "${command_args[0]}" "${command_args[1]}"
}

function db {
    local table_cmd=${command_args[0]}
    local table_opt=${command_args[1]}
    if [ -z "$table_opt" ]; then
        ./venv/bin/python -m pool.store.mysql_store_create "$table_cmd"
    else
        ./venv/bin/python -m pool.store.mysql_store_create "$table_cmd" "$table_opt"
    fi
}

function launcher {
    local bin_name="pool.launcher"
    local arg=${command_args[0]}
    local arg2=${command_args[1]}
    if [ -z "$arg" ]; then
        arg="start"
    fi
    if [ "$arg" == "start" ]; then
        if pgrep -af python | grep -q  $bin_name; then
            echo "$bin_name is already running..."
            return
        fi
    elif [ "$arg" == "stop" ]; then
        local output=$(pgrep -af "$bin_name")
        if ! [ -z "$output" ] ; then
            pgrep -af $bin_name | tail -1 | awk {'print $1'} | sudo xargs kill -SIGTERM
        fi
        return
    fi
    ./venv/bin/python -m "${bin_name}" "${arg2}"
}

function activate () {
  cd "${CHIA_BLOCKCHAIN_PATH}"
  . ./activate
  export CHIA_ROOT=${CHIA_ROOT}
  chia configure -t true
}

function node {
    local arg="${command_args[0]}"
    cd "${CHIA_BLOCKCHAIN_PATH}"
    . ./activate
    export CHIA_ROOT=${CHIA_ROOT}
    chia configure -t true
    if [ "$arg" == "start" ]; then
        chia init --fix-ssl-permissions
        chia start wallet
    elif [ "$arg" == "stop" ]; then
        chia stop -d all
    elif [ "$arg" == "status" ]; then
        chia show -s
        chia wallet show -f ${WALLET_ID}
    fi
}

function all {
    server
    payment
    reward
    partial
}

function status {
    pgrep -af "./venv/bin/python"
}

$command
