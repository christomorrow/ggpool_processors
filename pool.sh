#!/bin/bash
#  Script to start pool processes.
#
#  Example:
#  pool.sh payment start
#  pool.sh node start

LOCAL_SRC_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"
CHIA_BLOCKCHAIN_PATH=~/chia-blockchain
WALLET_ID_STAGING=3844841818
WALLET_ID_PROD=4231099202
NODE_DB_HOST="ubuntu@172.26.9.181" # pool_service vm.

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
  echo "test                         Execute a test"
  echo "    [pool.store.mysql_store_stress_test MysqlStoreStressTest.test_insert_testdata] Python test path"
  echo "    [tests.node_test]"
  echo "db                           MySQL commands."
  echo "    [create_table|create_db|simple_connect]    Program args."
  echo "    [clear_tables]           Whether to clear all table data."
}

all_args=("$@")
command=$1
command_args=("${all_args[@]:1}")

if [[ -z "${CHIA_ROOT}" ]]; then
  echo "Expect environment variable CHIA_ROOT to be set to either '~/.chia/mainnet' or '~/.chia/testnet7'." && exit 1
fi
echo "Using ${CHIA_ROOT}"

echo -e "Executing command: ${command} ${command_args[@]}"

function run_program {
    local bin_name=$1
    local arg=$2
    local arg2=$3
    if [ -z "$arg" ]; then
        arg="start"
    fi
    if [ "$arg" == "start" ]; then
        if _is_py_process_running "$bin_name"; then
            echo "$bin_name is already running..."
            return
        fi
    elif [ "$arg" == "stop" ]; then
        if _is_py_process_running "$bin_name"; then
            pgrep -af $bin_name | tail -1 | awk {'print $1'} | sudo xargs kill -SIGTERM
        fi
        while _is_py_process_running "$bin_name";
        do
            echo "Waiting for process to exit..." && sleep 3
        done
        return
    elif [ "$arg" == "restart" ]; then
        if _is_py_process_running "$bin_name"; then
            pgrep -af $bin_name | tail -1 | awk {'print $1'} | sudo xargs kill -SIGTERM
        fi
        while _is_py_process_running "$bin_name";
        do
            echo "Waiting for process to exit..." && sleep 3
        done
    else
       echo "Uknown args." && exit
    fi
    ./venv/bin/python -m "$bin_name" "$arg2" &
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

function service {
    run_program "pool.pool_service" "${command_args[0]}" "${command_args[1]}"
}

function test {
    if [ -z "${command_args[1]}" ]; then
        ./venv/bin/python -m "${command_args[0]}"
    elif [ -z "${command_args[2]}" ]; then
        ./venv/bin/python -m "${command_args[0]}" "${command_args[1]}"
    elif [ -z "${command_args[3]}" ]; then
          ./venv/bin/python -m "${command_args[0]}" "${command_args[1]}" "${command_args[2]}"
    fi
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

function api_server {
    pushd ~/ggpool_api_server
    ./venv/bin/python -m server.api_server
    popd
}

function launcher {
    local bin_name="pool.launcher"
    local arg=${command_args[0]}
    local arg2=${command_args[1]}

    if [ -z "$arg" ]; then
        arg="start"
    fi
    if [ "$arg" == "start" ]; then
        if _is_py_process_running "$bin_name"; then
            echo "$bin_name is already running..."
            return
        fi
    elif [ "$arg" == "stop" ]; then
        if _is_py_process_running "$bin_name"; then
            pgrep -af $bin_name | tail -1 | awk {'print $1'} | sudo xargs kill -SIGTERM
        fi
        while _is_py_process_running "$bin_name";
        do
            echo "Waiting for process to exit..." && sleep 3
        done
        return
      elif [ "$arg" == "kill" ]; then
          if _is_py_process_running "$bin_name"; then
              pgrep -af $bin_name | tail -1 | awk {'print $1'} | sudo xargs kill -SIGKILL
          fi
          while _is_py_process_running "$bin_name";
          do
              echo "Waiting for process to exit..." && sleep 3
          done
          return
      fi
    ./venv/bin/python -m "${bin_name}" "${arg2}"
    _check_and_update
}

function node {
    if [[ "${CHIA_ROOT}" == *"testnet"* ]]; then
        local wallet_id="$WALLET_ID_STAGING"
    else
        local wallet_id="$WALLET_ID_PROD"
    fi
    local arg="${command_args[0]}"
    cd "${CHIA_BLOCKCHAIN_PATH}"
    . ./activate
    if [ "$CHIA_ROOT" == *"testnet"* ]; then
        chia configure -t true
    fi
    if [ "$arg" == "start" ]; then
        chia init --fix-ssl-permissions
        chia start wallet
    elif [ "$arg" == "stop" ]; then
        chia stop -d all
    elif [ "$arg" == "status" ]; then
        chia show -s
        chia wallet show -f ${wallet_id}
    fi
    deactivate
}

# Delete local node db and copy a source node db.
function clone_node {
    # TODO: Also initialize node/wallet.
    node stop
    rm -rf ~/.chia
    mkdir ~/.chia
    sudo scp -r -i ~/.ssh/id_rsa "$NODE_DB_HOST":~/.chia ~/
}

function kill {
    # For launcher use kill pool.launcher
    local bin_name="${command_args[0]}"
    # Do twice.
    pgrep -af $bin_name | tail -1 | awk {'print $1'} | sudo xargs kill -SIGKILL
    pgrep -af $bin_name | tail -1 | awk {'print $1'} | sudo xargs kill -SIGKILL
}

function stop {
    server "stop"
    partial "stop"
    reward "stop"
    payment "stop"
    service "stop"
    launcher "stop"
}

function all {
    server
    payment
    reward
    partial
}

# Check ~/ directory for any .update file and run self-update. .update file contains the new version
# string to update the src to.
function _check_and_update {
    if [ $(find ~/ -type f -name "*.update" | wc -l) == "0" ]; then
        return
    fi
    for update_fname in $HOME/*.update
    do
         new_version=$(cat "$update_fname")
         project=$(basename "$update_fname" .update)  # Remove extension.
         project_dir="$HOME/$project"
         # If there's a install script, execute it.
         if [ -f "scripts/install_$project".sh ]; then
              chmod +x ./"scripts/install_$project".sh
              ./"scripts/install_$project".sh "$new_version"
         fi
         local updated_version=$(git --git-dir="$project_dir/.git" describe --tags)
         [ "$updated_version" == "$new_version" ] || (echo "Failed to install: $updated_version != $new_version" && exit 1)
         echo "Updated $project to $updated_version."
         rm "$update_fname"
    done
    # Exit and relaunch this script.
    echo "Relaunching in 5 seconds..."
    sleep 5  # Avoid tight loop.
    local script_path=$(readlink -f "$0")
    exec "$script_path" "${command} ${command_args[@]}"
}

function _is_py_process_running {
    local bin_name=$1
    if pgrep -af python | grep -q $bin_name; then
        true; return
    fi
    false; return
}


$command
