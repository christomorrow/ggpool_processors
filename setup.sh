#!/bin/bash
#  Script to setup machine to run pool processors.
#
#  To run:
#  ./setup.sh prereq mainnet
#
#  Only needed for nodes or wallets service.
#  ./setup.sh blockchain mainnet 1.3.5
#
#  Install ggpool_processors from local source:
#  ./setup.sh ggpool mainnet
#  Install ggpool_processors from Git:
#  ./setup.sh ggpool mainnet latest

LOCAL_SRC_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"
NODE_DB_HOST=172.26.15.219  # pool_node_us1_vm2

# Exit when any command fails.
set -e

cd $LOCAL_SRC_DIR

all_args=("$@")
command=$1
command_args=("${all_args[@]:1}")
echo -e "Executing command: ${command} ${command_args[@]}"

blockchain_net=$2
if [ "$blockchain_net" != "mainnet" ] && [ "$blockchain_net" != "testnet7" ]; then
    echo "Must enter 'mainnet' or 'testnet7'."  && exit 1
fi

function prereq {
    echo "Updating app."
    # Reset packages.
    sudo rm -rf /var/lib/apt/lists/*
    sudo rm -rf /etc/apt/sources.list.d/*
    sudo apt-get update
    sudo apt-get upgrade
    sudo apt install python3.8-venv
    sudo apt-get install python3-dev build-essential gcc libpq-dev

    # We don't build on VM.
    #curl -sL https://deb.nodesource.com/setup_14.x | sudo bash -
    #sudo apt -y install nodejs

    #apt-get install build-essential libssl-dev libffi-dev python-dev
    echo "Adding pool.sh to path."
    chmod +x pool.sh
    echo "PATH=\$PATH:$LOCAL_SRC_DIR/" >> ~/.profile
    if [ "$blockchain_net" == "testnet7" ]; then
        echo "export CHIA_ROOT=~/.chia/$blockchain_net" >> ~/.profile
    fi
    source ~/.profile

    # Add swap file.
    sudo fallocate -l 4G /swapfile && sudo chmod 600 /swapfile && sudo mkswap /swapfile \
    && sudo swapon /swapfile && echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab && free -h
}

function blockchain {
    source ~/.profile
    local release=${command_args[1]}
    if [ -z "$release" ]; then
        echo "Expect a release for blockchain."  && exit 1
    fi
    chmod +x ./scripts/install_chia-blockchain.sh
    ./scripts/install_chia-blockchain.sh "$release"
    sudo scp -r -i ~/.ssh/id_rsa ubuntu@"$NODE_DB_HOST":~/.chia/mainnet/config/ssl ~/.chia/mainnet/config/
    sudo chown -R ubuntu:ubuntu ~/.chia/mainnet/config/ssl
}

function ggpool {
    eval `ssh-agent -s`
    chmod 700 -R ~/.ssh
    # Make sure to copy these two files to remote machine.
    ssh-add ~/.ssh/ggpool_processors
    ssh-add ~/.ssh/ggpool_frontend

    local ggpool_processor_release=${command_args[1]}
    chmod +x ./scripts/install_ggpool_processors.sh
    ./scripts/install_ggpool_processors.sh "$ggpool_processor_release"
    echo "
    [Unit]
    Description=Run pool process
    [Service]
    Type=simple
    User=ubuntu
    ExecStart=/bin/bash -c 'source /home/ubuntu/.profile && /home/ubuntu/ggpool_processors/pool.sh launcher start'
    ExecStartPre=/bin/sleep 5
    [Install]
    WantedBy=multi-user.target" | sudo tee /etc/systemd/system/pool.service
    echo "Enable and start pool processors: "
    echo "sudo systemctl enable pool.service"
    echo "sudo systemctl start pool"
}


$command
