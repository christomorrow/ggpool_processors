#!/bin/bash
#  Script to checkout and install ggpool_processors.
#  This will be installed in home directory.
#
#  Requires local rsa.pub key must be added to GitHub:
#  ssh-keygen -t ed25519 -C "cphan408@gmail.com"
#  ssh-add ~/.ssh/rsa_key.pub
#  Add PUB key to https://github.com/christomorrow/ggpool_processors/settings/keys

PROJECT_DIR="/var/www/ggpool.org/html/static"
GITHUB_PROJECT="git@github.com:christomorrow/ggpool_frontend.git"

# Exit when any command fails.
set -e

release=$1

if [ ! -f ~/.ssh/ggpool_frontend ]; then
    echo "ssh key ~/.ssh/ggpool_frontend not found." && exit 1
fi
if [ -z "$release" ] || [ "$release" = "latest" ]; then
    release="master"
fi
# Install in home directory.
pushd ~/

echo "Checking out source."
work_dir=$(mktemp -d)

git clone "$GITHUB_PROJECT" --config core.sshCommand="ssh -i ~/.ssh/ggpool_frontend" --branch "$release" "$work_dir"

shopt -s dotglob nullglob  # Also move hidden files.
if [ -d "$PROJECT_DIR" ]; then
    # Delete all files/folders except "env" and newly checked out src folder.
    #find "$PROJECT_DIR" -maxdepth 1 -not -path "$PROJECT_DIR/venv" -not -path "$PROJECT_DIR" -print0 | xargs -0 sudo rm -rf
    sudo rm -rf "$PROJECT_DIR"/*
fi
mkdir -p "$PROJECT_DIR"

echo "Building."
pushd "$work_dir"
echo n | npm install -g --silent @angular/cli
npm run build
# Delete old artifacts if they exist
rm -rf /var/www/ggpool.org/html/static
cp -r dist /var/www/ggpool.org/html/static
rm -rf "$work_dir"
popd

echo "Succesfully installed ggpool_frontend."
