"""Utilities for checking for source code updates."""

import subprocess
import os
import logging
import socket
from typing import List
import asyncio


async def get_current_version(project: str) -> str:
    """Get current version of GitHub |project|.

    This assume project is located in home directory.
    """
    hostname = socket.gethostname()
    project_path = os.path.join(os.path.expanduser('~'), project)
    current_version = await _run_command("git --git-dir=%s/.git describe --tags" % project_path)
    if not current_version.strip():
        logging.error("Unable to fetch current source version.")
        return "unknown"
    return current_version


def mark_project_for_update(project: str, new_version: str):
    """Create a ~/<project_name>.update file storing the version number to be upgraded to.

    This file will be read by pool.sh to run self-update.
    """
    project_path = os.path.join(os.path.expanduser('~'), project)
    with open(project_path + ".update", 'w+') as fp:
      fp.write(new_version)


async def _run_command(cmd, cwd=None) -> str:
    cmd = cmd if type(cmd) == 'str' else cmd.split()
    proc = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, cwd=cwd)
    data = await proc.stdout.readline()
    line = data.decode('ascii').rstrip()
    await proc.wait()
    return line


def main():
    # Simple test.
    loop = asyncio.get_event_loop()
    result = loop.run_until_complete(get_current_version("ggpool_processors"))
    print(result)


if __name__ == "__main__":
    main()
