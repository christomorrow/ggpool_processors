r"""

C:\Users\chris\venv\Scripts\python -m tests.reset_user_password 2342343
"""

import time
import pprint
import asyncio
import os
import yaml
import argparse
from uuid import uuid4

from pool.store.api_store import ApiStore


async def reset_user_password(launcher_id):
    with open(os.getcwd() + "/config.yaml") as f:
        pool_config: Dict = yaml.safe_load(f)

    store = ApiStore()
    await store.connect(pool_config["database_host"], db_name="chia_staging", enable_ssl=False)

    default_password = str(uuid4())
    await store.reset_account_password(launcher_id, default_password)
    print("Resetted launcher_id %s password to: %s" % (launcher_id, default_password))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Reset user password')
    parser.add_argument('launcher_id', type=str, help='Reset')
    args = parser.parse_args()
    if not args.launcher_id:
        raise Exception("No farmer id provided.")

    asyncio.run(reset_user_password(args.launcher_id))
