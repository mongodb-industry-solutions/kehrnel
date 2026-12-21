"""Initialize only the disposable localhost CI replica set (bounded startup)."""

import time
from pymongo import MongoClient
from pymongo.errors import PyMongoError

client = MongoClient(
    "mongodb://127.0.0.1:27017/?directConnection=true", serverSelectionTimeoutMS=500
)
deadline = time.monotonic() + 45
while time.monotonic() < deadline:
    try:
        client.admin.command("ping")
        break
    except PyMongoError:
        time.sleep(0.5)
else:
    raise RuntimeError("Disposable MongoDB failed to start")
client.admin.command(
    "replSetInitiate",
    {"_id": "rs0", "members": [{"_id": 0, "host": "127.0.0.1:27017"}]},
)
while time.monotonic() < deadline:
    if client.admin.command("hello").get("isWritablePrimary"):
        client.close()
        break
    time.sleep(0.5)
else:
    raise RuntimeError("Disposable MongoDB did not elect a primary")
