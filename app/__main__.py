"""容器入口：先幂等初始化，再起 uvicorn。"""

import uvicorn

from .batches import BatchStore
from .bootstrap import bootstrap
from .config import BATCHES_DIR, TAKEDOWN_DB
from .main import create_app
from .recovery import RecoveryManager
from .takedowns import TakedownStore

bootstrap()

takedown_store = TakedownStore(TAKEDOWN_DB)
batch_store = BatchStore(BATCHES_DIR)
manager = RecoveryManager()
app = create_app(takedown_store, manager, batch_store)

if __name__ == "__main__":
    uvicorn.run("app.__main__:app", host="0.0.0.0", port=8000)
