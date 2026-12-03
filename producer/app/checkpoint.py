import json
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path


@dataclass(frozen=True)
class Checkpoint:
    updated_at: datetime
    last_id: int

    @classmethod
    def initial(cls) -> "Checkpoint":
        return cls(datetime(1970, 1, 1, tzinfo=timezone.utc), 0)


class CheckpointStore:
    def __init__(self, path: str) -> None:
        self._path = Path(path)

    def load(self) -> Checkpoint:
        if not self._path.exists():
            return Checkpoint.initial()
        data = json.loads(self._path.read_text(encoding="utf-8"))
        return Checkpoint(datetime.fromisoformat(data["updatedAt"]), int(data["id"]))

    def save(self, checkpoint: Checkpoint) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        temp_path = self._path.with_suffix(".tmp")
        payload = {"updatedAt": checkpoint.updated_at.isoformat(), "id": checkpoint.last_id}
        temp_path.write_text(json.dumps(payload), encoding="utf-8")
        os.replace(temp_path, self._path)
