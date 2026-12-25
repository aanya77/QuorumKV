from dataclasses import dataclass, field

@dataclass
class KVStateMachine:
    _data: dict[str, str] = field(default_factory=dict)
    last_applied_index: int = 0

    def apply(self, index: int, command: str) -> str | None:
        if index <= self.last_applied_index:
            return None

        parts = command.strip().split(" ", 2)
        op = parts[0].upper() if parts else ""

        if op == "PUT" and len(parts) == 3:
            _, key, value = parts
            self._data[key] = value
            self.last_applied_index = index
            return value

        if op == "DELETE" and len(parts) == 2:
            _, key = parts
            self._data.pop(key, None)
            self.last_applied_index = index
            return None

        raise ValueError(f"Unsupported command at index {index}: {command!r}")

    def get(self, key: str) -> str | None:
        return self._data.get(key)

    def snapshot(self) -> dict[str, str]:
        return dict(self._data)
