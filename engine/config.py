from dataclasses import dataclass

@dataclass(frozen=True)
class NodeConfig:
    node_id: str
    host: str
    port: int
    peers: tuple[str, ...]
