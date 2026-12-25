from dataclasses import dataclass, field
import random
from engine.replication import LogEntry

@dataclass
class FaultPolicy:
    drop_rate: float = 0.0
    delay_ms_min: int = 0
    delay_ms_max: int = 0
    partitions: list[set[str]] = field(default_factory=list)

    def can_communicate(self, sender: str, receiver: str, rng: random.Random) -> bool:
        if sender == receiver:
            return True

        if self.partitions:
            in_same_group = any(
                sender in group and receiver in group for group in self.partitions
            )
            if not in_same_group:
                return False

        if self.drop_rate > 0.0 and rng.random() < self.drop_rate:
            return False

        return True

    def sample_delay_ms(self, rng: random.Random) -> int:
        if self.delay_ms_max <= 0:
            return 0
        low = max(0, self.delay_ms_min)
        high = max(low, self.delay_ms_max)
        return rng.randint(low, high)

@dataclass
class PartitionedNetwork:
    policy: FaultPolicy = field(default_factory=FaultPolicy)
    rng: random.Random = field(default_factory=lambda: random.Random(42))
    dropped_messages: int = 0
    delivered_messages: int = 0
    recorded_delays_ms: list[int] = field(default_factory=list)

    def isolate(self, groups: list[set[str]]) -> None:
        self.policy.partitions = [set(g) for g in groups]

    def heal(self) -> None:
        self.policy.partitions.clear()

    def send_entries(
        self,
        sender: str,
        receiver: str,
        entries: list[LogEntry],
    ) -> tuple[bool, int]:
        if not self.policy.can_communicate(sender, receiver, self.rng):
            self.dropped_messages += 1
            return False, 0

        delay = self.policy.sample_delay_ms(self.rng)
        self.recorded_delays_ms.append(delay)
        self.delivered_messages += 1
        return True, delay
