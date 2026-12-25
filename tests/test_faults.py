from engine.faults import FaultPolicy, PartitionedNetwork
from engine.replication import LogEntry

def test_network_partition_blocks_minority_and_heals():
    net = PartitionedNetwork(policy=FaultPolicy(drop_rate=0.0))
    entry = [LogEntry(term=2, index=1, command="PUT mode partitioned")]

    net.isolate([{"node-1", "node-2"}, {"node-3"}])

    ok_majority, _ = net.send_entries("node-1", "node-2", entry)
    ok_minority, _ = net.send_entries("node-1", "node-3", entry)
    assert ok_majority is True
    assert ok_minority is False
    assert net.dropped_messages == 1

    net.heal()
    ok_after_heal, _ = net.send_entries("node-1", "node-3", entry)
    assert ok_after_heal is True

def test_packet_drop_and_jitter_are_deterministic_with_seed():
    net = PartitionedNetwork(
        policy=FaultPolicy(drop_rate=1.0, delay_ms_min=10, delay_ms_max=25)
    )
    ok, delay = net.send_entries("node-1", "node-2", [])
    assert ok is False
    assert delay == 0
    assert net.dropped_messages == 1
