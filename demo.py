import json
import shutil
from pathlib import Path
from broker import MiniKafkaBroker


def main() -> None:
    base = Path("demo_data")
    if base.exists():
        shutil.rmtree(base)

    broker = MiniKafkaBroker(data_dir=str(base), flush_interval_ms=25, batch_size=20)
    broker.create_topic("payments", partitions=3)
    broker.create_topic("ledger-events", partitions=2)

    produced = []
    for i in range(20):
        evt = broker.produce(
            "payments",
            {"payment_id": i, "amount": 100 + i, "status": "created"},
            key=f"user-{i % 5}",
        )
        produced.append((evt.partition, evt.offset))

    for i in range(12):
        broker.produce(
            "ledger-events",
            {"entry_id": i, "delta": (-1) ** i * 10, "account": i % 4},
            key=f"acct-{i % 4}",
        )

    broker.close()

    # reopen to prove persistence of topic metadata and consumer offsets state
    broker = MiniKafkaBroker(data_dir=str(base), flush_interval_ms=25, batch_size=20)
    c1_p0 = broker.consume("payments", group="fraud-service", partition=0, max_records=10)
    c1_p1 = broker.consume("payments", group="fraud-service", partition=1, max_records=10)
    c1_p2 = broker.consume("payments", group="fraud-service", partition=2, max_records=10)

    summary = {
        "produced_events": len(produced) + 12,
        "payments_partition_distribution": {
            "0": len([1 for p, _ in produced if p == 0]),
            "1": len([1 for p, _ in produced if p == 1]),
            "2": len([1 for p, _ in produced if p == 2]),
        },
        "fraud_service_read_counts": {
            "payments_p0": len(c1_p0),
            "payments_p1": len(c1_p1),
            "payments_p2": len(c1_p2),
        },
        "committed_offsets": {
            "payments_p0": broker.get_committed_offset("payments", "fraud-service", 0),
            "payments_p1": broker.get_committed_offset("payments", "fraud-service", 1),
            "payments_p2": broker.get_committed_offset("payments", "fraud-service", 2),
        },
        "topic_stats": broker.topic_stats(),
    }

    print(json.dumps(summary, indent=2))
    broker.close()


if __name__ == "__main__":
    main()
