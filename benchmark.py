import json
import shutil
import threading
import time
from pathlib import Path
from broker import MiniKafkaBroker


def producer_task(broker: MiniKafkaBroker, topic: str, producer_id: int, count: int) -> None:
    for i in range(count):
        broker.produce(
            topic,
            {"producer_id": producer_id, "seq": i, "payload": "x" * 64},
            key=f"user-{producer_id}-{i % 32}",
        )


def main() -> None:
    base = Path("bench_data")
    if base.exists():
        shutil.rmtree(base)

    broker = MiniKafkaBroker(data_dir=str(base), flush_interval_ms=20, batch_size=200)
    broker.create_topic("events", partitions=8)

    producer_threads = []
    num_producers = 4
    messages_per_producer = 2000

    start = time.perf_counter()
    for pid in range(num_producers):
        t = threading.Thread(target=producer_task, args=(broker, "events", pid, messages_per_producer))
        producer_threads.append(t)
        t.start()

    for t in producer_threads:
        t.join()

    broker.close()
    end = time.perf_counter()
    duration = end - start

    # reopen for consume benchmark
    broker = MiniKafkaBroker(data_dir=str(base), flush_interval_ms=20, batch_size=200)
    total_consumed = 0
    c_start = time.perf_counter()
    for partition in range(8):
        batch = broker.consume("events", group="analytics", partition=partition, max_records=1000000)
        total_consumed += len(batch)
    c_end = time.perf_counter()
    consume_duration = c_end - c_start

    result = {
        "messages_produced": num_producers * messages_per_producer,
        "produce_seconds": round(duration, 4),
        "produce_msgs_per_sec": round((num_producers * messages_per_producer) / duration, 2),
        "messages_consumed": total_consumed,
        "consume_seconds": round(consume_duration, 4),
        "consume_msgs_per_sec": round(total_consumed / consume_duration, 2),
        "partitions": 8,
        "producers": num_producers,
        "batch_size": 200,
        "flush_interval_ms": 20,
        "topic_stats": broker.topic_stats(),
    }
    print(json.dumps(result, indent=2))
    broker.close()


if __name__ == "__main__":
    main()
