import os
import json
import time
import threading
from dataclasses import dataclass, asdict
from pathlib import Path
from queue import Queue, Empty
from typing import Dict, List, Optional, Tuple


@dataclass
class Event:
    topic: str
    partition: int
    offset: int
    key: Optional[str]
    value: dict
    timestamp_ms: int


class PartitionWriter:
    def __init__(self, log_path: Path, flush_interval_ms: int = 50, batch_size: int = 100):
        self.log_path = log_path
        self.flush_interval_ms = flush_interval_ms
        self.batch_size = batch_size
        self.queue: Queue[str] = Queue()
        self.stop_event = threading.Event()
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.lock = threading.Lock()
        self.total_written = 0
        self.flushes = 0
        self.thread.start()

    def append(self, line: str) -> None:
        self.queue.put(line)

    def _run(self) -> None:
        pending: List[str] = []
        last_flush = time.time()
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.log_path, "a", buffering=1, encoding="utf-8") as f:
            while not self.stop_event.is_set() or not self.queue.empty() or pending:
                timeout = max(0.0, self.flush_interval_ms / 1000 - (time.time() - last_flush))
                try:
                    item = self.queue.get(timeout=timeout)
                    pending.append(item)
                    if len(pending) >= self.batch_size:
                        self._flush(f, pending)
                        pending = []
                        last_flush = time.time()
                except Empty:
                    if pending:
                        self._flush(f, pending)
                        pending = []
                        last_flush = time.time()

    def _flush(self, f, pending: List[str]) -> None:
        data = "".join(pending)
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
        with self.lock:
            self.total_written += len(pending)
            self.flushes += 1

    def close(self) -> None:
        self.stop_event.set()
        self.thread.join()


class MiniKafkaBroker:
    def __init__(self, data_dir: str = "data", flush_interval_ms: int = 50, batch_size: int = 100):
        self.data_dir = Path(data_dir)
        self.topics: Dict[str, int] = {}
        self.partition_offsets: Dict[Tuple[str, int], int] = {}
        self.topic_locks: Dict[Tuple[str, int], threading.Lock] = {}
        self.partition_writers: Dict[Tuple[str, int], PartitionWriter] = {}
        self.group_offsets: Dict[Tuple[str, str, int], int] = {}
        self.offset_lock = threading.Lock()
        self.meta_lock = threading.Lock()
        self.flush_interval_ms = flush_interval_ms
        self.batch_size = batch_size
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.offsets_file = self.data_dir / "consumer_offsets.json"
        self.metadata_file = self.data_dir / "topics.json"
        self._load_state()

    def _load_state(self) -> None:
        if self.metadata_file.exists():
            self.topics = json.loads(self.metadata_file.read_text(encoding="utf-8"))
        if self.offsets_file.exists():
            raw = json.loads(self.offsets_file.read_text(encoding="utf-8"))
            for k, v in raw.items():
                group, topic, partition = k.split("::")
                self.group_offsets[(group, topic, int(partition))] = v
        for topic, partitions in self.topics.items():
            for partition in range(partitions):
                self._init_partition(topic, partition)
                log_path = self._log_path(topic, partition)
                last_offset = -1
                if log_path.exists():
                    with open(log_path, "r", encoding="utf-8") as f:
                        for line in f:
                            if line.strip():
                                rec = json.loads(line)
                                last_offset = max(last_offset, rec["offset"])
                self.partition_offsets[(topic, partition)] = last_offset + 1

    def _persist_offsets(self) -> None:
        serializable = {
            f"{group}::{topic}::{partition}": offset
            for (group, topic, partition), offset in self.group_offsets.items()
        }
        self.offsets_file.write_text(json.dumps(serializable, indent=2), encoding="utf-8")

    def _persist_topics(self) -> None:
        self.metadata_file.write_text(json.dumps(self.topics, indent=2), encoding="utf-8")

    def _topic_dir(self, topic: str) -> Path:
        return self.data_dir / topic

    def _log_path(self, topic: str, partition: int) -> Path:
        return self._topic_dir(topic) / f"partition_{partition}.log"

    def _init_partition(self, topic: str, partition: int) -> None:
        key = (topic, partition)
        if key not in self.partition_writers:
            self.topic_locks[key] = threading.Lock()
            self.partition_writers[key] = PartitionWriter(
                self._log_path(topic, partition),
                flush_interval_ms=self.flush_interval_ms,
                batch_size=self.batch_size,
            )
            self.partition_offsets.setdefault(key, 0)

    def create_topic(self, topic: str, partitions: int) -> None:
        if partitions <= 0:
            raise ValueError("partitions must be positive")
        with self.meta_lock:
            if topic in self.topics:
                raise ValueError(f"Topic {topic} already exists")
            self.topics[topic] = partitions
            self._persist_topics()
            for p in range(partitions):
                self._init_partition(topic, p)

    def _partition_for_key(self, topic: str, key: Optional[str]) -> int:
        partitions = self.topics[topic]
        if key is None:
            # time-based spread; simple and deterministic enough for demo
            return int(time.time_ns()) % partitions
        return hash(key) % partitions

    def produce(self, topic: str, value: dict, key: Optional[str] = None, partition: Optional[int] = None) -> Event:
        if topic not in self.topics:
            raise ValueError(f"Unknown topic: {topic}")
        if partition is None:
            partition = self._partition_for_key(topic, key)
        if partition < 0 or partition >= self.topics[topic]:
            raise ValueError("Invalid partition")
        part_key = (topic, partition)
        with self.topic_locks[part_key]:
            offset = self.partition_offsets[part_key]
            self.partition_offsets[part_key] += 1
        event = Event(
            topic=topic,
            partition=partition,
            offset=offset,
            key=key,
            value=value,
            timestamp_ms=int(time.time() * 1000),
        )
        self.partition_writers[part_key].append(json.dumps(asdict(event)) + "\n")
        return event

    def consume(
        self,
        topic: str,
        group: str,
        partition: int,
        max_records: int = 10,
    ) -> List[Event]:
        if topic not in self.topics:
            raise ValueError(f"Unknown topic: {topic}")
        if partition < 0 or partition >= self.topics[topic]:
            raise ValueError("Invalid partition")
        start_offset = self.group_offsets.get((group, topic, partition), 0)
        log_path = self._log_path(topic, partition)
        results: List[Event] = []
        if not log_path.exists():
            return results
        with open(log_path, "r", encoding="utf-8") as f:
            for line in f:
                if not line.strip():
                    continue
                rec = json.loads(line)
                if rec["offset"] < start_offset:
                    continue
                results.append(Event(**rec))
                if len(results) >= max_records:
                    break
        if results:
            next_offset = results[-1].offset + 1
            with self.offset_lock:
                self.group_offsets[(group, topic, partition)] = next_offset
                self._persist_offsets()
        return results

    def get_committed_offset(self, topic: str, group: str, partition: int) -> int:
        return self.group_offsets.get((group, topic, partition), 0)

    def topic_stats(self) -> dict:
        stats = {}
        for topic, num_partitions in self.topics.items():
            total_msgs = 0
            flushes = 0
            for p in range(num_partitions):
                writer = self.partition_writers[(topic, p)]
                total_msgs += writer.total_written
                flushes += writer.flushes
            stats[topic] = {
                "partitions": num_partitions,
                "messages_persisted": total_msgs,
                "flushes": flushes,
            }
        return stats

    def close(self) -> None:
        for writer in self.partition_writers.values():
            writer.close()
        self._persist_offsets()
        self._persist_topics()
