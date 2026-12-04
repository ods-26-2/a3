"""Commit only successfully processed Kafka offsets, per partition, in bounded batches."""
from time import monotonic


class OffsetBatch:
    def __init__(self, consumer, partition_factory, size=128, interval=0.5, clock=monotonic):
        self.consumer = consumer
        self.partition_factory = partition_factory
        self.size = max(1, int(size))
        self.interval = max(0.05, float(interval))
        self.clock = clock
        self.pending = {}
        self.count = 0
        self.last_commit = clock()

    def processed(self, message):
        key = (message.topic(), message.partition())
        self.pending[key] = message.offset() + 1
        self.count += 1

    def flush(self, force=False, partitions=None):
        if not self.pending:
            return 0
        if not force and self.count < self.size and self.clock() - self.last_commit < self.interval:
            return 0
        keys = set(self.pending) if partitions is None else {(p.topic, p.partition) for p in partitions} & self.pending.keys()
        if not keys:
            return 0
        offsets = [self.partition_factory(t, p, self.pending[t, p]) for t, p in sorted(keys)]
        result = self.consumer.commit(offsets=offsets, asynchronous=False)
        if result is None or any(getattr(p, 'error', None) for p in result):
            raise RuntimeError('Kafka rejected offset batch commit')
        for key in keys:
            del self.pending[key]
        self.count = len(self.pending)
        self.last_commit = self.clock()
        return len(keys)

    def revoke(self, consumer, partitions):
        # Flush only the partitions still owned at revocation. On failure, replay
        # from committed offsets; never carry offsets across a new assignment.
        try:
            self.flush(force=True, partitions=partitions)
        finally:
            self.lost(consumer, partitions)

    def lost(self, consumer, partitions):
        for p in partitions:
            self.pending.pop((p.topic, p.partition), None)
        self.count = len(self.pending)
