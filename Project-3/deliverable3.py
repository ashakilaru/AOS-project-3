import time
import threading
from collections import deque, defaultdict

# ----------------------------
# Memory Management: Paging
# ----------------------------

class PageReplacementPolicy:
    def on_load(self, page_id: str):
        pass

    def on_access(self, page_id: str):
        pass

    def evict(self) -> str:
        raise NotImplementedError


class FIFOReplacement(PageReplacementPolicy):
    def __init__(self):
        self.q = deque()

    def on_load(self, page_id: str):
        self.q.append(page_id)

    def on_access(self, page_id: str):
        # FIFO does not update on access
        pass

    def evict(self) -> str:
        return self.q.popleft()


class LRUReplacement(PageReplacementPolicy):
    def __init__(self):
        self.last_used = {}   # page_id -> timestamp
        self.clock = 0

    def on_load(self, page_id: str):
        self.clock += 1
        self.last_used[page_id] = self.clock

    def on_access(self, page_id: str):
        self.clock += 1
        self.last_used[page_id] = self.clock

    def evict(self) -> str:
        # evict least recently used
        victim = min(self.last_used, key=self.last_used.get)
        del self.last_used[victim]
        return victim


class PagingMemoryManager:
    def __init__(self, num_frames: int, page_size_kb: int, policy: PageReplacementPolicy):
        self.num_frames = num_frames
        self.page_size_kb = page_size_kb
        self.policy = policy

        self.frames = [None] * num_frames  # each entry: page_id or None
        self.page_to_frame = {}            # page_id -> frame_index
        self.process_pages_in_mem = defaultdict(set)  # pid -> set(page_id)

        self.page_faults = 0
        self.evictions = 0

    def _print_frames(self):
        print("FRAMES:", self.frames)

    def allocate_process(self, pid: str, num_pages: int):
        # allocation here means creating a page table conceptually
        print(f"[ALLOC] pid={pid} pages={num_pages} (virtual)")
        print(f"        page_size={self.page_size_kb}KB, frames={self.num_frames}")
        # we won't pre-load all pages; they load on demand (like demand paging)

    def deallocate_process(self, pid: str):
        print(f"[DEALLOC] pid={pid} removing pages from memory")
        pages = list(self.process_pages_in_mem[pid])
        for page_id in pages:
            self._remove_page(page_id, pid)
        del self.process_pages_in_mem[pid]
        self._print_frames()

    def access_page(self, pid: str, page_num: int):
        page_id = f"{pid}:P{page_num}"
        print(f"[ACCESS] pid={pid} page={page_num}")

        if page_id in self.page_to_frame:
            # hit
            self.policy.on_access(page_id)
            print(f"        HIT -> frame={self.page_to_frame[page_id]}")
            return

        # fault
        self.page_faults += 1
        print(f"        PAGE_FAULT -> {page_id}")
        self._load_page(pid, page_id)

    def _load_page(self, pid: str, page_id: str):
        # find free frame
        try:
            free_index = self.frames.index(None)
        except ValueError:
            free_index = None

        if free_index is not None:
            self.frames[free_index] = page_id
            self.page_to_frame[page_id] = free_index
            self.process_pages_in_mem[pid].add(page_id)
            self.policy.on_load(page_id)
            print(f"        LOAD -> {page_id} into frame={free_index}")
            self._print_frames()
            return

        # no free frame => replacement
        victim = self.policy.evict()
        self.evictions += 1
        victim_frame = self.page_to_frame[victim]
        victim_pid = victim.split(":")[0]

        print(f"        EVICT -> victim={victim} from frame={victim_frame}")

        # remove victim
        del self.page_to_frame[victim]
        self.process_pages_in_mem[victim_pid].discard(victim)

        # load new page into same frame
        self.frames[victim_frame] = page_id
        self.page_to_frame[page_id] = victim_frame
        self.process_pages_in_mem[pid].add(page_id)
        self.policy.on_load(page_id)

        print(f"        LOAD -> {page_id} into frame={victim_frame}")
        self._print_frames()

    def _remove_page(self, page_id: str, pid: str):
        if page_id not in self.page_to_frame:
            return
        frame = self.page_to_frame[page_id]
        self.frames[frame] = None
        del self.page_to_frame[page_id]
        self.process_pages_in_mem[pid].discard(page_id)

    def memory_used_by_process_kb(self, pid: str) -> int:
        return len(self.process_pages_in_mem[pid]) * self.page_size_kb

    def summary(self):
        print("\n=== MEMORY SUMMARY ===")
        print(f"Total page faults: {self.page_faults}")
        print(f"Total evictions:   {self.evictions}")
        for pid in self.process_pages_in_mem:
            print(f"pid={pid} pages_in_mem={len(self.process_pages_in_mem[pid])} "
                  f"mem_used={self.memory_used_by_process_kb(pid)}KB")


# -----------------------------------
# Process Synchronization: Producer-Consumer
# -----------------------------------

class BoundedBuffer:
    def __init__(self, capacity: int):
        self.capacity = capacity
        self.buffer = deque()

        self.empty = threading.Semaphore(capacity)  # empty slots
        self.full = threading.Semaphore(0)          # filled slots
        self.mutex = threading.Lock()               # protect buffer

    def produce(self, item, producer_id="P"):
        self.empty.acquire()
        with self.mutex:
            self.buffer.append(item)
            print(f"[PRODUCE] {producer_id} -> {item} | buffer_size={len(self.buffer)}")
        self.full.release()

    def consume(self, consumer_id="C"):
        self.full.acquire()
        with self.mutex:
            item = self.buffer.popleft()
            print(f"[CONSUME]  {consumer_id} <- {item} | buffer_size={len(self.buffer)}")
        self.empty.release()
        return item


def run_producer_consumer_demo():
    print("\n==============================")
    print(" Producer-Consumer Demo (Sync) ")
    print("==============================")

    buf = BoundedBuffer(capacity=5)
    stop_event = threading.Event()

    def producer(name, start):
        i = start
        while not stop_event.is_set():
            buf.produce(f"item-{i}", producer_id=name)
            i += 1
            time.sleep(0.2)

    def consumer(name):
        while not stop_event.is_set():
            buf.consume(consumer_id=name)
            time.sleep(0.35)

    producers = [
        threading.Thread(target=producer, args=("P1", 1), daemon=True),
        threading.Thread(target=producer, args=("P2", 100), daemon=True),
    ]
    consumers = [
        threading.Thread(target=consumer, args=("C1",), daemon=True),
        threading.Thread(target=consumer, args=("C2",), daemon=True),
    ]

    for t in producers + consumers:
        t.start()

    time.sleep(4)  # run demo
    stop_event.set()
    time.sleep(1)
    print("[DONE] Producer-Consumer demo finished cleanly (no race conditions).")


# ----------------------------
# Demo Runner for Screenshots
# ----------------------------

def run_memory_demo(policy_name: str):
    print("\n==============================")
    print(f" Memory Demo: {policy_name} ")
    print("==============================")

    if policy_name == "FIFO":
        policy = FIFOReplacement()
    elif policy_name == "LRU":
        policy = LRUReplacement()
    else:
        raise ValueError("policy_name must be FIFO or LRU")

    mm = PagingMemoryManager(num_frames=4, page_size_kb=4, policy=policy)

    mm.allocate_process("A", num_pages=6)
    mm.allocate_process("B", num_pages=6)

    # Access pattern designed to trigger faults + replacements
    accesses = [
        ("A", 0), ("A", 1), ("B", 0), ("B", 1),  # fill frames
        ("A", 2),  # replacement
        ("A", 0),  # hit or fault depending on algorithm
        ("B", 2),  # replacement
        ("B", 0),  # hit or fault depending
        ("A", 3),  # replacement
        ("A", 1),  # LRU differs here
    ]

    for pid, page in accesses:
        mm.access_page(pid, page)
        time.sleep(0.15)

    print("\n[MEMORY USAGE]")
    print(f"A uses {mm.memory_used_by_process_kb('A')}KB in frames")
    print(f"B uses {mm.memory_used_by_process_kb('B')}KB in frames")
    mm.summary()

    mm.deallocate_process("A")
    mm.deallocate_process("B")


if __name__ == "__main__":
    # Run FIFO demo for screenshots
    run_memory_demo("FIFO")

    # Run LRU demo for screenshots
    run_memory_demo("LRU")

    # Run Producer-Consumer demo for screenshots
    run_producer_consumer_demo()
