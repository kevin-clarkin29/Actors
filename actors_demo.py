#!/usr/bin/env python3
# Actor system implementation and async test demo
import threading
import queue
import time
import random
from dataclasses import dataclass
from typing import Any, Optional, Union, List

# ----- Core Actor Framework -----

@dataclass
class Message:
    name: str
    value: Any  # int, str, or Actor reference


class Actor:
    """Minimal actor base with thread-safe inbox and a run loop."""
    _id_counter = 0
    _id_lock = threading.Lock()

    def __init__(self, name: Optional[str] = None):
        with Actor._id_lock:
            Actor._id_counter += 1
            default_name = f"{self.__class__.__name__}-{Actor._id_counter}"
        self.name = name or default_name
        self.inbox: "queue.Queue[Message]" = queue.Queue()
        self._thread = threading.Thread(target=self._run, name=self.name, daemon=True)
        self._stop_event = threading.Event()
        self._started = False
        self._lock = threading.Lock()  # for subclass shared state
        self._children: List["Actor"] = []  # optional: for cleanup

    # Thread-safe enqueue
    def send(self, msg: Union[Message, str], value: Any = None):
        """Send a message to this actor. Accepts Message or (name, value)."""
        if isinstance(msg, Message):
            m = msg
        else:
            m = Message(str(msg), value)
        self.inbox.put(m)

    def start(self):
        if not self._started:
            self._started = True
            self._thread.start()

    def stop(self):
        # Signal stop; put a sentinel message to unblock get()
        self._stop_event.set()
        self.inbox.put(Message("__stop__", None))

    def join(self, timeout: Optional[float] = None):
        self._thread.join(timeout)
        # Also try to stop/join children
        for ch in getattr(self, "_children", []):
            ch.stop()
            ch.join()

    # Internal run loop
    def _run(self):
        self.on_start()
        try:
            while not self._stop_event.is_set():
                msg: Message = self.inbox.get()  # blocks until a message arrives
                if msg.name == "__stop__":
                    break
                self.handle(msg)
        finally:
            self.on_stop()

    # Hooks for subclasses
    def on_start(self):
        log(f"{self.name} started.")

    def on_stop(self):
        log(f"{self.name} stopping.")

    def handle(self, msg: Message):
        """Override in subclasses to implement behavior."""
        raise NotImplementedError


# ----- Utility logging -----
_start_time = time.time()
_log_lock = threading.Lock()

def log(text: str):
    # Timestamp relative to start, include thread name to show concurrency
    with _log_lock:
        t = time.time() - _start_time
        print(f"[{t:7.3f}s] ({threading.current_thread().name}) {text}")


# ----- Concrete Actors -----

class PrinterActor(Actor):
    """Simply prints messages; useful as a sink to show async activity."""
    def handle(self, msg: Message):
        # Simulate work
        time.sleep(random.uniform(0.02, 0.10))
        log(f"{self.name} got: {msg.name!r} -> {msg.value!r}")


class CounterActor(Actor):
    """
    Stores a numeric value, can increment numbers, and forward results.
    Messages:
      - ('store', int): store value
      - ('inc', int or None): increment provided or stored value
      - ('set_target', Actor): set forwarding target
    """
    def __init__(self, name: Optional[str] = None):
        super().__init__(name)
        self._value: Optional[int] = None
        self._target: Optional[Actor] = None

    def handle(self, msg: Message):
        if msg.name == "set_target" and isinstance(msg.value, Actor):
            with self._lock:
                self._target = msg.value
            log(f"{self.name} set target -> {msg.value.name}")
            return

        if msg.name == "store":
            if not isinstance(msg.value, int):
                log(f"{self.name} ignored non-int store: {msg.value!r}")
                return
            with self._lock:
                self._value = msg.value
            log(f"{self.name} stored {msg.value}")
            return

        if msg.name == "inc":
            with self._lock:
                base = msg.value if isinstance(msg.value, int) else self._value
                if base is None:
                    log(f"{self.name} has no value to increment.")
                    return
                result = base + 1
                self._value = result  # update stored value too
                target = self._target
            # Simulate work
            time.sleep(random.uniform(0.05, 0.15))
            log(f"{self.name} incremented {base} -> {result}")
            if target:
                target.send("number", result)
            return

        # Unknown message
        log(f"{self.name} got unknown msg: {msg}")

class SwitchActor(Actor):
    """
    Swaps message name and string value, then forwards to a target actor.
    Messages:
      - ('set_target', Actor)
      - Any other where value is a str: send (value, name) to target.
    """
    def __init__(self, name: Optional[str] = None):
        super().__init__(name)
        self._target: Optional[Actor] = None

    def handle(self, msg: Message):
        if msg.name == "set_target" and isinstance(msg.value, Actor):
            with self._lock:
                self._target = msg.value
            log(f"{self.name} set target -> {msg.value.name}")
            return

        target = None
        with self._lock:
            target = self._target

        if isinstance(msg.value, str) and target:
            # Simulate work
            time.sleep(random.uniform(0.03, 0.12))
            new_name, new_value = msg.value, msg.name
            log(f"{self.name} swapped ({msg.name!r}, {msg.value!r}) -> ({new_name!r}, {new_value!r})")
            target.send(new_name, new_value)
        else:
            log(f"{self.name} ignored msg (no target or non-string value): {msg}")

class EchoActor(Actor):
    """A tiny worker that echos one message to a target and exits afterward."""
    def __init__(self, target: Actor, payload: Any, name: Optional[str] = None):
        super().__init__(name)
        self._target = target
        self._payload = payload

    def on_start(self):
        super().on_start()
        # Immediately send and then stop
        self._target.send("echo", self._payload)
        time.sleep(random.uniform(0.01, 0.05))
        self.stop()

    def handle(self, msg: Message):
        # Not used; this actor exits right away after on_start.
        pass

class SpawnerActor(Actor):
    """
    Spawns N EchoActor children and sends them initial messages.
    Messages:
      - ('set_target', Actor)
      - ('spawn', int): create that many children; each sends to target.
    """
    def __init__(self, name: Optional[str] = None):
        super().__init__(name)
        self._target: Optional[Actor] = None

    def handle(self, msg: Message):
        if msg.name == "set_target" and isinstance(msg.value, Actor):
            with self._lock:
                self._target = msg.value
            log(f"{self.name} set target -> {msg.value.name}")
            return

        if msg.name == "spawn" and isinstance(msg.value, int):
            with self._lock:
                target = self._target
            if not target:
                log(f"{self.name} has no target for spawn.")
                return
            n = max(0, msg.value)
            log(f"{self.name} spawning {n} EchoActors.")
            for i in range(n):
                worker = EchoActor(target=target, payload=f"child-{i} from {self.name}")
                self._children.append(worker)
                worker.start()
                # stagger spawns a bit
                time.sleep(random.uniform(0.005, 0.02))
            return

        log(f"{self.name} got unknown msg: {msg}")


# ----- Async Test Scenario -----

def async_test_demo():
    log("Starting async test demo...")

    printer = PrinterActor("Printer")
    counter = CounterActor("CounterA")
    counter2 = CounterActor("CounterB")
    switcher = SwitchActor("Switcher")
    spawner = SpawnerActor("Spawner")

    # Start actors
    for a in (printer, counter, counter2, switcher, spawner):
        a.start()

    # Wire targets
    counter.send("set_target", printer)
    counter2.send("set_target", printer)
    switcher.send("set_target", printer)
    spawner.send("set_target", printer)

    # Kick off a bunch of messages to demonstrate concurrency
    for i in range(5):
        counter.send("inc", i)         # increment incoming value
        counter2.send("store", i * 10) # store first
        counter2.send("inc", None)     # then increment stored value
        switcher.send(f"msg{i}", f"swapped{i}")
        # stagger sends a tiny random amount
        time.sleep(random.uniform(0.005, 0.02))

    # Spawn a bunch of children that will echo to printer
    spawner.send("spawn", 8)

    # Allow time for processing
    time.sleep(2.0)

    # Cleanly shutdown
    for a in (printer, counter, counter2, switcher, spawner):
        a.stop()
    for a in (printer, counter, counter2, switcher, spawner):
        a.join()

    log("Async test demo complete.")


if __name__ == "__main__":
    async_test_demo()
