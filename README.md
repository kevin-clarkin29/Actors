# Actors Demo (Python)

## Run
From the folder containing `actors_demo.py`, open a terminal and run **one** of the following:

**Windows (PowerShell / CMD):**
```bash
python actors_demo.py
# or
py -3 actors_demo.py
```

**macOS / Linux:**
```bash
python3 actors_demo.py
```

> If VS Code shows an error about `/usr/bin/env`, remove the first line (`#!/usr/bin/env python3`) or run from the integrated terminal as above.

## What to look for
- You should see interleaved logs with timestamps and thread names, e.g.:
  ```
  [  0.002s] (Printer) Printer started.
  [  0.064s] (Spawner) Spawner spawning 8 EchoActors.
  [  0.205s] (CounterB) CounterB incremented 10 -> 11
  [  0.347s] (Printer) Printer got: 'echo' -> 'child-1 from Spawner'
  ```
- This interleaving demonstrates asynchronous handling: multiple actors process messages on their own threads.
- Near the end you should see clean shutdown lines like `Printer stopping.` and `Async test demo complete.`

## Files
- `actors_demo.py` – the actor framework, three concrete actors, and the async test scenario.
- `actors_explanation.docx` – short write-up explaining how the code satisfies the assignment.
- `actors_explanation.rtf` – same explanation in RTF (optional).
