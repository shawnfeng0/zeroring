# Developer & Agent Assistant Copilot Notes (`AGENTS.md`)

This file archives testing rules, high-value debugging scripts, diagnostic automation templates, and refactoring experiences harvested during the development and optimization of the `zeroring` lock-free queue library.

---

## 0. Mandatory Agent Testing Rules

1. **Always use `ASSERT_*` (never `EXPECT_*`)**: In lock-free concurrency tests, a single corrupted/lost value indicates a real logic or memory-ordering bug and must fail fast immediately.
2. **Always run test binaries under `timeout`**: Wrap every test invocation (e.g. `timeout 60 ./build/tests/zeroring_tests ...`) so any deadlock or lost-wakeup hang fails deterministically instead of hanging CI/sessions.

---

## 1. Automated Hang & Deadlock Profiling via LLDB (macOS Shell Pattern)

When diagnosing multi-threaded deadlocks or hangs under high-contention test configurations, attaching a debugger manually can be slow. This shell script launches the target benchmark, waits briefly, attaches `lldb`, and dumps the stack traces of all threads automatically.

### Script: `attach_lldb.sh`
```bash
#!/bin/bash
# 1. Run the target in the background
./build/tests/zeroring_tests --gtest_filter="MpmcRing*" &
PID=$!

# 2. Allow it to run/hang for 2 seconds
sleep 2

# 3. Attach LLDB to the running process, dump all thread backtraces, and quit
lldb -p $PID -o "thread backtrace all" -o "quit"

# 4. Clean up the process
kill -9 $PID
```

---

## 2. Programmatic Backtrace Diagnostics via Python-LLDB Scripting

For advanced CI or programmatic hang diagnostics, you can script LLDB directly using its Python SDK. This script runs a target, pauses it after a set duration, walks through every thread, and cleanly prints out demangled frame specifications without spawning interactive shells.

### Script: `debug_lldb.py`
```python
import lldb
import os
import time

# Create LLDB Debugger instance
debugger = lldb.SBDebugger.Create()
debugger.SetAsync(False)

# Target configuration
target = debugger.CreateTargetWithFileAndArch("./build/tests/zeroring_tests", lldb.LLDB_ARCH_DEFAULT)
process = target.LaunchSimple(["--gtest_filter=MpmcRing*"], None, os.getcwd())

# Wait and let the concurrency work
time.sleep(3)

# Stop/Freeze the process to capture live states
process.Stop()

# Programmatically dump thread backtraces
for thread in process:
    print(f"Thread {thread.GetIndexID()}:")
    for frame in thread:
        filename = frame.GetLineEntry().GetFileSpec().GetFilename()
        lineno = frame.GetLineEntry().GetLine()
        print(f"  {frame.GetFunctionName()} at {filename}:{lineno}")

# Terminate process safely
process.Kill()
```

---

## 3. Fast Hang Detection via POSIX Signals (`SIGQUIT`)

On Unix-like environments, sending `SIGQUIT` is an effective way to force a process to print core dumps or stack trace summaries (highly integrated with environments supporting crash dumps).

### Script: `debug_hang.py`
```python
import subprocess
import time
import signal

# Launch process
p = subprocess.Popen(["./build/bench/scenario_selection_bench", "3A"])

# Sleep and monitor
time.sleep(2)

# Send SIGQUIT to trigger trace dumps
p.send_signal(signal.SIGQUIT)
time.sleep(1)

# Ensure termination
p.kill()
```

---

## 4. Massive C++ Code Block Replacement and Patching via Python

Regular expressions can easily corrupt C++ templates or nested braces. A highly reliable way to refactor massive segments of templates is utilizing Python's raw string literal replacements with multi-line blocks. This preserves braces, whitespaces, and guarantees 100% surgical correctness.

### Pattern: `patch.py` / `refactor.py`
```python
import os

filepath = 'include/zeroring/mpmc_ring.h'
with open(filepath, 'r') as f:
    content = f.read()

# Leverage exact matching for multi-line blocks to avoid regex errors
old_block = """
        bool claim_computed = false;
        if (claimed_bytes <= to_end) {
            // ... original code
        }
"""

new_block = """
        bool claim_computed = false;
        if (free_space < claimed_bytes) {
            break;
        }
        // ... simplified code
"""

content = content.replace(old_block, new_block)

with open(filepath, 'w') as f:
    f.write(content)
```
