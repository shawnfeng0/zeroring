# VarSlotMqV2 Example

This example lives in `examples/varslot_v2_example.cpp` and provides a tiny runnable smoke test for the experimental `VarSlotMqV2` API.

## What it checks

- `Reserve` / `Commit` / `Read` / `Release`
- convenience `TryPush` / `TryPop`
- a small wrap-friendly reservation pattern

## Build only this example

```bash
cd /Users/shawn.feng/CLionProjects/zeroring
cmake -S . -B build
cmake --build build -j4 --target varslot_v2_example
```

## Run

```bash
cd /Users/shawn.feng/CLionProjects/zeroring
./build/examples/varslot_v2_example
```

Expected success tail:

```text
All VarSlotMqV2 example checks passed.
```

## Notes

`VarSlotMqV2` is still separate from the production `VarSlotMq` test matrix. This example is intended as a lightweight runtime sanity check while the redesign evolves.

