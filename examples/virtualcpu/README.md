# Virtual CPU

The [Quickstart](../quickstart/main.go) squares 5 and 12 and adds the results.
Here the largest computation any worker knows how to perform is one bit.

Start with [workflow.go](workflow.go) to see how the CPU registers one
`Each` workflow per gate kind and reopens a batch by key. [main.go](main.go)
runs either the CPU or a gate worker. The [machine](machine/circuit.go)
groups independent gates and delegates each group through
[Dispatch](machine/gates.go). Its tests supply a local evaluator.

Start a private Docker Compose project from the repository root with Make, Bash
and Docker Compose v2 (including `up --wait`).

```sh
make virtualcpu
```

For [random worker failures](../../docs/TESTING.md#worker-failure-drills), run
`CHAOS=1 CHAOS_SERVICE=xor make virtualcpu` with Go 1.26+ installed.
Run a fresh program and watch the retry counters.

Open [Virtual CPU](http://127.0.0.1:8091) and press **Run program**.
Use `make virtualcpu CPU_PORT=9091` if the port is busy.
The dashboard starts at level 9 with [squares.asm](machine/programs/squares.asm).
For standard [RISC-V assembly](#risc-v-programs), choose level 10 or load a
`.s` file directly. The Docker build installs the assembler inside the demo.

```asm
LDI R1 5
LDI R2 12
MUL R3 R1 R1
MUL R4 R2 R2
ADD R0 R3 R4
HALT
```

Select a row in **Execution trace** to inspect registers after that instruction.
R3 becomes 25, R4 becomes 144, and the answer in R0 is **169** (`10101001`).
The program uses all ten services, with 3,567 one-bit calls in 334 Relay workflows.
Change 5 and 12 to 3 and 4 and run again to get 25. **Load file** reads text
from your computer into the editor. **Reset** restores the selected example.

Press Ctrl+C in the launching terminal to remove the containers, data and
local application images. No external database, broker or other example is needed.

## Scale a gate and compare speed

1. Press **Run program** at level 9. Record the elapsed time.
2. Press **+** under AND in **Relay gate services**. The number between
   **−** and **+** shows how many replicas are reporting. The launcher
   starts a second Docker container and the controller waits for it.
3. Press **Run program** again. The result line compares both times.
   Check the two AND rows in **Backend instances** to see how the workers
   shared 1,852 bits. **−** removes one replica. Each of the ten services
   can run independently with 1–4 replicas. Changes apply to the stack.
4. For a more stable comparison, enable **Test 3 runs per size** before
   pressing **−** or **+**. The controller runs the program three times
   at the current size, resizes the gate and repeats with fresh keys.
   The final size stays active. Compare the program times, medians,
   throughput ratio and mean round trip per selected workflow.

The controller measures execution including assembly, Relay waits and
streaming the layers. A round trip covers submission through receipt of
the batch result. Workflows can overlap, so their durations do not add up
to wall time. The table shows the last trial alongside cumulative reports.

The comparison checks the output and amount of work, rejects reopened
workflows and checks worker identities between trials. Keep other tabs idle
for reproducible measurements. A larger pool can be slower. Replicas share
a Redis queue and a PostgreSQL journal, and the next layer still waits for
the slowest workflow. A single-bit circuit gives extra replicas little to do.

The [controller](scale.go) accepts resize requests between programs. The
[launcher](run.sh) reads requests from the private Redis instance, validates
the service and count again and runs Compose only for that service in this
project. The containers have no Docker socket. The controller waits for
Compose and the requested number of reporting workers before returning.

## Read the counters

- **This program** counts completed layers from this request. Each Relay
  workflow groups up to 256 items, each returning one bit and a worker ID.
  **New** counts accepted keys. **Reopened** counts keys already in the
  journal, including work that might still be in flight after a stop.
- **All programs** uses [reports](metrics.go) from the controller and every
  gate process. Relay's Observer counts handler attempts, including retries.
  The transport counts successful Redis publications and the bytes of signed
  envelopes before Asynq framing. These include commands, results and
  acknowledgements. The Redis telemetry writes themselves are excluded.
- Workers report twice per second. Green indicates a report within four
  seconds. Stale rows preserve the last counters of removed containers.
  Reports are best effort and a hard crash can lose the last interval.
  Removing the stack clears all reports and the workflow journals.
- **Execution trace** shows the number of workflows and bits added by
  each instruction. HALT on the byte CPU needs no new gates. Select a
  row to see how the registers changed.

## Follow a bit

A [half adder](machine/arithmetic.go) draws two wires, one for the sum and one
for the carry.

```go
func (c *circuit) half(a, b wire) (wire, wire) {
    return c.binary("XOR", a, b), c.binary("AND", a, b)
}
```

1. The [controller](machine/circuit.go) builds each instruction as a graph of wire
   addresses. At one depth, all inputs have already arrived. Gates with the
   same operation share a workflow of up to 256 items. Different groups can
   run concurrently.
2. The [contract](workflow.go) is a read-only `Each` over three Boolean pins.
   Each item computes one bit. Relay can batch items and retry transport
   deliveries. The call count measures completed logical items, independent
   of Redis message count or delivery attempts.
3. Redis carries signed envelopes through Asynq. Each of the ten gate
   containers binds exactly one operation. AND, OR, XOR, NOT, NAND, NOR
   and XNOR implement the Boolean operations. MUX, SHIFT and REG share
   the same two-input selector with different wiring.

   | Service | A | B | Select = 1 |
   |---|---|---|---|
   | MUX | First input | Second input | Choose B |
   | SHIFT | Previous lower bit | Previous higher bit | Shift right |
   | REG | Previous value | New data | Latch new data |

4. Results return in input order with the worker hostname. A clock edge
   applies the completed circuit. The controller fetches and decodes
   instructions, selects memory addresses, stores state and formats output.
   The workers compute the data path, flags, branch decisions, next program
   counter and register writes. Both the program and data memory are virtual.
5. Select a gate to see a sample from its latest batch. **Inspect workflow**
   lists the batches for that service. Choose an instruction and layer to
   read its status from Relay. The run ID links to the raw journal status. All services share a PostgreSQL
   database, with journals scoped by service. Redis has a queue per service.

## Thirteen runnable levels

| Level | Circuit | Input and result |
|---|---|---|
| 1 | Half adder | `1 1` gives sum 0 and carry 1 |
| 2 | Full adder | `1 1 1` includes carry-in, giving sum 1 and carry 1 |
| 3 | 8-bit ripple adder | `25 144` gives 169 |
| 4 | 64-bit parallel prefix adder | `18446744073709551615 1` gives 0 and carry 1 |
| 5 | Multiplier | `13 13` gives a 16-bit product of 169 |
| 6 | Restoring divider | `169 13` gives quotient 13 and remainder 0 |
| 7 | ALU | `ADD 25 144` gives 169 with flags |
| 8 | [Floating point unit](machine/float.go) | `MUL 0x4a80 0x4a80` gives binary16 169. ADD and MUL round to nearest, ties to even, with subnormals, infinities and canonical NaN |
| 9 | [8-bit CPU](machine/cpu.go) | [Load, multiply, add and halt](machine/programs/squares.asm) |
| 10 | [RISC-V CPU](machine/riscv.go) | [Assemble a program](machine/programs/squares.s) or [load machine words](machine/programs/squares.hex) and return a0 |
| 11 | Multicore CPU | [Two independent programs](machine/programs/dual.asm) have separate registers and PCs. Both cores issue into one circuit per cycle. The last adder joins their R0 values modulo 256 |
| 12 | Teaching GPU | [Four SIMD lanes](machine/programs/vector.asm) share a PC. VEC loads a vector and REDUCE broadcasts the byte sum into R0 |
| 13 | Virtual computer | [Byte CPU with RAM and I/O](machine/programs/computer.asm) saves the first square at address 42, reads it back and writes the result to OUT |

### Byte programs

Use one instruction per line, registers R0–R7 and unsigned decimal or
`0x` hexadecimal bytes. Commas are optional. A `#` starts a comment.
Results wrap at 8 bits. Jumps target zero-based instruction indices.

| Form | Meaning |
|---|---|
| `LDI R1 5` | Load a constant |
| `ADD R0 R1 R2` | Write R1 + R2 into R0. Also SUB, MUL, DIV, MOD, AND, OR, XOR, NAND, NOR and XNOR |
| `NOT R0 R1` | Complement R1. SHL and SHR shift by one bit with zero fill |
| `JMP 2`, `JZ R1 2`, `JNZ R1 2` | Jump always, on zero or on nonzero. Levels 9, 11 and 13 |
| `HALT` | End this program and return R0 by default |
| `---` | Separate the two programs at level 11 |
| `VEC R1 1 2 8 10`, `REDUCE R1` | Set four lane values or sum them at level 12 |
| `INPUT 5 12`, `IN R1`, `OUT R0` | At level 13 supply input before the first instruction, read a byte or append a byte to output. The final output byte takes precedence over R0 |
| `ST 42 R1`, `LD R1 42` | Store or load one of 256 RAM bytes at level 13 |

The trace shows Z for zero, N for the high bit, V for signed overflow on
ADD/SUB and C for carry, no borrow, high product or shifted-out bit.
Division by zero sets DIV0, returns quotient 255 and keeps the dividend
as remainder.

### RISC-V programs

Use **Load file** with [squares.s](machine/programs/squares.s), or paste the
following into level 10 and press **Run program**. The trace pairs each
PC with its machine word and disassembled instruction. For example, the
first `li` becomes `addi t0,zero,5`.

```asm
.text
.globl _start
_start:
    li  t0, 5
    li  t1, 12
    mul t2, t0, t0
    mul t3, t1, t1
    add a0, t2, t3
    ebreak
```

Try [sum.s](machine/programs/sum.s) for a loop over an array in RAM. The
[assembler](assembler/server.go) runs GNU as and ld in a separate container
on a private network with the controller. It receives no database or broker
credentials and has a read-only root filesystem and temporary work directory.
It returns instructions, initialized data, the entry address and a listing.
The virtual processor executes the program through the same Relay gates as
the hex loader. Assembly and linking errors appear before any gate calls.

- Write a single source file in [GNU RISC-V syntax](https://sourceware.org/binutils/docs/as/RISC_002dV_002dOptions.html)
  for RV32IM and the ILP32 ABI. Use labels, macros, pseudoinstructions
  such as `li`, `la`, `call` and `ret`, and normal integer registers.
  Both `.s` and `.S` go straight to the assembler without a C preprocessor.
  Select level 10 first when loading a RISC-V `.asm` file.
- The [linker script](assembler/memory.ld) puts up to 128 machine words
  in ROM at address 0. Export `.globl _start` to choose an entry point.
  Without an exported entry point the first instruction runs.
  RAM is 1 KiB, little-endian and naturally aligned. Static data
  (`.data`, `.rodata`, `.bss`) starts at 0x200. The stack starts at
  0x400 and grows down. Leave space for both in the upper 512 bytes.
- The decoder implements [RV32I integer operations](https://docs.riscv.org/reference/isa/v20260120/unpriv/rv32.html)
  and the [M extension](https://docs.riscv.org/reference/isa/unpriv/m-st-ext.html).
  FENCE is satisfied by the sequential clock. End with `ebreak` or `ecall`
  to display the unsigned value of `a0` (x10). The machine has no OS,
  system calls, privileged mode, compressed instructions or floating-point
  instructions. The standalone FPU exercise is at level 8.
- Raw hex still accepts one 32-bit instruction per line as eight hex digits.
  Hex programs start at PC 0 with zeroed registers and RAM.

## Replay and limits

**Stop** disconnects the controller from the current request. Already
accepted Relay work can finish. **Resume** reconstructs the machine from
the same program and request ID. Each batch has a stable key derived from
that input, the clock number and its first wire. Replaying completed gates
reads their saved results. After completion, **Replay** reuses the same
keys. The default example should show 334 reopened workflows, 3,567 bit
results and no new handler attempts. **Run program** starts a fresh execution.

A JSON request is limited to 16 KiB, 128 nonempty lines, 128 cycles,
150,000 gates and five minutes. The local dashboard has no login. The
controller and gate workers share an ephemeral HMAC secret and database
credentials within their private network. Only the controller publishes a loopback port. The
journal grows until the stack is removed.

To run a program without the browser, send JSON to the controller. The
response is newline-delimited JSON with layer, step and done or error events.

```sh
curl -NsS http://127.0.0.1:8091/api/run -H 'Content-Type: application/json' \
  -d '{"Level":9,"ID":"squares","Program":"LDI R1 5\nLDI R2 12\nMUL R3 R1 R1\nMUL R4 R2 R2\nADD R0 R3 R4\nHALT"}' \
  | tail -1
```

Reuse the same ID, source and level for replay within this stack. Omit ID for
a fresh run. `GET /api/levels` returns the example programs and
`GET /api/runs/{id}` returns the journal status for a batch's Run ID.
`GET /api/cluster` lists worker reports. To resize one gate, send
`POST /api/scale` with `{"Gate":"XOR","Replicas":2}`. A successful resize
returns 204. A running program or another resize returns 409.

## Verify

From the repository root, run tests with Go 1.26+. The distributed check
also uses Docker Compose.

```sh
go -C examples/virtualcpu test -race ./...
make check-virtualcpu
```

The [Go tests](machine/machine_test.go) evaluate the wiring locally. The
Before the [distributed check](docker_test.go) runs, the launcher starts a new
project on an ephemeral port. The check
stops XOR, observes a pending Redis command and restarts the worker.
It compares the reported workers to container IDs and every level 9 batch
to Relay's journal. It verifies replay without new handler attempts,
scales AND up and down, checks the reported work, changes the operands
and verifies the output and work estimates at every level. It also checks RISC-V calls,
backward branches, initial data, hex compatibility and diagnostics.
