# Add the squares of two numbers

Run this from the repository root with Go 1.26+, Make, Bash and Docker Compose.

```sh
make quickstart
```

```text
square [3 4] -> [9 16]
sum [9 16] -> 25
```

The `squares` worker computes 3² and 4² independently. Relay saves each
result in MySQL. Once both are ready, the `totals` worker adds 9 and 16.
The command also runs a [restart example](../restart/README.md) and
removes the temporary MySQL and Redis containers.

## Read the plan

The [plan](contracts/plan.go) connects two operations in plain Go.

```go
squares := relay.Each(b, Square, numbers)
result := relay.CallTask(b, Sum, squares)
```

`Each` keeps the input order even if 4² finishes first. `Sum` takes the
saved slice. [main.go](main.go) binds both functions with `relay.Bind`.
The [Go-only test](../../quickstart_test.go) shows what happens when the
first attempt to add the squares fails.

## Try other numbers

After [setup](../README.md#setup), run both workers with your own inputs.

```sh
go -C examples run ./quickstart -a -5 -b 12
# square [-5 12] -> [25 144]
# sum [25 144] -> 169
```

Use integers from −2,147,483,647 to 2,147,483,647 so both squares fit in the sum.

## Run the services separately

After setup, open three terminals in the repository root. Start the first
worker and submit a calculation while the second worker is offline.

```sh
# Terminal 1
go -C examples run ./quickstart -service squares

# Terminal 2
go -C examples run ./quickstart -client -key calculation -a 3 -b 4
```

The client waits. The squares are saved in MySQL. Start the second worker
within a minute to see the client finish.

```sh
# Terminal 3
go -C examples run ./quickstart -service totals
```

Look for `"state":"SUCCEEDED"` and `"result":{"squares":[9,16],"total":25}`
in the client's JSON. If the client times out, repeat its command with the
same key. Relay reopens the saved run. Each square should show `"attempt":1`.

Change either number while keeping the key to see an idempotency conflict.
Use a fresh key for a new calculation. Stop the workers with Ctrl+C.
