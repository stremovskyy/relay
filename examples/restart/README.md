# Continue in a new process

Run `make quickstart` from the repository root with [Go and Docker](../README.md)
to see a saved step survive a process exit.

## Run the processes separately

After [setup](../README.md#setup), keep Redis and MySQL running between commands.

```sh
run_id=$(go -C examples run ./restart)
go -C examples run ./restart -run "$run_id"
# RELAY / resumed
```

The first process starts only the prepare worker. It checks the saved step
with `InspectPage`, prints the run ID and exits. The second process starts
both workers. [resume](main.go) reattaches with `relay.Get` and waits for
publication without submitting another request.
