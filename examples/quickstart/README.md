# Pass a result between two workers

The greeter produces a draft. The formatter takes that draft and adds
the exclamation point. Run both from the [repository root](../README.md).

```sh
make quickstart
# Hello, Ada!
```

The command also runs the [restart example](../restart/README.md)
before removing MySQL and Redis.

## Change the greeting

Use the [persistent setup](../README.md#setup) for repeated runs.

```sh
go -C examples run ./quickstart -name Ada
# Hello, Ada!
```

The [plan](contracts/plan.go) passes the greeter's draft to the formatter.
In [main.go](main.go), `relay.Start` submits the workflow and `Wait` returns
the finished greeting. Try changing the punctuation in `Render`.

## Run the services separately

After `make setup`, run each command in its own terminal from the repository
root. The two workers keep running until you stop them with Ctrl+C.

```sh
go -C examples run ./quickstart -service greeter
go -C examples run ./quickstart -service formatter
go -C examples run ./quickstart -client -key hello -name Ada
```

The client prints JSON. Look for `"state":"SUCCEEDED"` and
`"result":{"text":"Hello, Ada!"}`. Repeat the client command to see the same run ID.
Changing the name while reusing the key gives an idempotency conflict.
