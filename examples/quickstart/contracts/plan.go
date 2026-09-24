package contracts

import "github.com/stremovskyy/relay"

var (
	Compose = relay.Op[Request, Draft]("greeter", "compose", "v1", relay.ReadOnly())
	Render  = relay.Op[Draft, Greeting]("formatter", "render", "v1", relay.ReadOnly())
)

var Welcome = relay.MustDefine("welcome", "v1", func(b *relay.Builder, in relay.Ref[Request]) relay.Plan[Greeting] {
	draft := relay.CallTask(b, Compose, in)
	ready := relay.CallTask(b, Render, draft)

	return relay.Plan[Greeting]{Result: ready}
})
