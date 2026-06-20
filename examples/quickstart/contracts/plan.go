package contracts

import "github.com/stremovskyy/relay"

var Welcome = MustWelcome("welcome", "v1", func(p *WelcomePlan) relay.Plan[Greeting] {
	draft := p.Greeter.Compose(p.Input)
	ready := p.Formatter.Render(draft)

	return relay.Plan[Greeting]{Result: ready}
})
