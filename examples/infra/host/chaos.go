package host

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"time"
)

var faults = []string{"error", "crash", "delay", "network"}

func (p Project) chaosSettings() ([]string, []string, error) {
	if os.Getenv("RELAY_DEMO_CHAOS") != "1" {
		return nil, nil, fmt.Errorf("enable Chaos through the demo launcher")
	}

	roles := demoWorkers[p.demo]

	if role := os.Getenv("CHAOS_SERVICE"); role != "" {
		if !slices.Contains(roles, role) {
			return nil, nil, fmt.Errorf("CHAOS_SERVICE must be one of %s", strings.Join(roles, ", "))
		}

		roles = []string{role}
	}

	mode := os.Getenv("CHAOS")

	if mode == "1" || mode == "random" || mode == "check" {
		return roles, faults, nil
	}

	if !slices.Contains(faults, mode) {
		return nil, nil, fmt.Errorf("invalid Chaos mode %q", mode)
	}

	return roles, []string{mode}, nil
}

func (p Project) ValidateChaos() error {
	_, _, err := p.chaosSettings()

	return err
}

func (p Project) inject(ctx context.Context, role, kind string) (string, func() error, error) {
	if os.Getenv("RELAY_DEMO_CHAOS") != "1" || !slices.Contains(demoWorkers[p.demo], role) ||
		!slices.Contains(faults, kind) {
		return "", nil, fmt.Errorf("invalid demo fault: %s %s", role, kind)
	}

	active, err := p.running(ctx, role)
	if err != nil {
		return "", nil, err
	}

	if len(active) == 0 {
		return "", nil, fmt.Errorf("no running %s workers", role)
	}

	worker := active[rand.IntN(len(active))]
	label := fmt.Sprintf("[chaos] %s/%s %s", role, worker[:12], kind)
	timeout := 20 * time.Second

	var undo []string

	switch kind {
	case "error", "crash":
		signal := "USR1"

		if kind == "crash" {
			signal = "USR2"
		}

		if _, err := docker(ctx, timeout, "kill", "--signal", signal, worker); err != nil {
			return "", nil, err
		}

		fmt.Println(label, "armed for the next attempt")

		return worker, func() error { return nil }, nil

	case "delay":
		if _, err := docker(ctx, timeout, "pause", worker); err != nil {
			return "", nil, err
		}

		undo = []string{"unpause", worker}

	case "network":
		network := p.name + "_default"

		if _, err := docker(ctx, timeout, "network", "disconnect", network, worker); err != nil {
			return "", nil, err
		}

		undo = []string{"network", "connect", "--alias", role, network, worker}
	}

	fmt.Println(label, "started")

	return worker, func() error {
		_, err := docker(context.Background(), timeout, undo...)
		if err == nil {
			fmt.Println(label, "restored")
		}

		return err
	}, nil
}

func (p Project) restartCrashed(ctx context.Context) error {
	const timeout = 20 * time.Second
	out, err := docker(
		ctx,
		timeout,
		"ps",
		"-aq",
		"--filter",
		"exited=70",
		"--filter",
		"label=com.docker.compose.project="+p.name,
	)
	if err != nil {
		return err
	}

	for _, worker := range strings.Fields(out) {
		if !containerID.MatchString(worker) {
			return fmt.Errorf("unexpected container ID: %q", worker)
		}

		role, err := docker(
			ctx,
			timeout,
			"inspect",
			"--format",
			`{{index .Config.Labels "com.docker.compose.service"}}`,
			worker,
		)
		if err != nil {
			return err
		}

		if slices.Contains(demoWorkers[p.demo], role) {
			if _, err := docker(ctx, timeout, "start", worker); err != nil {
				return err
			}

			fmt.Printf("[chaos] %s/%s restarted\n", role, worker)
		}
	}

	return nil
}

func (p Project) RunChaos(ctx context.Context) error {
	roles, kinds, err := p.chaosSettings()
	if err != nil {
		return err
	}

	if os.Getenv("CHAOS") == "check" {
		return fmt.Errorf("run Chaos checks through make check-chaos")
	}

	fmt.Println("[chaos] enabled for", strings.Join(roles, ", "))
	next := time.Now().Add(8 * time.Second)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}

		if err := p.restartCrashed(ctx); err != nil && ctx.Err() == nil {
			fmt.Println("[chaos]", err)
		}

		if time.Now().Before(next) {
			continue
		}

		next = time.Now().Add(10*time.Second + rand.N(9*time.Second))
		_, restore, err := p.inject(ctx, roles[rand.IntN(len(roles))], kinds[rand.IntN(len(kinds))])
		if err == nil {
			select {
			case <-ctx.Done():
			case <-time.After(2*time.Second + rand.N(2*time.Second)):
			}

			err = restore()
		}

		if err != nil && !errors.Is(err, context.Canceled) {
			fmt.Println("[chaos]", err)
		}
	}
}
