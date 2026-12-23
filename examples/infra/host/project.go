// Package host runs local example infrastructure on the developer's machine.
package host

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"time"
)

type Project struct {
	name, demo string
}

var demoWorkers = map[string][]string{
	"quickstart": {"square", "sum"},
	"genesis":    {"tree", "gravity"},
	"prism":      {"camera", "trace", "film", "mirror", "vector", "scalar"},
	"virtualcpu": {"and", "or", "xor", "not", "nand", "nor", "xnor", "mux", "shift", "reg"},
}

var (
	projectName = regexp.MustCompile(`^relay-(quickstart|genesis|prism|virtualcpu)-[0-9]+$`)
	containerID = regexp.MustCompile(`^[0-9a-f]{12,64}$`)
)

func OpenProject(demo string) (Project, error) {
	name := os.Getenv("COMPOSE_PROJECT_NAME")
	match := projectName.FindStringSubmatch(name)

	if match == nil || demo != "" && demo != match[1] {
		return Project{}, fmt.Errorf("start the disposable demo with its Make target")
	}

	return Project{name: name, demo: match[1]}, nil
}

func docker(ctx context.Context, timeout time.Duration, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	command := exec.CommandContext(ctx, "docker", args...)

	if args[0] == "logs" {
		output, err := command.CombinedOutput()

		return strings.TrimSpace(string(output)), err
	}

	output, err := command.Output()
	if err != nil {
		var stderr []byte

		if exit, ok := err.(*exec.ExitError); ok {
			stderr = exit.Stderr
		}

		return "", fmt.Errorf("docker %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(string(stderr)))
	}

	return strings.TrimSpace(string(output)), nil
}

func (p Project) Compose(ctx context.Context, args ...string) (string, error) {
	return docker(
		ctx,
		45*time.Second,
		append([]string{"compose", "--progress", "quiet", "--project-name", p.name}, args...)...,
	)
}

func (p Project) running(ctx context.Context, role string) ([]string, error) {
	out, err := p.Compose(ctx, "ps", "--status", "running", "-q", role)
	if err != nil {
		return nil, err
	}

	ids := strings.Fields(out)

	for _, id := range ids {
		if !containerID.MatchString(id) {
			return nil, fmt.Errorf("unexpected container ID for %s: %q", role, id)
		}
	}

	return ids, nil
}

// KillReplica stops one running application replica for a recovery check.
func (p Project) KillReplica(ctx context.Context, role string) error {
	if role != "caller" && !slices.Contains(demoWorkers[p.demo], role) {
		return fmt.Errorf("cannot stop demo service %q", role)
	}

	ids, err := p.running(ctx, role)
	if err != nil {
		return err
	}

	if len(ids) < 2 {
		return fmt.Errorf("need at least two replicas of %s", role)
	}

	_, err = docker(ctx, 20*time.Second, "kill", ids[0])

	return err
}
