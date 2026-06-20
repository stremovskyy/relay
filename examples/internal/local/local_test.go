package local

import (
	"strings"
	"testing"
)

func TestRequiredConfiguration(t *testing.T) {
	oldFile, oldClient, oldService, oldCheck := *file, *Client, *Service, *check
	t.Cleanup(func() { *file, *Client, *Service, *check = oldFile, oldClient, oldService, oldCheck })
	*file = "-"

	for _, k := range []string{"MYSQL_DSN", "REDIS_URL", "RELAY_HMAC_KEY"} {
		t.Setenv(k, "")
	}

	if err := load(); err == nil || !strings.Contains(err.Error(), "MYSQL_DSN, REDIS_URL, RELAY_HMAC_KEY") {
		t.Fatal("missing worker configuration", err)
	}

	*Client = true

	if err := load(); err == nil || !strings.Contains(err.Error(), "MYSQL_DSN;") {
		t.Fatal("missing client configuration", err)
	}

	t.Setenv("MYSQL_DSN", "disposable")

	if err := load(); err != nil {
		t.Fatal(err)
	}

	*Service = "worker"

	if err := load(); err == nil {
		t.Fatal("accepted -client and -service")
	}

	*Service = ""
	*check = true

	if err := load(); err == nil {
		t.Fatal("accepted -client and -check")
	}
}

func TestQueueIsolation(t *testing.T) {
	prefix := strings.Repeat("n", 64)
	t.Setenv("RELAY_NAMESPACE", prefix)
	first, err := queueNamespace("quickstart", true)
	if err != nil {
		t.Fatal(err)
	}

	second, err := queueNamespace("quickstart", true)

	if err != nil || first == second || len(first) != 64 || len(second) != 64 {
		t.Fatal(first, second, err)
	}

	if ns, err := queueNamespace("restart", false); err != nil || ns != prefix {
		t.Fatal("restart namespace", ns, err)
	}

	*Key = "repeat"
	t.Cleanup(func() { *Key = "" })

	if ns, err := queueNamespace("quickstart", true); err != nil || ns != prefix {
		t.Fatal("replay namespace", ns, err)
	}

	*Key = ""
	t.Setenv("RELAY_NAMESPACE", prefix+"!")

	if _, err := queueNamespace("quickstart", true); err == nil {
		t.Fatal("invalid namespace prefix accepted")
	}
}
