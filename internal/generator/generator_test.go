package generator

import (
	"go/parser"
	"go/token"
	"strings"
	"testing"
)

const fixture = `package contracts
import "github.com/stremovskyy/relay"
//relay:plan Create Request Ready
//relay:service storage
type Storage interface {
 //relay:undo Release
 Allocate(relay.Call, Request) (Ready,error)
 Release(relay.Call, relay.Compensation[Request,Ready]) (relay.Unit,error)
}
type Request struct { Name string }
type Ready struct { ID string }
`

func TestGeneratesTypedBindingsAndPlan(t *testing.T) {
	raw, err := Generate("contracts.go", []byte(fixture))
	if err != nil {
		t.Fatal(err)
	}

	s := string(raw)

	for _, part := range []string{"BindStorage(server Storage)", "type CreatePlan struct", "AllocateEach(", "WithCompensation[Request, Ready]", "func (r StorageAllocateResult) ID()", "func (c *CreateClient) Create("} {
		if !strings.Contains(s, part) {
			t.Errorf("missing %s", part)
		}
	}

	if _, err = parser.ParseFile(token.NewFileSet(), "relay_gen.go", raw, parser.AllErrors); err != nil {
		t.Fatal(err)
	}

	again, err := Generate("contracts.go", []byte(fixture))

	if err != nil || string(raw) != string(again) {
		t.Fatal("nondeterministic generation", err)
	}
}

func TestRejectsMissingCompensation(t *testing.T) {
	source := strings.Replace(
		fixture,
		"Release(relay.Call, relay.Compensation[Request,Ready]) (relay.Unit,error)",
		"",
		1,
	)

	if _, err := Generate("x.go", []byte(source)); err == nil {
		t.Fatal("accepted missing compensation")
	}
}

func TestRejectsWrongScope(t *testing.T) {
	source := strings.Replace(fixture, "Allocate(relay.Call, Request)", "Allocate(string, Request)", 1)

	if _, err := Generate("x.go", []byte(source)); err == nil {
		t.Fatal("accepted invalid handler")
	}
}
