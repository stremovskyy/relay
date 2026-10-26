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

	for _, part := range []string{
		"BindStorage(server Storage) *relay.Service",
		"type CreatePlan struct",
		`relay.NewOperation[Request, Ready](relay.NewService("storage"), "allocate").Reversible()`,
		"relay.WithCompensation[Request, Ready](StorageAllocateOperation.Bind(server.Allocate), server.Release)",
		"func (p StoragePlan) Allocate(arg0 relay.Ref[Request]) relay.Ref[Ready]",
		"return relay.CallTask(p.builder, StorageAllocateOperation, arg0)",
	} {
		if !strings.Contains(s, part) {
			t.Errorf("missing %s", part)
		}
	}

	for _, part := range []string{"AllocateEach(", "StorageAllocateResult", "CreateClient", ".Submit(", "\"context\""} {
		if strings.Contains(s, part) {
			t.Errorf("unexpected helper %s", part)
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

func TestServiceWithoutPlan(t *testing.T) {
	source := `package contracts
import (
	"github.com/stremovskyy/relay"
	clock "time"
	p "path"
)
//relay:service storage
type Storage interface {
	//relay:op lookup v2
	//relay:readonly
	Lookup(relay.Call, string) (clock.Time, error)
	Save(relay.Transaction, string) (relay.Unit, error)
}
var root = p.Clean(".")
`
	raw, err := Generate("contracts.go", []byte(source))
	if err != nil {
		t.Fatal(err)
	}

	s := string(raw)

	for _, part := range []string{
		`clock "time"`,
		`StorageLookupOperation = relay.NewOperation[string, clock.Time](relay.NewService("storage"), "lookup").Version("v2").ReadOnly()`,
		"StorageLookupOperation.Bind(server.Lookup)",
		"StorageSaveOperation.BindAtomic(server.Save)",
	} {
		if !strings.Contains(s, part) {
			t.Errorf("missing %s", part)
		}
	}

	if strings.Contains(s, "Plan") || strings.Contains(s, "relay.Builder") || strings.Contains(s, `"path"`) {
		t.Fatalf("unexpected plan helpers or unused imports:\n%s", s)
	}
}

func TestRejectsMalformedDirectives(t *testing.T) {
	for _, directive := range []string{"undo", "op", "readonly false"} {
		source := strings.Replace(fixture, "undo Release", directive, 1)

		if _, err := Generate("contracts.go", []byte(source)); err == nil {
			t.Errorf("accepted //relay:%s", directive)
		}
	}
}
