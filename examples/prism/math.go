package prism

import (
	"math"

	"github.com/stremovskyy/relay"
)

type Level string

const (
	Bands  Level = "bands"
	Mirror Level = "mirror"
	Vector Level = "vector"
	Scalar Level = "scalar"
)

func (l Level) Valid() bool { return l == Bands || l == Mirror || l == Vector || l == Scalar }

// Work counts completed remote calls separately from the arithmetic they carry.
type Work struct {
	Packets, VectorCalls, ScalarCalls int64
	Units, Reflections, Scalars       int64
}

type XYZ [3]float64

// A packet contains either unit vectors or reflections. The inspector keeps
// one derivation and the renderer consumes every output lane.
type Packet struct {
	Frame                             int64
	VectorCalls, ScalarCalls, Scalars int64
	Level                             Level
	Unit                              bool
	Lanes                             []Lane
	Inspect                           int
	Stages                            []Stage
	Mirror, VectorRun                 string
}

type Lane struct {
	Incident, Normal, Out XYZ
	Factor                float64
}

type Reflection struct {
	Lane

	Mirror, MirrorRun, VectorRun string
	Stages                       []Stage
}

type Stage struct {
	Name, Worker string
	Batches      []Batch
}

type Batch struct {
	Run     string
	Results []Number
}

type Number struct {
	A, B, Value float64
	Op, Worker  string
}

// Columns carries the same primitive across independent lanes. With one
// lane every scalar task performs exactly one arithmetic operation.
type Columns struct {
	Frame int64
	Op    string
	A, B  []float64
}
type Values struct {
	Data   []float64
	Worker string
}

func CalculateColumn(e Columns) (Values, error) {
	if len(e.A) < 1 || len(e.A) > 256 || (e.Op != "sqrt" && len(e.A) != len(e.B)) {
		return Values{}, relay.Reject("invalid_column")
	}

	v := Values{Data: make([]float64, len(e.A))}

	for i, a := range e.A {
		switch e.Op {
		case "+":
			v.Data[i] = a + e.B[i]
		case "-":
			v.Data[i] = a - e.B[i]
		case "*":
			v.Data[i] = a * e.B[i]
		case "/":
			v.Data[i] = a / e.B[i]
		case "sqrt":
			v.Data[i] = math.Sqrt(a)
		default:
			return Values{}, relay.Reject("invalid_operator")
		}

		if math.IsInf(v.Data[i], 0) || math.IsNaN(v.Data[i]) {
			return Values{}, relay.Reject("invalid_result")
		}
	}

	return v, nil
}

var (
	Transform = child[Packet, Packet]("mirror", "transform")
	Dot       = child[Packet, Packet]("vector", "dot")
	Factor    = child[Packet, Packet]("vector", "factor")
	Apply     = child[Packet, Packet]("vector", "apply")
	Calculate = relay.NewOperation[Columns, Values]("scalar", "calculate").ReadOnly()
)

func (p Packet) Valid() bool {
	return p.Level.Valid() && p.Level != Bands && len(p.Lanes) > 0 && len(p.Lanes) <= 256 && p.Inspect >= -1 &&
		p.Inspect < len(p.Lanes)
}
