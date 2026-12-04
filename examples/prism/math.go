package prism

import "github.com/stremovskyy/relay"

// A ray probe carries the derivation back with the reflected direction.
type XYZ [3]float64

type Reflection struct {
	Incident, Normal, Out        XYZ
	Factor                       float64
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

type Expression struct {
	A, B float64
	Op   string
}

type Number struct {
	Expression

	Value  float64
	Worker string
}

var (
	Reflect   = child[Reflection, Reflection]("mirror", "reflect")
	Dot       = child[Reflection, Reflection]("vector", "dot")
	Scale     = child[Reflection, Reflection]("vector", "scale")
	Subtract  = child[Reflection, Reflection]("vector", "subtract")
	Calculate = relay.NewOperation[Expression, Number]("scalar", "calculate").ReadOnly()
)
