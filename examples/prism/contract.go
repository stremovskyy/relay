// Package prism defines the messages shared by the caller, trace and film services.
package prism

import (
	"image"
	"time"

	"github.com/stremovskyy/relay"
)

func child[I, O any](service, name string) relay.Operation[I, O] {
	return relay.NewOperation[I, O](service, name).ReadOnly().WithAttemptTimeout(time.Minute)
}

var (
	Expose  = child[Patch, Tile]("camera", "expose")
	Trace   = child[Band, Plane]("trace", "trace-band").WithAttemptTimeout(2 * time.Hour)
	Develop = relay.NewOperation[[]Plane, Tile]("film", "develop").ReadOnly()
)

// BrokerPoll controls how often an idle Prism replica checks its Redis queue.
const BrokerPoll = 10 * time.Millisecond

const maxWindow = 32

// Slots is the per-replica concurrency used by both Relay and the broker.
// Camera can wait for a full window and still dispatch its children.
var Slots = map[string]int{
	"caller": 4, "camera": maxWindow + 1, "trace": 4, "mirror": 8, "vector": 8, "scalar": 3, "film": 2,
}

type Settings struct {
	Level                         Level
	Packet, Window, Seconds       int
	Scene, Mode                   string
	Width, Size, Samples, Bounces int
}

func (s Settings) Valid() bool {
	switch s.Scene {
	case "afterglow", "ion", "studio", "eclipse", "aurora", "helix", "orrery", "bloom":
	default:
		return false
	}

	return (s.Mode == "split" || s.Mode == "sample") &&
		s.Level.Valid() && s.Packet >= 1 && s.Packet <= 256 &&
		(s.Width == 4 || s.Width >= 16 && s.Width <= 7680 && s.Width%16 == 0) &&
		s.Size >= 1 && s.Size <= 96 && s.Count() <= 65536 &&
		s.Samples >= 1 && s.Samples <= 1024 && s.Bounces >= 1 && s.Bounces <= 24 &&
		s.Window >= 1 && s.Window <= maxWindow && s.Seconds >= 1 && s.Seconds <= 3600
}

func (s Settings) Height() int  { return s.Width * 9 / 16 }
func (s Settings) columns() int { return (s.Width + s.Size - 1) / s.Size }
func (s Settings) Count() int   { return s.columns() * ((s.Height() + s.Size - 1) / s.Size) }

type Patch struct {
	Settings

	Frame, Until int64
	Index        int
	Probe        bool
	X, Y         int
}

func (p Patch) Bounds() image.Rectangle {
	if p.Probe {
		return image.Rect(p.X, p.Y, p.X+1, p.Y+1)
	}

	x, y := p.Index%p.columns()*p.Size, p.Index/p.columns()*p.Size

	return image.Rect(x, y, min(x+p.Size, p.Width), min(y+p.Size, p.Height()))
}

func (p Patch) Valid() bool {
	return p.Settings.Valid() && p.Index >= 0 && p.Index < p.Count() &&
		(!p.Probe || p.X >= 0 && p.X < p.Width && p.Y >= 0 && p.Y < p.Height())
}

type Band struct {
	Patch

	Channel int
}

type Stats struct {
	Work

	StartedMicros, Tests int64
	Worker               string
	Rays                 int64
	Micros               int64
	Attempt              int
}

type Plane struct {
	Band
	Stats

	Ray  *Reflection `json:",omitempty"`
	Data []byte      // per pixel: 16-bit linear intensity, maximum depth, mean ray count
}

type Tile struct {
	Patch

	Bands                  [3]Stats
	Film, Camera, Exposure string
	Ray                    *Reflection `json:",omitempty"`
	Pixels                 []byte      // interleaved sRGB, maximum depth and mean ray count
}
