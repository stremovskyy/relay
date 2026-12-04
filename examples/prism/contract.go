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
	Trace   = child[Band, Plane]("trace", "trace-band")
	Develop = relay.NewOperation[[]Plane, Tile]("film", "develop").ReadOnly()
)

type Settings struct {
	Deep                          bool
	Scene, Mode                   string
	Width, Size, Samples, Bounces int
}

func (s Settings) Valid() bool {
	return (s.Scene == "afterglow" || s.Scene == "ion" || s.Scene == "studio") &&
		(s.Mode == "split" || s.Mode == "sample") &&
		(s.Width == 960 || s.Width == 1280 || s.Width == 1920 || s.Width == 3840) &&
		(s.Size == 48 || s.Size == 80 || s.Size == 96) &&
		s.Samples >= 1 && s.Samples <= 64 && s.Bounces >= 1 && s.Bounces <= 12
}

func (s Settings) Height() int  { return s.Width * 9 / 16 }
func (s Settings) columns() int { return (s.Width + s.Size - 1) / s.Size }
func (s Settings) Count() int   { return s.columns() * ((s.Height() + s.Size - 1) / s.Size) }

type Patch struct {
	Settings

	Frame int64
	Index int
	Probe bool
	X, Y  int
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
	Worker  string
	Rays    int64
	Micros  int64
	Attempt int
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
