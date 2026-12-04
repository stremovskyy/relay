package optics

import (
	"context"
	"encoding/binary"
	"math"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/prism"
)

type Reflect func(prism.Reflection) (prism.Reflection, error)

type path struct {
	inspect Reflect
	ray     *prism.Reflection
	err     error

	*scene

	channel, limit int
	sample         bool
	seed           uint32
	rays, depth    int
}

func (p *path) random() float64 {
	p.seed ^= p.seed << 13
	p.seed ^= p.seed >> 17
	p.seed ^= p.seed << 5

	return float64(p.seed) / (1 << 32)
}

// Trace seeds by absolute pixel so moving a tile to another worker or
// changing its size produces the same samples.
func Trace(ctx context.Context, b prism.Band, reflect Reflect) (prism.Plane, error) {
	if !b.Patch.Valid() || b.Channel < 0 || b.Channel > 2 {
		return prism.Plane{}, relay.Reject("invalid_band")
	}

	set := stage(b.Scene)
	p := path{scene: &set, channel: b.Channel, limit: b.Bounces, sample: b.Mode == "sample"}
	box := b.Bounds()
	result := prism.Plane{Band: b, Data: make([]byte, 0, box.Dx()*box.Dy()*4)}
	scale := .638 / float64(b.Height())

	for y := box.Min.Y; y < box.Max.Y; y++ {
		if err := ctx.Err(); err != nil {
			return prism.Plane{}, err
		}

		for x := box.Min.X; x < box.Max.X; x++ {
			p.seed = uint32(y*b.Width+x+1) * 2654435761
			p.rays, p.depth = 0, 0
			var sum float64

			// Deep mode delegates the centre ray of every tile. A probe selects one exact pixel.
			if b.Channel == 1 && (b.Probe || b.Deep) && x == box.Min.X+box.Dx()/2 && y == box.Min.Y+box.Dy()/2 {
				p.inspect = reflect
			}

			for range b.Samples {
				u := (float64(x-b.Width/2) + p.random()) * scale
				v := (float64(b.Height()/2-y) - p.random()) * scale
				dir := vec{u, v - .116, -1 - .116*v}.unit()
				sum += p.cast(vec{0, 1.84, 6}, dir, 0, 1)
				p.inspect = nil

				if p.err != nil {
					return prism.Plane{}, p.err
				}
			}

			result.Rays += int64(p.rays)
			value := min(65535., sum*4096/float64(b.Samples)+.5)
			result.Data = binary.LittleEndian.AppendUint16(result.Data, uint16(value))
			result.Data = append(result.Data, byte(p.depth), byte(min(255, (p.rays+b.Samples/2)/b.Samples)))
		}
	}

	result.Ray = p.ray

	return result, nil
}

func (p *path) reflection(d, n vec, depth int) vec {
	if depth == 0 && p.inspect != nil {
		r, err := p.inspect(prism.Reflection{Incident: prism.XYZ{d.x, d.y, d.z}, Normal: prism.XYZ{n.x, n.y, n.z}})
		p.ray, p.err = &r, err

		if err == nil {
			return vec{r.Out[0], r.Out[1], r.Out[2]}
		}
	}

	return d.sub(n.mul(2 * n.dot(d)))
}

func (p *path) cast(o, d vec, depth int, weight float64) float64 {
	p.rays++
	p.depth = max(p.depth, depth)
	c := p.channel

	if depth >= p.limit || weight < .001 {
		return p.zenith[c]
	}

	dist := math.Inf(1)

	if d.y < -1e-5 && o.y > 1e-5 {
		dist = -o.y / d.y
	}

	var hit *sphere

	for i, b := range p.objects {
		if t := b.hit(o, d); t < dist {
			dist = t
			hit = &p.objects[i]
		}
	}

	if math.IsInf(dist, 1) {
		return p.sky(o, d, c)
	}

	pos := o.add(d.mul(dist))

	if hit == nil {
		n := vec{0, 1, 0}

		if !p.studio {
			fade := min(1., square(d.y*5))
			n = vec{
				fade * .009 * math.Sin(9*pos.x+17*pos.z),
				1,
				fade * (.014*math.Sin(33*pos.z+3*pos.x+math.Sin(11*pos.x)) + .01*math.Sin(96*pos.z+4*pos.x)),
			}.unit()
		}

		film := .017

		if p.studio && (int(math.Floor(pos.x))+int(math.Floor(pos.z)))&1 == 0 {
			film = .36
		}

		gloss := .32 + .65*math.Pow(1-math.Abs(n.dot(d)), 5)
		shade := p.illumination(pos, n)
		occlusion := 1.

		for _, b := range p.objects {
			delta := pos.sub(b.center)
			occlusion *= 1 - .88*math.Pow(b.radius*b.radius/delta.dot(delta), 2)
		}

		return occlusion * (film*shade + gloss*p.cast(pos, p.reflection(d, n, depth), depth+1, weight*gloss))
	}

	n := pos.sub(hit.center).mul(1 / hit.radius)
	inside := n.dot(d) > 0

	if inside {
		n = n.mul(-1)
	}

	cos := min(1., -d.dot(n))
	reflected := p.reflection(d, n, depth)

	switch hit.kind {
	case matte:
		return colour{.81, .025, .046}[c]*p.illumination(pos, n) + .035*p.cast(pos, reflected, depth+1, weight*.035)

	case chrome, gold:
		tint := colour{.91, .93, .98}

		if hit.kind == gold {
			tint = colour{1, .51, .17}
		}

		return tint[c] * p.cast(pos, reflected, depth+1, weight*tint[c])
	}

	// Snell's law and Schlick's approximation to the Fresnel reflectance.
	eta := 1 / colour{1.5, 1.524, 1.556}[c]
	absorption := 1.

	if inside {
		eta = 1 / eta
		absorption = math.Exp(-dist * colour{.19, .055, .012}[c])
	}

	k := 1 - eta*eta*(1-cos*cos)

	if k < 0 {
		return absorption * p.cast(pos, reflected, depth+1, weight)
	}

	refracted := d.mul(eta).add(n.mul(eta*cos - math.Sqrt(k)))
	f0 := square((1 - eta) / (1 + eta))
	f := f0 + (1-f0)*math.Pow(1-cos, 5)

	if p.sample {
		if p.random() < f {
			return absorption * p.cast(pos, reflected, depth+1, weight)
		}

		return absorption * p.cast(pos, refracted, depth+1, weight)
	}

	return absorption * (f*p.cast(pos, reflected, depth+1, weight*f) + (1-f)*p.cast(pos, refracted, depth+1, weight*(1-f)))
}

func (p *path) illumination(pos, n vec) float64 {
	amount := .035

	for _, lamp := range [...]vec{{-3, 5, 2}, {3, 3, -2}} {
		d := lamp.sub(pos)
		dist := math.Sqrt(d.dot(d))
		d = d.mul(1 / dist)
		v := max(0., n.dot(d))

		if v == 0 {
			continue
		}

		p.rays++

		for _, b := range p.objects {
			if b.hit(pos, d) < dist {
				v = 0
				break
			}
		}

		amount += v * 13 / (dist * dist)
	}

	return amount
}
