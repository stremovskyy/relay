package optics

import (
	"encoding/binary"
	"math"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/prism"
)

func Develop(planes []prism.Plane) (prism.Tile, error) {
	if len(planes) != 3 || !planes[0].Patch.Valid() {
		return prism.Tile{}, relay.Reject("invalid_planes")
	}

	tile := prism.Tile{Patch: planes[0].Patch}
	box := tile.Bounds()
	count := box.Dx() * box.Dy()
	tile.Pixels = make([]byte, count*5)

	for c, plane := range planes {
		if plane.Patch != tile.Patch || plane.Channel != c || len(plane.Data) != count*4 {
			return prism.Tile{}, relay.Reject("mismatched_channels")
		}

		tile.Bands[c] = plane.Stats

		if c == 1 {
			tile.Ray = plane.Ray
		}

		for i := range count {
			v := float64(binary.LittleEndian.Uint16(plane.Data[i*4:])) / 4096
			// Filmic highlight roll-off followed by display gamma.
			v = v * (2.51*v + .03) / (v*(2.43*v+.59) + .14)
			tile.Pixels[i*5+c] = byte(255*math.Pow(min(v, 1), 1/2.2) + .5)
			tile.Pixels[i*5+3] = max(tile.Pixels[i*5+3], plane.Data[i*4+2])
			tile.Pixels[i*5+4] = max(tile.Pixels[i*5+4], plane.Data[i*4+3])
		}
	}

	return tile, nil
}
