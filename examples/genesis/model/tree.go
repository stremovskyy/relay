package model

import "math"

// Theta is the maximum width/distance ratio for replacing a cell by its
// center of mass. Zero opens every cell.
const Theta = 0.7

type Point struct {
	Position Vec
	Mass     float64
}

// Cells are in depth-first order. Next skips all descendants. A leaf has
// no descendants and contains a small range of individual sources.
type Cell struct {
	Center           Vec
	Mass, Width      float64
	First, End, Next uint32
}

// Rank maps the original star index to its position in spatial order.
// A cell contains a target exactly when First <= Rank[target] < End.
type Tree struct {
	Cells  []Cell
	Points []Point
	Rank   []uint32
}

// Build constructs one octree from a frozen frame of positive-mass stars.
func Build(bodies []Body) *Tree {
	n := len(bodies)
	tree := &Tree{Cells: make([]Cell, 0, n), Points: make([]Point, n), Rank: make([]uint32, n)}

	if n == 0 {
		return tree
	}

	low, high := bodies[0].Position, bodies[0].Position
	order := make([]int, n)

	for i, b := range bodies {
		order[i] = i

		for k, x := range b.Position {
			low[k] = min(low[k], x)
			high[k] = max(high[k], x)
		}
	}

	var center Vec
	var width float64

	for k := range 3 {
		center[k] = (low[k] + high[k]) / 2
		width = max(width, high[k]-low[k])
	}

	b := builder{tree: tree, bodies: bodies, order: order, scratch: make([]int, n)}
	b.split(0, n, center, width, 0)

	for rank, i := range order {
		tree.Points[rank] = Point{bodies[i].Position, bodies[i].Mass}
		tree.Rank[i] = uint32(rank)
	}

	return tree
}

type builder struct {
	tree           *Tree
	bodies         []Body
	order, scratch []int
}

func octant(p, center Vec) int {
	child := 0

	for k, x := range p {
		if x >= center[k] {
			child |= 1 << k
		}
	}

	return child
}

func (b *builder) split(first, end int, center Vec, width float64, depth int) {
	cell := Cell{Width: width, First: uint32(first), End: uint32(end)}
	var counts [8]int

	for _, i := range b.order[first:end] {
		body := &b.bodies[i]
		counts[octant(body.Position, center)]++
		cell.Mass += body.Mass

		for k, x := range body.Position {
			cell.Center[k] += x * body.Mass
		}
	}

	for k := range 3 {
		cell.Center[k] /= cell.Mass
	}

	t := b.tree
	index := len(t.Cells)
	t.Cells = append(t.Cells, cell)

	// Coincident stars may never separate. Keep them together in a leaf.
	if end-first > 4 && width > 0 && depth < 32 {
		var offsets [8]int

		for j := 1; j < 8; j++ {
			offsets[j] = offsets[j-1] + counts[j-1]
		}

		for _, i := range b.order[first:end] {
			child := octant(b.bodies[i].Position, center)
			b.scratch[offsets[child]] = i
			offsets[child]++
		}

		copy(b.order[first:end], b.scratch[:end-first])

		for j, count := range counts {
			if count == 0 {
				continue
			}

			child := center

			for k := range 3 {
				if j&(1<<k) == 0 {
					child[k] -= width / 4
				} else {
					child[k] += width / 4
				}
			}

			b.split(first, first+count, child, width/2, depth+1)
			first += count
		}
	}

	t.Cells[index].Next = uint32(len(t.Cells))
}

// Forces returns accelerations in target order and the number of individual
// stars or aggregate masses used. All blocks traverse the same immutable tree.
func (t *Tree) Forces(start, end int, theta float64) ([]Vec, int) {
	out := make([]Vec, end-start)
	terms := 0

	for i := start; i < end; i++ {
		rank := t.Rank[i]
		p := t.Points[rank].Position
		var a Vec

		for j := uint32(0); j < uint32(len(t.Cells)); {
			c := &t.Cells[j]
			x, y, z := c.Center[0]-p[0], c.Center[1]-p[1], c.Center[2]-p[2]
			d2 := x*x + y*y + z*z

			if (rank < c.First || rank >= c.End) && c.Width*c.Width < theta*theta*d2 {
				a.add(x, y, z, d2, c.Mass)
				terms++
				j = c.Next
				continue
			}

			j++

			if j < c.Next {
				// The next entry is the first child. Otherwise this is a leaf.
				continue
			}

			for k := c.First; k < c.End; k++ {
				if k == rank {
					continue
				}

				q := &t.Points[k]
				dx, dy, dz := q.Position[0]-p[0], q.Position[1]-p[1], q.Position[2]-p[2]
				a.add(dx, dy, dz, dx*dx+dy*dy+dz*dz, q.Mass)
				terms++
			}
		}

		out[i-start] = a
	}

	return out, terms
}

func (a *Vec) add(x, y, z, d2, mass float64) {
	r2 := d2 + Softening*Softening
	scale := mass / (r2 * math.Sqrt(r2))
	a[0] += x * scale
	a[1] += y * scale
	a[2] += z * scale
}
