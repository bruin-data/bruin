package jinja

import (
	"bytes"
	"strings"

	controls "github.com/nikolalohinski/gonja/v2/builtins/control_structures"
	"github.com/nikolalohinski/gonja/v2/exec"
	"github.com/nikolalohinski/gonja/v2/nodes"
)

// SourceMap records the byte ranges written by each executed template node.
type SourceMap struct {
	Rendered          string
	preamble, skipped int
	spans             []outputSpan
}

type outputSpan struct {
	start, end, source int
	callEnd            int
}

func (r *Renderer) WithSourceMap(m *SourceMap) *Renderer {
	clone := *r
	clone.sourceMap = m
	return &clone
}

// Wrap the parsed nodes rather than inserting markers into the template. This
// preserves whitespace control, and each loop iteration records its own spans.
func (m *SourceMap) trace(body []nodes.Node) {
	for i, n := range body {
		switch node := n.(type) {
		case *nodes.Data, *nodes.Output:
			body[i] = &nodes.ControlStructureBlock{Location: n.Position(), ControlStructure: &mappedNode{n, m}}
		case *nodes.ControlStructureBlock:
			switch block := node.ControlStructure.(type) {
			case *controls.ForControlStructure:
				m.trace(block.BodyWrapper.Nodes)
				if block.EmptyWrapper != nil {
					m.trace(block.EmptyWrapper.Nodes)
				}
			case *controls.IfControlStructure:
				for _, branch := range block.Wrappers {
					m.trace(branch.Nodes)
				}
			}
		}
	}
}

type mappedNode struct {
	nodes.Node
	m *SourceMap
}

func (n *mappedNode) Execute(r *exec.Renderer, _ *nodes.ControlStructureBlock) error {
	buf, ok := r.Output.(*bytes.Buffer)
	if !ok {
		_, err := r.Visit(n.Node)
		return err
	}
	start := buf.Len()
	_, err := r.Visit(n.Node)
	if err != nil || buf.Len() == start {
		return err
	}
	s := outputSpan{start: start, end: buf.Len(), source: n.Position().Pos - n.m.preamble}
	switch node := n.Node.(type) {
	case *nodes.Data:
		s.source += strings.Index(node.Data.Val, string(buf.Bytes()[start:]))
	case *nodes.Output:
		s.callEnd = node.End.Pos + len(node.End.Val) - n.m.preamble
	}
	n.m.spans = append(n.m.spans, s)
	return nil
}

// SourceRange maps a half-open rendered byte range to the original template.
// A generated value points to its entire expression, not inside the macro body.
func (m *SourceMap) SourceRange(start, end int) (int, int, bool) {
	start += m.skipped
	end += m.skipped
	first := -1
	for _, s := range m.spans {
		if s.start <= start && start < s.end {
			first = s.source
			if s.callEnd == 0 {
				first += start - s.start
			}
		}
		if first >= 0 && end <= s.end {
			last := s.callEnd
			if last == 0 {
				last = s.source + end - s.start
			}
			return first, last, last >= first
		}
	}
	return 0, 0, false
}
