package parquetw

import (
	"strconv"
	"strings"

	"github.com/xogtatech/gomainframe/copybook"
)

// findChildW locates the segment discriminator anywhere in the record, matching
// the library's canon.findChildC. The field is commonly a level below the 01,
// inside the group of fields common to every redefine view; searching only the
// direct children left segField nil and silently disabled view selection for
// the whole file. Breadth-first, so the shallowest match wins; redefine views
// and OCCURS tables are not entered (see the note on canon.findFieldC).
//
// The second result is the field's offset from the start of the record, which
// is not Node.Offset: that is relative to the parent item, and equals the
// record offset only for a direct child of the 01.
func findFieldW(root *copybook.Node, name string) (*copybook.Node, int) {
	if name == "" {
		return nil, 0
	}
	type entry struct {
		node *copybook.Node
		base int
	}
	queue := []entry{{root, 0}}
	for len(queue) > 0 {
		e := queue[0]
		queue = queue[1:]
		for _, c := range e.node.Children {
			if strings.EqualFold(c.Name, name) {
				return c, e.base + c.Offset
			}
		}
		for _, c := range e.node.Children {
			if c.IsGroup() && c.Redefines == "" && c.Occurs <= 1 && c.DependingOn == "" {
				queue = append(queue, entry{c, e.base + c.Offset})
			}
		}
	}
	return nil, 0
}

func redefineTargetsW(root *copybook.Node) map[string]bool {
	set := map[string]bool{}
	for _, c := range root.Children {
		if c.Redefines != "" {
			set[strings.ToUpper(c.Redefines)] = true
		}
	}
	return set
}

func isRedefineMemberW(n *copybook.Node, targets map[string]bool) bool {
	return n.Redefines != "" || targets[strings.ToUpper(n.Name)]
}

// readSegID decodes the segment discriminator field to its string key.
func (w *Writer) readSegID(rec []byte) string {
	n, at := w.segField, w.segFieldAt
	end := at + n.ElemLen
	if at < 0 || end > len(rec) {
		return ""
	}
	cell := rec[at:end]
	if n.Pic != nil && n.Pic.Category == copybook.CatAlnum {
		return strings.TrimRight(w.dec.String(cell), " \x00")
	}
	if iv, ok := rawIntW(n, cell); ok {
		return strconv.FormatInt(iv, 10)
	}
	return ""
}
