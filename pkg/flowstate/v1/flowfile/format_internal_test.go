package flowfile

import (
	"bytes"
	"testing"
	"time"

	"github.com/goccy/go-yaml/ast"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	v1 "github.com/picatz/flowstate/pkg/flowstate/v1"
)

// TestACommentOnAContainerItselfIsNeverSilentlyDeleted is the review finding:
// prose above an inline `{}` hangs off the container node, and a collector
// that only read entry comments never saw it, so the formatter deleted it
// without even the refusal. The contract this pins is preserved-or-refused;
// which of the two the renderer can manage may change, silence may not.
func TestACommentOnAContainerItselfIsNeverSilentlyDeleted(t *testing.T) {
	t.Parallel()

	source := []byte(`edition: v2026.4
name: container-comment
vars:
  # deliberately empty, and the reason lives in this comment
  {}
steps:
  - id: greet
    log:
      message: hello
`)

	wf, _, err := Parse(source)
	require.NoError(t, err)

	out, err := Format(source, wf)
	if err != nil {
		var diagnostics Diagnostics
		require.ErrorAs(t, err, &diagnostics,
			"a container comment that cannot be carried must refuse with a position, not fail opaquely")
		return
	}

	assert.Contains(t, string(out), "deliberately empty",
		"the formatter neither carried the container's comment nor refused; it was silently deleted")
}

// TestFormatRefusesSourceBeyondTheByteBound pins the other review finding: the
// exported entry point parses bytes an outside party wrote, so it holds the
// same byte bound Parse and Fix do rather than assuming its caller compiled
// the source first.
func TestFormatRefusesSourceBeyondTheByteBound(t *testing.T) {
	t.Parallel()

	oversized := bytes.Repeat([]byte{'#'}, maxBytes+1)

	_, err := Format(oversized, &v1.Workflow{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "bytes",
		"the refusal should say what bound was exceeded")
}

// A miss under a short list must not scan every unrelated comment (invariant 5).
// Growing the index 64-fold adds six binary search comparisons, but multiplies
// the cost of a full scan by 64. Keep setup outside the timed region and take
// the fastest of repeated batches to discount scheduling pauses.
func TestCommentLookupGrowth(t *testing.T) {
	steps := childPath("", "steps")
	measure := func(size int) time.Duration {
		comments := make(map[commentAnchor]*ast.CommentGroupNode, size)
		for i := range size {
			comments[commentAnchor{path: childPath(steps, indexStep(i))}] = nil
		}
		index := indexComments(comments)
		// A scan that stops at the first greater path must also visit every step.
		last := childPath(steps, indexStep(size-1))
		argv := childPath(childPath(last, "exec"), "argv")
		batch := func() time.Duration {
			start := time.Now()
			for range 8192 {
				if index.within(argv, 2) {
					t.Fatal("an unrelated comment forced the list into a block")
				}
			}
			return time.Since(start)
		}
		return min(batch(), batch(), batch())
	}

	small, large := measure(128), measure(8192)
	assert.Less(t, large, 12*small, "128 comments: %v, 8192 comments: %v", small, large)
}
