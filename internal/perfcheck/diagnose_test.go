package perfcheck

import (
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFirstParentWindowRequiresOrderedBounds(t *testing.T) {
	line := []string{"new", "four", "three", "two", "old"}
	window, err := firstParentWindow(line, "old", "four")
	require.NoError(t, err)
	require.Equal(t, []string{"two", "three", "four"}, window)
	for _, edge := range [][2]string{{"other", "new"}, {"four", "three"}, {"old", "old"}} {
		_, err := firstParentWindow(line, edge[0], edge[1])
		require.Error(t, err)
	}
}

func TestDiagnosisCannotSucceedWithoutItsRecord(t *testing.T) {
	root := t.TempDir()
	result := diagnosis{Status: "NO_REGRESSION"}
	exit, err := publishDiagnosis(root, result, 0, nil)
	require.Error(t, err)
	require.Equal(t, failedExit, exit)
	path := filepath.Join(root, "diagnosis.json")
	exit, err = publishDiagnosis(path, result, 0, nil)
	require.NoError(t, err)
	require.Zero(t, exit)
	var stored diagnosis
	require.NoError(t, readJSON(path, &stored))
	require.Equal(t, result, stored)
}

func testPR(n int, merge, branch string) pullRequest {
	p := pullRequest{Number: n, Merge: merge, Merged: "2027-01-01T00:00:00Z"}
	p.Base.Ref = branch
	return p
}

func TestPRBoundariesGroupOnlyProvenRebaseMerges(t *testing.T) {
	shas := []string{"squash", "r1", "r2", "direct", "ambiguous", "merge"}
	links := map[string][]pullRequest{
		"squash":    {testPR(1, "squash", "main")},
		"r1":        {testPR(2, "r2", "main")},
		"r2":        {testPR(2, "r2", "main")},
		"direct":    {testPR(3, "direct", "feature")},
		"ambiguous": {testPR(4, "ambiguous", "main"), testPR(5, "ambiguous", "main")},
		"merge":     {testPR(6, "merge", "main"), testPR(7, "earlier", "main")},
	}
	require.Equal(t, []boundary{{"squash", 1}, {"r2", 2}, {"direct", 0}, {"ambiguous", 0}, {"merge", 6}}, prBoundaries(shas, links))
}

func TestBoundarySearchFindsKnownPRAndPropagatesUnknown(t *testing.T) {
	var boundaries []boundary
	for i := range 8 {
		boundaries = append(boundaries, boundary{SHA: fmt.Sprint(i), PR: i + 10})
	}
	bad := func(sha string) (bool, error) { return sha >= "3", nil }
	good, result, err := boundarySearch("base", boundaries, bad)
	require.NoError(t, err)
	require.Equal(t, "2", good)
	require.Equal(t, boundary{"3", 13}, result)
	_, _, err = boundarySearch("base", boundaries, func(string) (bool, error) {
		return false, errors.New("missing comparison")
	})
	require.ErrorContains(t, err, "missing comparison")
}
