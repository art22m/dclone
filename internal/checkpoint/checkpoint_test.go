package checkpoint

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIsDone_NoFile(t *testing.T) {
	chunkPath := filepath.Join(t.TempDir(), "chunk_0000.txt")
	assert.False(t, IsDone(chunkPath))
}

func TestMarkDone_CreatesFile(t *testing.T) {
	chunkPath := filepath.Join(t.TempDir(), "chunk_0000.txt")
	require.NoError(t, MarkDone(chunkPath))
}

func TestIsDone_AfterMarkDone(t *testing.T) {
	chunkPath := filepath.Join(t.TempDir(), "chunk_0000.txt")
	require.NoError(t, MarkDone(chunkPath))
	assert.True(t, IsDone(chunkPath))
}

func TestRemoveDone_Exists(t *testing.T) {
	chunkPath := filepath.Join(t.TempDir(), "chunk_0000.txt")
	require.NoError(t, MarkDone(chunkPath))
	require.NoError(t, RemoveDone(chunkPath))
	assert.False(t, IsDone(chunkPath))
}

func TestRemoveDone_NotExists(t *testing.T) {
	chunkPath := filepath.Join(t.TempDir(), "chunk_0000.txt")
	assert.NoError(t, RemoveDone(chunkPath))
}

func TestIsDoneFile_True(t *testing.T) {
	assert.True(t, IsDoneFile("chunk_0000.txt.done"))
}

func TestIsDoneFile_False(t *testing.T) {
	assert.False(t, IsDoneFile("chunk_0000.txt"))
}
