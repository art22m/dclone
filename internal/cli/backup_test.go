package cli

import (
	"bufio"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
}

// readLines is a test helper that reads all non-empty lines from a file.
func readLines(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var lines []string
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if line := sc.Text(); line != "" {
			lines = append(lines, line)
		}
	}
	return lines, sc.Err()
}

func setupChunksDir(t *testing.T, bucket string) (chunksDir, bucketDir string) {
	t.Helper()
	root := t.TempDir()
	chunksDir = filepath.Join(root, "chunks")
	bucketDir = filepath.Join(chunksDir, bucket)
	require.NoError(t, os.MkdirAll(bucketDir, 0o755))
	return
}

func TestCollectChunks_AllChunks(t *testing.T) {
	chunksDir, bucketDir := setupChunksDir(t, "mybucket")
	writeFile(t, filepath.Join(bucketDir, "chunk_0000.txt"), "key0\n")
	writeFile(t, filepath.Join(bucketDir, "chunk_0001.txt"), "key1\n")
	writeFile(t, filepath.Join(bucketDir, "chunk_0002.txt"), "key2\n")

	chunks, err := collectChunks(chunksDir, "mybucket", 0, -1)
	require.NoError(t, err)
	require.Len(t, chunks, 3)
	for i, c := range chunks {
		assert.Equal(t, i, c.index)
	}
}

func TestCollectChunks_Range(t *testing.T) {
	chunksDir, bucketDir := setupChunksDir(t, "mybucket")
	writeFile(t, filepath.Join(bucketDir, "chunk_0000.txt"), "")
	writeFile(t, filepath.Join(bucketDir, "chunk_0001.txt"), "")
	writeFile(t, filepath.Join(bucketDir, "chunk_0002.txt"), "")

	chunks, err := collectChunks(chunksDir, "mybucket", 1, 1)
	require.NoError(t, err)
	require.Len(t, chunks, 1)
	assert.Equal(t, 1, chunks[0].index)
}

func TestCollectChunks_IgnoresNonChunks(t *testing.T) {
	chunksDir, bucketDir := setupChunksDir(t, "mybucket")
	writeFile(t, filepath.Join(bucketDir, "chunk_0000.txt"), "")
	writeFile(t, filepath.Join(bucketDir, "other.txt"), "")
	writeFile(t, filepath.Join(bucketDir, "chunk_0000.txt.done"), "")

	chunks, err := collectChunks(chunksDir, "mybucket", 0, -1)
	require.NoError(t, err)
	require.Len(t, chunks, 1)
	assert.Equal(t, 0, chunks[0].index)
}

func TestCollectChunks_MissingDir(t *testing.T) {
	_, err := collectChunks(filepath.Join(t.TempDir(), "no-such-dir"), "mybucket", 0, -1)
	require.Error(t, err)
}

func TestCountLines_Normal(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f.txt")
	writeFile(t, path, "a\nb\nc\n")

	n, err := countLines(path)
	require.NoError(t, err)
	assert.Equal(t, int64(3), n)
}

func TestCountLines_EmptyLines(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f.txt")
	writeFile(t, path, "a\n\nb\n")

	n, err := countLines(path)
	require.NoError(t, err)
	assert.Equal(t, int64(2), n)
}

func TestCountLines_NotExist(t *testing.T) {
	n, err := countLines(filepath.Join(t.TempDir(), "missing.txt"))
	require.NoError(t, err)
	assert.Equal(t, int64(0), n)
}

func TestReadLines_Normal(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f.txt")
	writeFile(t, path, "key1\nkey2\nkey3")

	lines, err := readLines(path)
	require.NoError(t, err)
	assert.Equal(t, []string{"key1", "key2", "key3"}, lines)
}

func TestReadLines_SkipsEmpty(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f.txt")
	writeFile(t, path, "key1\n\nkey2\n")

	lines, err := readLines(path)
	require.NoError(t, err)
	assert.Equal(t, []string{"key1", "key2"}, lines)
}

func TestWriteErrorsFile_WritesKeys(t *testing.T) {
	path := filepath.Join(t.TempDir(), "chunk_0000.txt.errors")
	keys := []string{"a/b/c.txt", "d/e/f.txt"}

	require.NoError(t, writeErrorsFile(path, keys))

	lines, err := readLines(path)
	require.NoError(t, err)
	assert.Equal(t, keys, lines)
}

func TestWriteErrorsFile_OverwritesPrevious(t *testing.T) {
	path := filepath.Join(t.TempDir(), "chunk_0000.txt.errors")
	require.NoError(t, writeErrorsFile(path, []string{"old/key.txt"}))
	require.NoError(t, writeErrorsFile(path, []string{"new/key.txt"}))

	lines, err := readLines(path)
	require.NoError(t, err)
	assert.Equal(t, []string{"new/key.txt"}, lines)
}
