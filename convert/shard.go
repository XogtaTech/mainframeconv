package convert

import (
	"fmt"
	"io"
	"sync"

	"github.com/xogtatech/gomainframe/copybook"
	"github.com/xogtatech/gomainframe/reader"
	"github.com/xogtatech/mainframeconv/config"
	"github.com/xogtatech/mainframeconv/index"
	"github.com/xogtatech/mainframeconv/storage"
)

// RunFilesSharded converts a data file into a directory of Parquet part-files,
// decoding contiguous record-aligned shards in parallel (one goroutine and one
// part-file per shard). This is intra-machine parallelism — no cluster.
//
// Sharding is used only when it is safe: fixed/RDW/BDW framing, uncompressed
// input, no record_length_field/ODO (the offset index can't be built without
// decoding), and no cross-record state (generate_record_id / hierarchical
// seg-ids, whose counters must be global). Otherwise it falls back to a single
// part-file.
func RunFilesSharded(copybookPath, dataPath, outDir string, cfg config.Config, nShards int) (int, error) {
	if nShards < 1 {
		nShards = 1
	}
	cbBytes, err := readRef(cfg, copybookPath)
	if err != nil {
		return 0, err
	}
	cb := string(cbBytes)

	root, err := parseSchema(cb, cfg)
	if err != nil {
		return 0, err
	}
	rcfg, err := readerConfig(cfg, root)
	if err != nil {
		return 0, err
	}

	shardable := nShards > 1 &&
		!cfg.InputGzip &&
		cfg.RecordLengthField == "" &&
		!(copybook.HasODO(root) && cfg.VariableSizeOccurs) &&
		!cfg.GenerateRecordId &&
		cfg.SegmentIdLevel0 == ""

	if err := storage.MkdirAll(outDir); err != nil {
		return 0, err
	}
	if !shardable {
		return RunFilesWithConfig(copybookPath, dataPath, storage.Join(outDir, "part-00000"+partExt(cfg)), cfg)
	}

	// Ranged reads: each shard fetches only its own span, so a sharded run
	// against an object store never downloads the whole extract per worker.
	f, err := openInputAt(cfg, dataPath)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	size := f.Size()

	offsets, err := buildOffsets(cfg, dataPath, root, rcfg, size)
	if err != nil {
		return 0, err
	}
	if len(offsets) == 0 {
		return 0, nil
	}

	shards := index.Shards(len(offsets), nShards)
	type res struct {
		n   int
		err error
	}
	results := make([]res, len(shards))
	var wg sync.WaitGroup
	for i, sh := range shards {
		wg.Add(1)
		go func(i int, sh [2]int) {
			defer wg.Done()
			start := offsets[sh[0]]
			end := size
			if sh[1] < len(offsets) {
				end = offsets[sh[1]]
			}
			// SectionReader uses ReadAt, which is safe for concurrent use.
			sr := io.NewSectionReader(f, start, end-start)
			part := storage.Join(outDir, fmt.Sprintf("part-%05d%s", i, partExt(cfg)))
			out, err := createOutput(cfg, part)
			if err != nil {
				results[i] = res{0, err}
				return
			}
			// Close is checked: for a remote output it is the upload, and a
			// shard whose upload failed is not a shard that was written.
			n, err := RunWithConfig(cb, sr, out, cfg)
			n, err = finishOutput(out, cfg, part, n, err)
			results[i] = res{n, err}
		}(i, sh)
	}
	wg.Wait()

	total := 0
	for i, r := range results {
		if r.err != nil {
			return total, fmt.Errorf("shard %d: %w", i, r.err)
		}
		total += r.n
	}
	return total, nil
}

// RunFilesRange converts only the byte range [start,end) of a data file (end<=0
// means to EOF). The range must be record-aligned; use with an external
// orchestrator that assigns each worker a shard.
func RunFilesRange(copybookPath, dataPath, outPath string, cfg config.Config, start, end int64) (int, error) {
	cbBytes, err := readRef(cfg, copybookPath)
	if err != nil {
		return 0, err
	}
	f, err := openInputAt(cfg, dataPath)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	if end <= 0 || end > f.Size() {
		end = f.Size()
	}
	if start < 0 || start > end {
		return 0, fmt.Errorf("convert: invalid byte range [%d,%d)", start, end)
	}
	out, err := createOutput(cfg, outPath)
	if err != nil {
		return 0, err
	}
	n, rerr := RunWithConfig(string(cbBytes), io.NewSectionReader(f, start, end-start), out, cfg)
	return finishOutput(out, cfg, outPath, n, rerr)
}

// RunFilesIndexSlice converts shard `i` of `n` (0-based) by building the record
// offset index and mapping the shard to a byte range. For framework-free
// horizontal scaling: run the binary n times, once per i.
func RunFilesIndexSlice(copybookPath, dataPath, outPath string, cfg config.Config, i, n int) (int, error) {
	if n < 1 || i < 0 || i >= n {
		return 0, fmt.Errorf("convert: invalid index slice %d/%d", i, n)
	}
	cbBytes, err := readRef(cfg, copybookPath)
	if err != nil {
		return 0, err
	}
	root, err := parseSchema(string(cbBytes), cfg)
	if err != nil {
		return 0, err
	}
	// The offset index is built from framing alone. A fixed-format record
	// whose length comes from a field inside it, or from an OCCURS DEPENDING
	// ON counter, cannot be indexed without decoding it, and slicing such a
	// file by the layout's nominal length cuts records in half. (RDW and BDW
	// records carry their own lengths, so ODO is no obstacle there.)
	if cfg.RecordLengthField != "" ||
		(cfg.RecordFormat == config.FormatFixed && copybook.HasODO(root) && cfg.VariableSizeOccurs) {
		return 0, fmt.Errorf("convert: index slicing needs record boundaries the framing alone gives; " +
			"record_length_field and fixed-format OCCURS DEPENDING ON records are sized by their contents")
	}
	rcfg, err := readerConfig(cfg, root)
	if err != nil {
		return 0, err
	}
	size, err := inputSize(cfg, dataPath)
	if err != nil {
		return 0, err
	}
	offsets, err := buildOffsets(cfg, dataPath, root, rcfg, size)
	if err != nil {
		return 0, err
	}
	if len(offsets) == 0 {
		return 0, nil
	}
	shards := index.Shards(len(offsets), n)
	if i >= len(shards) {
		return 0, nil // fewer records than shards
	}
	sh := shards[i]
	start := offsets[sh[0]]
	end := size
	if sh[1] < len(offsets) {
		end = offsets[sh[1]]
	}
	return RunFilesRange(copybookPath, dataPath, outPath, cfg, start, end)
}

// buildOffsets returns record-start offsets. Fixed records are computed from the
// file size; variable records require a one-pass index scan.
func buildOffsets(cfg config.Config, dataPath string, root *copybook.Node, rcfg reader.Config, size int64) ([]int64, error) {
	if rcfg.Format == reader.Fixed {
		rl := rcfg.RecordLength
		if rl == 0 {
			rl = root.RecordLength()
		}
		if rl <= 0 {
			return nil, fmt.Errorf("convert: cannot shard fixed file with non-positive record length")
		}
		// Reject a trailing partial record for the same reason index.Build does:
		// silently dropping it would make a sharded run lose data that an
		// unsharded run of the same file refuses to read.
		if rem := size % int64(rl); rem != 0 {
			return nil, fmt.Errorf("convert: %s is not a whole number of %d-byte records (%d trailing byte(s))",
				dataPath, rl, rem)
		}
		offs := make([]int64, 0, size/int64(rl))
		for p := int64(0); p+int64(rl) <= size; p += int64(rl) {
			offs = append(offs, p)
		}
		return offs, nil
	}
	data, err := readRef(cfg, dataPath)
	if err != nil {
		return nil, err
	}
	return index.Build(data, rcfg)
}
