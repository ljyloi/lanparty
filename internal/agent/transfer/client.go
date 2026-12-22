package transfer

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ljyloi/lanparty/pkg/roomcrypto"
)

const (
	defaultPullConcurrency = 4
	maxBundleBatchFiles    = 128
	maxBundleBatchBytes    = 16 << 20
	defaultTransientRetry  = 4
	maxManifestBytes       = 32 << 20 // 32 MiB hard cap against gzip bombs
	diskSpaceSafetyMargin  = 64 << 20 // 64 MiB free-space safety buffer
	maxVerifyWorkers       = 4
)

var (
	// ErrFileChanged indicates the sender returned 409 Conflict because the source file changed.
	ErrFileChanged = errors.New("source file modified during transfer (409 Conflict)")

	// ErrHashMismatch indicates downloaded bytes failed SHA-256 verification.
	ErrHashMismatch = errors.New("downloaded data failed SHA-256 verification")

	// ErrUnauthorized indicates the transfer grant token was rejected or expired (HTTP 401).
	ErrUnauthorized = errors.New("transfer grant unauthorized or expired (HTTP 401)")

	// ErrInsufficientDiskSpace indicates the destination filesystem lacks enough free space.
	ErrInsufficientDiskSpace = errors.New("insufficient free disk space")

	// diskSpaceFunc is overridable in unit tests to simulate low-disk conditions.
	diskSpaceFunc = availableDiskBytes
)

// TransferState describes the current lifecycle state of a transfer.
type TransferState string

const (
	StatePending      TransferState = "pending"
	StateProbing      TransferState = "probing"
	StateTransferring TransferState = "transferring"
	StatePaused       TransferState = "paused"
	StateCompleted    TransferState = "completed"
	StateCanceled     TransferState = "canceled"
	StateFailed       TransferState = "failed"
)

// Progress is an immutable snapshot emitted during an active pull transfer.
type Progress struct {
	TransferID       string        `json:"transfer_id"`
	State            TransferState `json:"state"`
	TransferredBytes int64         `json:"transferred_bytes"`
	SkippedBytes     int64         `json:"skipped_bytes"`
	TotalBytes       int64         `json:"total_bytes"`
	CompletedFiles   int           `json:"completed_files"`
	TotalFiles       int           `json:"total_files"`
	SkippedChunks    int           `json:"skipped_chunks"`
	TotalChunks      int           `json:"total_chunks"`
	BytesPerSec      float64       `json:"bytes_per_sec"`
	ETASeconds       int64         `json:"eta_seconds,omitempty"`
	ActiveFiles      []string      `json:"active_files,omitempty"`
	PathLabel        string        `json:"path_label,omitempty"`
	Error            string        `json:"error,omitempty"`
}

// PullOptions configures a resumable, concurrent, incremental pull from a transfer Server.
type PullOptions struct {
	TransferID            string
	BaseURL               string
	Token                 string
	DestDir               string
	Concurrency           int
	Limiter               *RateLimiter
	PathLabel             string
	ExpectedRootHash      string
	ExpectedKind          string
	ExpectedName          string
	ExpectedTotalBytes    int64
	HasExpectedTotalBytes bool
	OnManifest            func(*Manifest)
	OnProgress            func(Progress)
	OnTouch               func()
	HTTPClient            *http.Client
	RetryOn503            int
}

// PullResult summarizes a completed pull transfer.
type PullResult struct {
	Manifest         *Manifest
	TransferredBytes int64
	SkippedBytes     int64
	SkippedFiles     int
	SkippedChunks    int
	TotalBytes       int64
	TotalFiles       int
	Duration         time.Duration
}

type chunkResumeState struct {
	TransferID string `json:"transfer_id"`
	Path       string `json:"path"`
	FileSHA256 string `json:"file_sha256"`
	FileSize   int64  `json:"file_size"`
	ChunkSize  int64  `json:"chunk_size"`
	ChunkCount int    `json:"chunk_count"`
	Bitmap     []bool `json:"bitmap"`
}

// Client pulls files and directories from a remote transfer Server with incremental sync,
// chunk-level resume (.lp-part + .lp-state), LPB1 small-file batching, and SHA-256 verification.
type Client struct {
	httpClient *http.Client
}

// NewClient creates a transfer pull Client with defensive network timeouts.
func NewClient() *Client {
	dialer := &net.Dialer{
		Timeout:   8 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	return &Client{
		httpClient: &http.Client{
			Transport: &http.Transport{
				DialContext:           dialer.DialContext,
				DisableCompression:    true,
				MaxIdleConns:          16,
				MaxIdleConnsPerHost:   16,
				IdleConnTimeout:       30 * time.Second,
				ResponseHeaderTimeout: 15 * time.Second,
			},
		},
	}
}

// FetchManifest downloads and validates the Manifest from baseURL using token,
// enforcing a 32 MiB decompressed limit against gzip bombs.
func (c *Client) FetchManifest(ctx context.Context, httpClient *http.Client, baseURL, token string) (*Manifest, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if httpClient == nil {
		httpClient = c.httpClient
	}
	u := strings.TrimRight(baseURL, "/") + "/v1/manifest"

	var lastErr error
	for attempt := 0; attempt <= defaultTransientRetry; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set(TransferTokenHeader, token)
		req.Header.Set("Accept-Encoding", "gzip")

		resp, err := httpClient.Do(req)
		if err != nil {
			lastErr = fmt.Errorf("fetch manifest: %w", err)
			if attempt < defaultTransientRetry && isRetryableNetErr(ctx, err) {
				if !sleepContext(ctx, retryBackoff(attempt)) {
					return nil, ctx.Err()
				}
				continue
			}
			return nil, lastErr
		}

		m, retryable, ferr := decodeManifestResponse(ctx, resp)
		if ferr == nil {
			return m, nil
		}
		lastErr = ferr
		if retryable && attempt < defaultTransientRetry {
			if !sleepContext(ctx, retryBackoff(attempt)) {
				return nil, ctx.Err()
			}
			continue
		}
		return nil, ferr
	}
	return nil, lastErr
}

func decodeManifestResponse(ctx context.Context, resp *http.Response) (*Manifest, bool, error) {
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusUnauthorized {
		return nil, false, fmt.Errorf("fetch manifest: %w", ErrUnauthorized)
	}
	if resp.StatusCode == http.StatusServiceUnavailable {
		return nil, true, fmt.Errorf("fetch manifest: HTTP %d", resp.StatusCode)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, false, fmt.Errorf("fetch manifest: HTTP %d", resp.StatusCode)
	}

	var reader io.Reader = resp.Body
	if strings.EqualFold(resp.Header.Get("Content-Encoding"), "gzip") {
		gz, err := gzip.NewReader(io.LimitReader(resp.Body, maxManifestBytes))
		if err != nil {
			return nil, isRetryableNetErr(ctx, err), fmt.Errorf("decompress manifest: %w", err)
		}
		defer gz.Close()
		reader = gz
	}

	var m Manifest
	if err := json.NewDecoder(io.LimitReader(reader, maxManifestBytes)).Decode(&m); err != nil {
		return nil, isRetryableNetErr(ctx, err), fmt.Errorf("decode manifest: %w", err)
	}
	if err := ValidateManifest(&m); err != nil {
		return nil, false, err
	}
	return &m, false, nil
}

// Pull downloads the full manifest into opts.DestDir with incremental diffing and resume support.
func (c *Client) Pull(ctx context.Context, opts PullOptions) (*PullResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if opts.DestDir == "" {
		return nil, errors.New("destination directory is required")
	}
	concurrency := opts.Concurrency
	if concurrency <= 0 {
		concurrency = defaultPullConcurrency
	}
	maxRetries := opts.RetryOn503
	if maxRetries <= 0 {
		maxRetries = defaultTransientRetry
	}
	httpClient := opts.HTTPClient
	if httpClient == nil {
		httpClient = c.httpClient
	}

	start := time.Now()
	manifest, err := c.FetchManifest(ctx, httpClient, opts.BaseURL, opts.Token)
	if err != nil {
		return nil, err
	}

	// Verify fetched manifest matches user-approved Offer / ShelfItem metadata (prevents bait-and-switch).
	if opts.ExpectedRootHash != "" && manifest.RootHash != opts.ExpectedRootHash {
		return nil, fmt.Errorf("%w: manifest root_hash %q does not match expected %q", ErrInvalidManifest, manifest.RootHash, opts.ExpectedRootHash)
	}
	if opts.ExpectedKind != "" && manifest.Kind != opts.ExpectedKind {
		return nil, fmt.Errorf("%w: manifest kind %q does not match expected %q", ErrInvalidManifest, manifest.Kind, opts.ExpectedKind)
	}
	if opts.ExpectedName != "" && manifest.Name != opts.ExpectedName {
		return nil, fmt.Errorf("%w: manifest name %q does not match expected %q", ErrInvalidManifest, manifest.Name, opts.ExpectedName)
	}
	if opts.HasExpectedTotalBytes && manifest.TotalBytes != opts.ExpectedTotalBytes {
		return nil, fmt.Errorf("%w: manifest total_bytes %d does not match expected %d", ErrInvalidManifest, manifest.TotalBytes, opts.ExpectedTotalBytes)
	}

	// Pre-validate EVERY entry path under DestDir before touching the filesystem.
	targetPaths := make([]string, len(manifest.Entries))
	totalChunks := 0
	for i, entry := range manifest.Entries {
		p, err := roomcrypto.SafeJoinPath(opts.DestDir, entry.Path)
		if err != nil {
			return nil, fmt.Errorf("reject unsafe manifest path %q: %w", entry.Path, err)
		}
		targetPaths[i] = p
		totalChunks += len(entry.Chunks)
	}

	if opts.OnManifest != nil {
		opts.OnManifest(manifest)
	}

	if err := os.MkdirAll(opts.DestDir, 0o755); err != nil {
		return nil, fmt.Errorf("create destination dir: %w", err)
	}

	tracker := &pullTracker{
		transferID:  opts.TransferID,
		totalBytes:  manifest.TotalBytes,
		totalFiles:  manifest.FileCount,
		totalChunks: totalChunks,
		pathLabel:   opts.PathLabel,
		startedAt:   start,
		onProgress:  opts.OnProgress,
		onTouch:     opts.OnTouch,
		activeFiles: make(map[string]struct{}),
		speed:       newSpeedEstimator(start),
	}
	if tracker.transferID == "" {
		tracker.transferID = manifest.TransferID
	}
	tracker.emit(StateTransferring, "", true)

	// Partition entries into small files (LPB1 bundle) and large chunked files.
	var smallIndices []int
	var largeIndices []int
	for i, entry := range manifest.Entries {
		if entry.IsChunked() {
			largeIndices = append(largeIndices, i)
		} else {
			smallIndices = append(smallIndices, i)
		}
	}

	// 1. Check small files locally for incremental skip, then batch remaining into LPB1 bundles.
	var neededSmall []int
	var remainingDiskNeed int64
	for _, idx := range smallIndices {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		entry := manifest.Entries[idx]
		if localFileMatchesSHA256(targetPaths[idx], entry.Size, entry.SHA256) {
			tracker.addSkippedFile(entry.Size)
			continue
		}
		neededSmall = append(neededSmall, idx)
		remainingDiskNeed += entry.Size
	}

	// Account for definite disk allocation needed by large files that don't yet exist at targetPath,
	// using completed chunk bitmaps rather than sparse .lp-part apparent size.
	for _, idx := range largeIndices {
		entry := manifest.Entries[idx]
		if st, err := os.Lstat(targetPaths[idx]); err == nil && st.Mode().IsRegular() && st.Size() == entry.Size {
			// Might already match 100% (verified inside pullLargeFile before creating .lp-part).
			continue
		}
		need := entry.Size
		if rst, ok := loadResumeState(targetPaths[idx]+".lp-state", entry, manifest.ChunkSize); ok {
			var pendingBytes int64
			for k, ch := range entry.Chunks {
				if k < len(rst.Bitmap) && !rst.Bitmap[k] {
					pendingBytes += ch.Size
				}
			}
			need = pendingBytes
		}
		remainingDiskNeed += need
	}

	if remainingDiskNeed > 0 {
		if err := verifyFreeDiskSpace(opts.DestDir, remainingDiskNeed); err != nil {
			return nil, err
		}
	}

	if err := c.pullSmallBundles(ctx, httpClient, opts, manifest, targetPaths, neededSmall, maxRetries, tracker); err != nil {
		return nil, err
	}

	// 2. Pull large chunked files with incremental diff + .lp-part/.lp-state resume.
	for _, idx := range largeIndices {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := c.pullLargeFile(ctx, httpClient, opts, manifest, idx, targetPaths[idx], concurrency, maxRetries, tracker); err != nil {
			return nil, err
		}
	}

	tracker.emit(StateCompleted, "", true)
	return &PullResult{
		Manifest:         manifest,
		TransferredBytes: tracker.transferred.Load(),
		SkippedBytes:     tracker.skippedBytes.Load(),
		SkippedFiles:     int(tracker.skippedFiles.Load()),
		SkippedChunks:    int(tracker.skippedChunks.Load()),
		TotalBytes:       manifest.TotalBytes,
		TotalFiles:       manifest.FileCount,
		Duration:         time.Since(start),
	}, nil
}

func verifyFreeDiskSpace(dir string, remainingBytes int64) error {
	if remainingBytes <= 0 || diskSpaceFunc == nil {
		return nil
	}
	avail, err := diskSpaceFunc(dir)
	if err != nil {
		// If statfs is unsupported on an exotic filesystem, do not spuriously block transfers.
		return nil
	}
	req := uint64(remainingBytes)
	if req > math.MaxUint64-diskSpaceSafetyMargin {
		return fmt.Errorf("%w: requested %d bytes exceeds volume capacity", ErrInsufficientDiskSpace, remainingBytes)
	}
	required := req + diskSpaceSafetyMargin
	if avail < required {
		return fmt.Errorf("%w: need %d bytes (+%d MiB margin), available %d bytes",
			ErrInsufficientDiskSpace, remainingBytes, diskSpaceSafetyMargin>>20, avail)
	}
	return nil
}

func (c *Client) pullSmallBundles(
	ctx context.Context,
	httpClient *http.Client,
	opts PullOptions,
	manifest *Manifest,
	targetPaths []string,
	needed []int,
	maxRetries int,
	tracker *pullTracker,
) error {
	for start := 0; start < len(needed); {
		var batch []int
		var batchBytes int64
		for start < len(needed) && len(batch) < maxBundleBatchFiles {
			idx := needed[start]
			sz := manifest.Entries[idx].Size
			if len(batch) > 0 && batchBytes+sz > maxBundleBatchBytes {
				break
			}
			batch = append(batch, idx)
			batchBytes += sz
			start++
		}
		if err := c.fetchBundleBatch(ctx, httpClient, opts, manifest, targetPaths, batch, maxRetries, tracker); err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) fetchBundleBatch(
	ctx context.Context,
	httpClient *http.Client,
	opts PullOptions,
	manifest *Manifest,
	targetPaths []string,
	batch []int,
	maxRetries int,
	tracker *pullTracker,
) error {
	u := strings.TrimRight(opts.BaseURL, "/") + "/v1/bundle"

	wanted := make(map[int]bool, len(batch))
	remaining := make([]int, len(batch))
	copy(remaining, batch)
	for _, idx := range batch {
		wanted[idx] = false
	}

	var lastErr error
	for attempt := 0; attempt <= maxRetries && len(remaining) > 0; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		bodyBytes, err := json.Marshal(bundleRequest{Files: remaining})
		if err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(bodyBytes))
		if err != nil {
			return err
		}
		req.Header.Set(TransferTokenHeader, opts.Token)
		req.Header.Set("Content-Type", "application/json")

		resp, err := httpClient.Do(req)
		if err != nil {
			lastErr = fmt.Errorf("post bundle: %w", err)
			if attempt < maxRetries && isRetryableNetErr(ctx, err) {
				if !sleepContext(ctx, retryBackoff(attempt)) {
					return ctx.Err()
				}
				continue
			}
			return lastErr
		}

		if resp.StatusCode == http.StatusUnauthorized {
			resp.Body.Close()
			return fmt.Errorf("post bundle: %w", ErrUnauthorized)
		}
		if resp.StatusCode == http.StatusConflict {
			resp.Body.Close()
			return ErrFileChanged
		}
		if resp.StatusCode == http.StatusServiceUnavailable {
			resp.Body.Close()
			lastErr = fmt.Errorf("post bundle: HTTP %d", resp.StatusCode)
			if attempt < maxRetries {
				if !sleepContext(ctx, retryBackoff(attempt)) {
					return ctx.Err()
				}
				continue
			}
			return lastErr
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			return fmt.Errorf("post bundle: HTTP %d", resp.StatusCode)
		}

		streamErr := c.consumeBundleStream(ctx, resp.Body, opts, manifest, targetPaths, wanted, tracker)
		resp.Body.Close()

		// Rebuild list of still-missing files from this batch.
		nextRemaining := remaining[:0]
		for _, idx := range remaining {
			if !wanted[idx] {
				nextRemaining = append(nextRemaining, idx)
			}
		}
		remaining = nextRemaining

		if streamErr == nil && len(remaining) == 0 {
			return nil
		}

		if streamErr == nil && len(remaining) > 0 {
			streamErr = fmt.Errorf("bundle stream ended early: missing %d file(s)", len(remaining))
		}
		lastErr = streamErr

		if attempt < maxRetries && ctx.Err() == nil && (isRetryableNetErr(ctx, streamErr) || strings.Contains(streamErr.Error(), "bundle stream ended early")) {
			if !sleepContext(ctx, retryBackoff(attempt)) {
				return ctx.Err()
			}
			continue
		}
		return streamErr
	}

	if len(remaining) > 0 {
		if lastErr != nil {
			return lastErr
		}
		idx := remaining[0]
		return fmt.Errorf("bundle stream ended early: missing file %q (index %d)", manifest.Entries[idx].Path, idx)
	}
	return nil
}

func (c *Client) consumeBundleStream(
	ctx context.Context,
	body io.Reader,
	opts PullOptions,
	manifest *Manifest,
	targetPaths []string,
	wanted map[int]bool,
	tracker *pullTracker,
) error {
	reader := opts.Limiter.WrapReader(ctx, body)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		fileIdx32, data, err := ReadBundleEntry(reader)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read bundle entry: %w", err)
		}

		idx := int(fileIdx32)
		seen, ok := wanted[idx]
		if !ok || seen {
			return fmt.Errorf("%w: unexpected file index %d in bundle", ErrInvalidBundle, idx)
		}
		entry := manifest.Entries[idx]
		if int64(len(data)) != entry.Size {
			return fmt.Errorf("%w: size mismatch on %q (got %d, want %d)", ErrHashMismatch, entry.Path, len(data), entry.Size)
		}
		sum := sha256.Sum256(data)
		if hex.EncodeToString(sum[:]) != entry.SHA256 {
			return fmt.Errorf("%w: sha256 mismatch on %q", ErrHashMismatch, entry.Path)
		}

		tracker.setActiveFile(entry.Path, true)
		if err := writeFileAtomically(targetPaths[idx], data, ParseFileMode(entry.Mode), entry.MtimeUnix); err != nil {
			tracker.setActiveFile(entry.Path, false)
			return err
		}
		tracker.setActiveFile(entry.Path, false)

		wanted[idx] = true
		tracker.addTransferredBytes(entry.Size)
		tracker.addCompletedFile()
		tracker.touch()
		tracker.emit(StateTransferring, "", false)
	}
}

func rejectIfSymlink(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("refuse symlink %q: %w", path, roomcrypto.ErrUnsafePath)
	}
	return nil
}

func (c *Client) pullLargeFile(
	ctx context.Context,
	httpClient *http.Client,
	opts PullOptions,
	manifest *Manifest,
	fileIdx int,
	targetPath string,
	concurrency int,
	maxRetries int,
	tracker *pullTracker,
) error {
	entry := manifest.Entries[fileIdx]
	partPath := targetPath + ".lp-part"
	statePath := targetPath + ".lp-state"

	if err := os.MkdirAll(filepath.Dir(targetPath), 0o755); err != nil {
		return fmt.Errorf("create parent dir for %q: %w", entry.Path, err)
	}
	for _, p := range []string{targetPath, partPath, statePath, statePath + ".tmp"} {
		if err := rejectIfSymlink(p); err != nil {
			return err
		}
	}

	chunkCount := len(entry.Chunks)
	bitmap := make([]bool, chunkCount)
	reusedFromExisting := false
	resumedFromState := false

	// Case 1 (MUST run before seeding from targetPath):
	// Resume from an existing valid .lp-state + .lp-part matching FileSHA256 so pausing and
	// resuming a large-file incremental Mod update NEVER truncates already-downloaded chunks.
	if st, ok := loadResumeState(statePath, entry, manifest.ChunkSize); ok {
		if partInfo, err := os.Lstat(partPath); err == nil && partInfo.Mode().IsRegular() {
			verifyResumePartChunks(partPath, entry.Chunks, st.Bitmap)
			copy(bitmap, st.Bitmap)
			resumedFromState = true
		}
	}

	// Case 2: If no valid resume state exists, check existing completed targetPath for full
	// skip or chunk-level incremental seeding into .lp-part.
	if !resumedFromState {
		if st, err := os.Lstat(targetPath); err == nil && st.Mode().IsRegular() && st.Size() > 0 {
			matched, allMatch := checkExistingFileChunks(targetPath, entry.Chunks)
			if allMatch && st.Size() == entry.Size && localFileMatchesSHA256(targetPath, entry.Size, entry.SHA256) {
				tracker.addSkippedChunks(chunkCount, entry.Size)
				tracker.skippedFiles.Add(1)
				tracker.addCompletedFile()
				_ = os.Remove(partPath)
				_ = os.Remove(statePath)
				_ = os.Remove(statePath + ".tmp")
				tracker.emit(StateTransferring, "", false)
				return nil
			}
			matchCount := 0
			for _, ok := range matched {
				if ok {
					matchCount++
				}
			}
			if matchCount > 0 {
				if err := verifyFreeDiskSpace(opts.DestDir, entry.Size); err != nil {
					return err
				}
				if err := seedPartFromExisting(targetPath, partPath, entry, matched); err == nil {
					copy(bitmap, matched)
					reusedFromExisting = true
				}
			}
		}
	}

	// Account for already-verified chunks (either from resumed .lp-part or existing target).
	var pending []int
	var skippedInFile int
	var skippedBytesInFile int64
	var remainingChunkBytes int64
	for k, ch := range entry.Chunks {
		if bitmap[k] {
			skippedInFile++
			skippedBytesInFile += ch.Size
		} else {
			pending = append(pending, k)
			remainingChunkBytes += ch.Size
		}
	}
	if skippedInFile > 0 {
		tracker.addSkippedChunks(skippedInFile, skippedBytesInFile)
		tracker.emit(StateTransferring, "", false)
	}

	// Verify free disk space using uncompleted chunk bytes rather than sparse .lp-part apparent size.
	if remainingChunkBytes > 0 {
		if err := verifyFreeDiskSpace(opts.DestDir, remainingChunkBytes); err != nil {
			return err
		}
	}

	// Open or create .lp-part file.
	if err := rejectIfSymlink(partPath); err != nil {
		return err
	}
	flags := os.O_CREATE | os.O_RDWR
	partFile, err := os.OpenFile(partPath, flags, 0o644)
	if err != nil {
		return fmt.Errorf("open part file %q: %w", partPath, err)
	}
	partClosed := false
	closePart := func() {
		if !partClosed {
			_ = partFile.Sync()
			_ = partFile.Close()
			partClosed = true
		}
	}
	defer closePart()

	if !reusedFromExisting && !resumedFromState {
		if err := partFile.Truncate(entry.Size); err != nil {
			return fmt.Errorf("allocate part file %q: %w", partPath, err)
		}
	} else {
		if fi, err := partFile.Stat(); err == nil && fi.Size() != entry.Size {
			if err := partFile.Truncate(entry.Size); err != nil {
				return fmt.Errorf("resize part file %q: %w", partPath, err)
			}
		}
	}

	rState := &chunkResumeState{
		TransferID: tracker.transferID,
		Path:       entry.Path,
		FileSHA256: entry.SHA256,
		FileSize:   entry.Size,
		ChunkSize:  manifest.ChunkSize,
		ChunkCount: chunkCount,
		Bitmap:     bitmap,
	}
	if err := saveResumeState(statePath, rState); err != nil {
		return fmt.Errorf("save initial resume state: %w", err)
	}

	tracker.setActiveFile(entry.Path, true)
	defer tracker.setActiveFile(entry.Path, false)

	if len(pending) > 0 {
		workers := concurrency
		if workers > len(pending) {
			workers = len(pending)
		}

		pullCtx, cancelPull := context.WithCancel(ctx)
		defer cancelPull()

		jobs := make(chan int, len(pending))
		for _, k := range pending {
			jobs <- k
		}
		close(jobs)

		var (
			stateMu  sync.Mutex
			errMu    sync.Mutex
			firstErr error
			wg       sync.WaitGroup
		)
		setErr := func(e error) {
			errMu.Lock()
			if firstErr == nil {
				firstErr = e
				cancelPull()
			}
			errMu.Unlock()
		}

		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for k := range jobs {
					if err := pullCtx.Err(); err != nil {
						setErr(err)
						return
					}
					chMeta := entry.Chunks[k]
					data, err := c.fetchChunk(pullCtx, httpClient, opts, fileIdx, k, chMeta, maxRetries)
					if err != nil {
						setErr(err)
						return
					}
					if _, err := partFile.WriteAt(data, chMeta.Offset); err != nil {
						setErr(fmt.Errorf("write chunk %d of %q: %w", k, entry.Path, err))
						return
					}

					stateMu.Lock()
					rState.Bitmap[k] = true
					saveErr := saveResumeState(statePath, rState)
					stateMu.Unlock()
					if saveErr != nil {
						setErr(fmt.Errorf("persist resume state: %w", saveErr))
						return
					}

					tracker.addTransferredBytes(chMeta.Size)
					tracker.touch()
					tracker.emit(StateTransferring, "", false)
				}
			}()
		}
		wg.Wait()

		if firstErr == nil && ctx.Err() != nil {
			firstErr = ctx.Err()
		}
		if firstErr != nil {
			// Keep .lp-part and .lp-state intact on disk for subsequent resume!
			closePart()
			return firstErr
		}
	}

	for k, done := range rState.Bitmap {
		if !done {
			closePart()
			return fmt.Errorf("incomplete transfer: chunk %d of %q not completed", k, entry.Path)
		}
	}

	// All chunks downloaded & verified; close before whole-file SHA-256 verification and atomic rename (required on Windows).
	closePart()

	if !localFileMatchesSHA256(partPath, entry.Size, entry.SHA256) {
		return fmt.Errorf("%w: whole-file sha256 mismatch on %q", ErrHashMismatch, entry.Path)
	}
	if err := rejectIfSymlink(targetPath); err != nil {
		return err
	}
	// Clear read-only attribute on existing target file so Windows os.Rename succeeds cleanly.
	_ = os.Chmod(targetPath, 0o644)

	if err := os.Rename(partPath, targetPath); err != nil {
		return fmt.Errorf("finalize %q: %w", entry.Path, err)
	}
	_ = os.Remove(statePath)
	_ = os.Remove(statePath + ".tmp")

	_ = os.Chmod(targetPath, ParseFileMode(entry.Mode))
	if entry.MtimeUnix > 0 {
		t := time.Unix(entry.MtimeUnix, 0)
		_ = os.Chtimes(targetPath, t, t)
	}

	tracker.addCompletedFile()
	tracker.emit(StateTransferring, "", false)
	return nil
}

func (c *Client) fetchChunk(
	ctx context.Context,
	httpClient *http.Client,
	opts PullOptions,
	fileIdx int,
	chunkIdx int,
	meta ChunkMeta,
	maxRetries int,
) ([]byte, error) {
	u := fmt.Sprintf("%s/v1/chunk?file=%d&chunk=%d", strings.TrimRight(opts.BaseURL, "/"), fileIdx, chunkIdx)

	var lastErr error
	for attempt := 0; attempt <= maxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set(TransferTokenHeader, opts.Token)
		req.Header.Set("Accept-Encoding", "gzip")

		resp, err := httpClient.Do(req)
		if err != nil {
			lastErr = fmt.Errorf("fetch chunk %d/%d: %w", fileIdx, chunkIdx, err)
			if attempt < maxRetries && isRetryableNetErr(ctx, err) {
				if !sleepContext(ctx, retryBackoff(attempt)) {
					return nil, ctx.Err()
				}
				continue
			}
			return nil, lastErr
		}

		data, retryable, ferr := readAndVerifyChunkResponse(ctx, resp, opts.Limiter, fileIdx, chunkIdx, meta)
		if ferr == nil {
			return data, nil
		}
		lastErr = ferr
		if retryable && attempt < maxRetries {
			if !sleepContext(ctx, retryBackoff(attempt)) {
				return nil, ctx.Err()
			}
			continue
		}
		return nil, ferr
	}
	return nil, lastErr
}

func readAndVerifyChunkResponse(
	ctx context.Context,
	resp *http.Response,
	limiter *RateLimiter,
	fileIdx int,
	chunkIdx int,
	meta ChunkMeta,
) ([]byte, bool, error) {
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusUnauthorized {
		return nil, false, fmt.Errorf("fetch chunk %d/%d: %w", fileIdx, chunkIdx, ErrUnauthorized)
	}
	if resp.StatusCode == http.StatusConflict {
		return nil, false, ErrFileChanged
	}
	if resp.StatusCode == http.StatusServiceUnavailable {
		return nil, true, fmt.Errorf("fetch chunk %d/%d: HTTP %d", fileIdx, chunkIdx, resp.StatusCode)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, false, fmt.Errorf("fetch chunk %d/%d: HTTP %d", fileIdx, chunkIdx, resp.StatusCode)
	}

	limitedBody := limiter.WrapReader(ctx, resp.Body)
	var data []byte
	var err error
	if strings.EqualFold(resp.Header.Get("Content-Encoding"), "gzip") {
		raw, rerr := io.ReadAll(io.LimitReader(limitedBody, meta.Size+1<<20))
		if rerr != nil {
			return nil, isRetryableNetErr(ctx, rerr), fmt.Errorf("read gzip chunk %d/%d: %w", fileIdx, chunkIdx, rerr)
		}
		gz, gerr := gzip.NewReader(bytes.NewReader(raw))
		if gerr != nil {
			return nil, isRetryableNetErr(ctx, gerr), fmt.Errorf("gunzip chunk %d/%d: %w", fileIdx, chunkIdx, gerr)
		}
		data, err = io.ReadAll(io.LimitReader(gz, meta.Size+1))
		_ = gz.Close()
		if err != nil {
			return nil, isRetryableNetErr(ctx, err), fmt.Errorf("decompress chunk %d/%d: %w", fileIdx, chunkIdx, err)
		}
	} else {
		data, err = io.ReadAll(io.LimitReader(limitedBody, meta.Size+1))
		if err != nil {
			return nil, isRetryableNetErr(ctx, err), fmt.Errorf("read chunk %d/%d: %w", fileIdx, chunkIdx, err)
		}
	}

	if int64(len(data)) != meta.Size {
		return nil, false, fmt.Errorf("%w: chunk %d/%d size got %d want %d", ErrHashMismatch, fileIdx, chunkIdx, len(data), meta.Size)
	}
	sum := sha256.Sum256(data)
	if hex.EncodeToString(sum[:]) != meta.SHA256 {
		return nil, false, fmt.Errorf("%w: chunk %d/%d sha256 mismatch", ErrHashMismatch, fileIdx, chunkIdx)
	}
	return data, false, nil
}

func isRetryableNetErr(ctx context.Context, err error) bool {
	if err == nil || (ctx != nil && ctx.Err() != nil) {
		return false
	}
	if errors.Is(err, context.Canceled) {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return true
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		if urlErr.Timeout() {
			return true
		}
		return isRetryableNetErr(ctx, urlErr.Err)
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "unexpected eof") ||
		strings.Contains(msg, "connection refused") ||
		strings.Contains(msg, "use of closed network connection") ||
		strings.Contains(msg, "wsarecv") ||
		strings.Contains(msg, "wsasend")
}

func retryBackoff(attempt int) time.Duration {
	if attempt < 0 {
		attempt = 0
	}
	if attempt > 4 {
		attempt = 4
	}
	d := time.Duration(100<<attempt) * time.Millisecond
	if d > 2*time.Second {
		d = 2 * time.Second
	}
	return d
}

func localFileMatchesSHA256(path string, expectedSize int64, expectedSHA256 string) bool {
	st, err := os.Lstat(path)
	if err != nil || !st.Mode().IsRegular() || st.Size() != expectedSize {
		return false
	}
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()

	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return false
	}
	return hex.EncodeToString(h.Sum(nil)) == expectedSHA256
}

func maxChunkBufferSize(chunks []ChunkMeta) int64 {
	var maxSz int64
	for _, ch := range chunks {
		if ch.Size > maxSz {
			maxSz = ch.Size
		}
	}
	if maxSz <= 0 {
		return DefaultChunkSize
	}
	return maxSz
}

func checkExistingFileChunks(path string, chunks []ChunkMeta) ([]bool, bool) {
	matched := make([]bool, len(chunks))
	if len(chunks) == 0 {
		return matched, true
	}
	f, err := os.Open(path)
	if err != nil {
		return matched, false
	}
	defer f.Close()

	bufSz := maxChunkBufferSize(chunks)
	workers := runtime.GOMAXPROCS(0)
	if workers > maxVerifyWorkers {
		workers = maxVerifyWorkers
	}
	if workers < 1 {
		workers = 1
	}
	if workers > len(chunks) {
		workers = len(chunks)
	}

	if workers == 1 {
		buf := make([]byte, bufSz)
		all := true
		for i, ch := range chunks {
			slice := buf[:ch.Size]
			n, rerr := f.ReadAt(slice, ch.Offset)
			if (rerr != nil && !errors.Is(rerr, io.EOF)) || int64(n) != ch.Size {
				all = false
				continue
			}
			sum := sha256.Sum256(slice)
			if hex.EncodeToString(sum[:]) == ch.SHA256 {
				matched[i] = true
			} else {
				all = false
			}
		}
		return matched, all
	}

	jobs := make(chan int, len(chunks))
	for i := range chunks {
		jobs <- i
	}
	close(jobs)

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Reuse a single chunk-sized buffer (typically 4 MiB) per worker.
			buf := make([]byte, bufSz)
			for i := range jobs {
				ch := chunks[i]
				slice := buf[:ch.Size]
				n, rerr := f.ReadAt(slice, ch.Offset)
				if (rerr != nil && !errors.Is(rerr, io.EOF)) || int64(n) != ch.Size {
					continue
				}
				sum := sha256.Sum256(slice)
				if hex.EncodeToString(sum[:]) == ch.SHA256 {
					matched[i] = true
				}
			}
		}()
	}
	wg.Wait()

	all := true
	for _, ok := range matched {
		if !ok {
			all = false
			break
		}
	}
	return matched, all
}

func seedPartFromExisting(existingPath, partPath string, entry FileEntry, matched []bool) error {
	if err := rejectIfSymlink(existingPath); err != nil {
		return err
	}
	if err := rejectIfSymlink(partPath); err != nil {
		return err
	}
	src, err := os.Open(existingPath)
	if err != nil {
		return err
	}
	defer src.Close()

	dst, err := os.OpenFile(partPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	defer dst.Close()

	if err := dst.Truncate(entry.Size); err != nil {
		return err
	}
	buf := make([]byte, maxChunkBufferSize(entry.Chunks))
	for i, ok := range matched {
		if !ok {
			continue
		}
		ch := entry.Chunks[i]
		slice := buf[:ch.Size]
		if _, err := src.ReadAt(slice, ch.Offset); err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if _, err := dst.WriteAt(slice, ch.Offset); err != nil {
			return err
		}
	}
	return dst.Sync()
}

func loadResumeState(statePath string, entry FileEntry, chunkSize int64) (*chunkResumeState, bool) {
	if err := rejectIfSymlink(statePath); err != nil {
		return nil, false
	}
	raw, err := os.ReadFile(statePath)
	if err != nil {
		return nil, false
	}
	var st chunkResumeState
	if err := json.Unmarshal(raw, &st); err != nil {
		return nil, false
	}
	if st.FileSHA256 != entry.SHA256 || st.FileSize != entry.Size ||
		st.ChunkSize != chunkSize || st.ChunkCount != len(entry.Chunks) ||
		len(st.Bitmap) != len(entry.Chunks) {
		return nil, false
	}
	return &st, true
}

func verifyResumePartChunks(partPath string, chunks []ChunkMeta, bitmap []bool) {
	if err := rejectIfSymlink(partPath); err != nil {
		for i := range bitmap {
			bitmap[i] = false
		}
		return
	}
	f, err := os.Open(partPath)
	if err != nil {
		for i := range bitmap {
			bitmap[i] = false
		}
		return
	}
	defer f.Close()

	var toVerify []int
	for i, done := range bitmap {
		if done {
			toVerify = append(toVerify, i)
		}
	}
	if len(toVerify) == 0 {
		return
	}

	bufSz := maxChunkBufferSize(chunks)
	workers := runtime.GOMAXPROCS(0)
	if workers > maxVerifyWorkers {
		workers = maxVerifyWorkers
	}
	if workers < 1 {
		workers = 1
	}
	if workers > len(toVerify) {
		workers = len(toVerify)
	}

	if workers == 1 {
		buf := make([]byte, bufSz)
		for _, i := range toVerify {
			ch := chunks[i]
			slice := buf[:ch.Size]
			n, rerr := f.ReadAt(slice, ch.Offset)
			if (rerr != nil && !errors.Is(rerr, io.EOF)) || int64(n) != ch.Size {
				bitmap[i] = false
				continue
			}
			sum := sha256.Sum256(slice)
			if hex.EncodeToString(sum[:]) != ch.SHA256 {
				bitmap[i] = false
			}
		}
		return
	}

	jobs := make(chan int, len(toVerify))
	for _, idx := range toVerify {
		jobs <- idx
	}
	close(jobs)

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Reuse a single chunk-sized buffer (typically 4 MiB) per worker.
			buf := make([]byte, bufSz)
			for i := range jobs {
				ch := chunks[i]
				slice := buf[:ch.Size]
				n, rerr := f.ReadAt(slice, ch.Offset)
				if (rerr != nil && !errors.Is(rerr, io.EOF)) || int64(n) != ch.Size {
					bitmap[i] = false
					continue
				}
				sum := sha256.Sum256(slice)
				if hex.EncodeToString(sum[:]) != ch.SHA256 {
					bitmap[i] = false
				}
			}
		}()
	}
	wg.Wait()
}

func saveResumeState(statePath string, st *chunkResumeState) error {
	raw, err := json.Marshal(st)
	if err != nil {
		return err
	}
	tmpPath := statePath + ".tmp"
	if err := rejectIfSymlink(statePath); err != nil {
		return err
	}
	if err := rejectIfSymlink(tmpPath); err != nil {
		return err
	}
	if err := os.WriteFile(tmpPath, raw, 0o644); err != nil {
		return err
	}
	return os.Rename(tmpPath, statePath)
}

func writeFileAtomically(targetPath string, data []byte, mode os.FileMode, mtimeUnix int64) error {
	if err := os.MkdirAll(filepath.Dir(targetPath), 0o755); err != nil {
		return fmt.Errorf("create parent dir: %w", err)
	}
	tmpPath := targetPath + ".lp-part"
	if err := rejectIfSymlink(targetPath); err != nil {
		return err
	}
	if err := rejectIfSymlink(tmpPath); err != nil {
		return err
	}
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("create temp file: %w", err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("write temp file: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("sync temp file: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close temp file: %w", err)
	}
	if err := rejectIfSymlink(targetPath); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	// Ensure an existing read-only target file can be replaced cleanly on Windows.
	_ = os.Chmod(targetPath, 0o644)
	if err := os.Rename(tmpPath, targetPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("rename temp file: %w", err)
	}
	_ = os.Chmod(targetPath, mode)
	if mtimeUnix > 0 {
		t := time.Unix(mtimeUnix, 0)
		_ = os.Chtimes(targetPath, t, t)
	}
	return nil
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// speedEstimator computes a smooth rolling EWMA throughput (~1.5s time constant)
// rather than a stale lifetime average.
type speedEstimator struct {
	lastSample  time.Time
	windowBytes int64
	ewma        float64
	initialized bool
}

func newSpeedEstimator(now time.Time) speedEstimator {
	return speedEstimator{lastSample: now}
}

func (s *speedEstimator) add(n int64, now time.Time) {
	if s.lastSample.IsZero() {
		s.lastSample = now
	}
	if n > 0 {
		s.windowBytes += n
	}
}

func (s *speedEstimator) sample(now time.Time) float64 {
	if s.lastSample.IsZero() {
		s.lastSample = now
		return 0
	}
	dt := now.Sub(s.lastSample).Seconds()
	const (
		minWindowSec = 0.25
		tauSec       = 1.5
	)
	if dt >= minWindowSec {
		inst := float64(s.windowBytes) / dt
		if !s.initialized {
			s.ewma = inst
			s.initialized = true
		} else {
			alpha := 1.0 - math.Exp(-dt/tauSec)
			s.ewma = alpha*inst + (1.0-alpha)*s.ewma
		}
		s.windowBytes = 0
		s.lastSample = now
		return s.ewma
	}
	if !s.initialized {
		if dt > 0 && s.windowBytes > 0 {
			return float64(s.windowBytes) / dt
		}
		return 0
	}
	return s.ewma
}

func estimateETASeconds(totalBytes, doneBytes int64, bytesPerSec float64) int64 {
	remaining := totalBytes - doneBytes
	if remaining <= 0 || bytesPerSec <= 0 {
		return 0
	}
	eta := int64(math.Ceil(float64(remaining) / bytesPerSec))
	if eta < 1 {
		eta = 1
	}
	return eta
}

type pullTracker struct {
	transferID  string
	totalBytes  int64
	totalFiles  int
	totalChunks int
	pathLabel   string
	startedAt   time.Time
	onProgress  func(Progress)
	onTouch     func()

	transferred    atomic.Int64
	skippedBytes   atomic.Int64
	skippedFiles   atomic.Int64
	skippedChunks  atomic.Int64
	completedFiles atomic.Int64

	mu          sync.Mutex
	lastEmit    time.Time
	lastTouch   time.Time
	activeFiles map[string]struct{}
	speed       speedEstimator
}

func (p *pullTracker) addTransferredBytes(n int64) {
	p.transferred.Add(n)
	p.mu.Lock()
	p.speed.add(n, time.Now())
	p.mu.Unlock()
}

func (p *pullTracker) addSkippedFile(size int64) {
	p.skippedFiles.Add(1)
	p.skippedBytes.Add(size)
	p.completedFiles.Add(1)
}

func (p *pullTracker) addSkippedChunks(count int, bytes int64) {
	p.skippedChunks.Add(int64(count))
	p.skippedBytes.Add(bytes)
}

func (p *pullTracker) addCompletedFile() {
	p.completedFiles.Add(1)
}

func (p *pullTracker) setActiveFile(name string, active bool) {
	p.mu.Lock()
	if active {
		p.activeFiles[name] = struct{}{}
	} else {
		delete(p.activeFiles, name)
	}
	p.mu.Unlock()
}

func (p *pullTracker) touch() {
	if p.onTouch == nil {
		return
	}
	now := time.Now()
	p.mu.Lock()
	shouldTouch := p.lastTouch.IsZero() || now.Sub(p.lastTouch) >= 250*time.Millisecond
	if shouldTouch {
		p.lastTouch = now
	}
	p.mu.Unlock()
	if shouldTouch {
		p.onTouch()
	}
}

func (p *pullTracker) emit(state TransferState, errMsg string, force bool) {
	if p.onProgress == nil {
		return
	}
	now := time.Now()
	p.mu.Lock()
	if !force && !p.lastEmit.IsZero() && now.Sub(p.lastEmit) < 50*time.Millisecond {
		p.mu.Unlock()
		return
	}
	p.lastEmit = now
	bps := p.speed.sample(now)
	active := make([]string, 0, len(p.activeFiles))
	for name := range p.activeFiles {
		active = append(active, name)
	}
	p.mu.Unlock()
	sort.Strings(active)

	tx := p.transferred.Load()
	skipped := p.skippedBytes.Load()
	var eta int64
	if state == StateTransferring {
		eta = estimateETASeconds(p.totalBytes, tx+skipped, bps)
	}

	p.onProgress(Progress{
		TransferID:       p.transferID,
		State:            state,
		TransferredBytes: tx,
		SkippedBytes:     skipped,
		TotalBytes:       p.totalBytes,
		CompletedFiles:   int(p.completedFiles.Load()),
		TotalFiles:       p.totalFiles,
		SkippedChunks:    int(p.skippedChunks.Load()),
		TotalChunks:      p.totalChunks,
		BytesPerSec:      bps,
		ETASeconds:       eta,
		ActiveFiles:      active,
		PathLabel:        p.pathLabel,
		Error:            errMsg,
	})
}
