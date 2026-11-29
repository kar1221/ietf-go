package rsync

import (
	"bufio"
	"context"
	"fmt"
	"iter"
	"os"
	"os/exec"
	"path"
	"regexp"
	"strings"

	"github.com/kar1221/ietf/internal/logger"
)

var (
	log     = logger.New("rsync")
	mboxSep = regexp.MustCompile(`^From \S+[ \t]+(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun)[ \t]+(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[ \t]+\d{1,2}[ \t]+\d{2}:\d{2}:\d{2}[ \t]+\d{4}$`)
)

const (
	endPoint     = "rsync.ietf.org::mailman-archive/"
	maxChunkSize = 1_000_000
)

type MBox struct {
	dataPath     string
	workingGroup string
}

func NewMBox(dataPath, workingGroup string) (*MBox, error) {
	dir := path.Join(dataPath, workingGroup)

	info, err := os.Stat(dir)
	if err != nil || !info.IsDir() || !isReadable(dir) {
		return nil, fmt.Errorf("rsync: open working group %q: %w", workingGroup, err)
	}

	return &MBox{dataPath: dataPath, workingGroup: workingGroup}, nil
}

func (m *MBox) workingGroupExistsOnRemote(ctx context.Context, workingGroup string) bool {
	cmd := exec.CommandContext(ctx, "rsync",
		"--list-only",
		"--",
		endPoint+workingGroup,
	)

	err := cmd.Run()
	log.Debug(err.Error())

	return err == nil
}

func (m *MBox) FetchWorkingGroup(ctx context.Context, path, workingGroup string) error {
	exists := m.workingGroupExistsOnRemote(ctx, workingGroup)
	if !exists {
		return fmt.Errorf("rsync: file %q doesn't exist", workingGroup)
	}

	cmd := exec.CommandContext(ctx, "rsync",
		"-rltpvz0",
		"--partial",
		"--safe-links",
		endPoint+workingGroup,
		path,
	)

	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	if err := cmd.Run(); err != nil {
		return fmt.Errorf("rsync: error syncing %q: %w", workingGroup, err)
	}

	log.Info("synced working group", "working_group", workingGroup)
	return nil
}

func (m *MBox) GetSyncedMboxs() ([]string, error) {
	path := path.Join(m.dataPath, m.workingGroup)
	entries, err := os.ReadDir(path)
	if err != nil {
		return nil, fmt.Errorf("rsync: read dir %q: %w", path, err)
	}

	mboxs := make([]string, 0, len(entries))

	for _, e := range entries {
		if e.IsDir() {
			continue
		}

		mboxs = append(mboxs, strings.ReplaceAll(e.Name(), ".mail", ""))
	}

	return mboxs, nil
}

func (m *MBox) Read(ctx context.Context, bucket string) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		f, err := os.Open(path.Join(m.dataPath, m.workingGroup, bucket+".mail"))
		if err != nil {
			yield("", fmt.Errorf("rsync: open mbox %s/%s: %w", m.workingGroup, bucket, err))
			return
		}
		defer f.Close()

		scanner := bufio.NewScanner(f)
		scanner.Buffer(nil, 16*maxChunkSize)

		var current []string

		flush := func() (string, bool) {
			if len(current) == 0 {
				return "", false
			}

			chunk := strings.Join(current, "\n")
			current = nil

			if len(chunk) > maxChunkSize {
				log.Warn("Chunk size exceeds 1MB, the splitters may have failed.")
			}

			return chunk, true
		}

		for scanner.Scan() {
			if err := ctx.Err(); err != nil {
				yield("", err)
				return
			}

			line := scanner.Text()

			if !mboxSep.MatchString(line) {
				current = append(current, line)
				continue
			}

			if chunk, ok := flush(); ok {
				if !yield(chunk, nil) {
					return
				}
			}
		}

		if err := scanner.Err(); err != nil {
			yield("", fmt.Errorf("rsync: scan mbox %s/%s: %w", m.workingGroup, bucket, err))
			return
		}

		if chunk, ok := flush(); ok {
			yield(chunk, nil)
		}
	}
}

func isReadable(dir string) bool {
	f, err := os.Open(dir)
	if err != nil {
		return false
	}
	f.Close()

	return true
}
