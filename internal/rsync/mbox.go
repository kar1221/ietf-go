// Package rsync handles the rsync portal ietf provides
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

	"github.com/kar1221/ietf-go/internal/logger"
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
	dataPath string
}

func NewMBox(dataPath string) *MBox {
	return &MBox{dataPath: dataPath}
}

func (m *MBox) workingGroupExistsOnRemote(ctx context.Context, workingGroup string) bool {
	cmd := exec.CommandContext(ctx, "rsync",
		"--list-only",
		"--",
		endPoint+workingGroup,
	)

	err := cmd.Run()
	if err != nil {
		log.Error(err.Error())
	}

	return err == nil
}

func (m *MBox) FetchWorkingGroup(ctx context.Context, list string) error {
	dir := path.Join(m.dataPath, list)

	info, err := os.Stat(dir)
	if err != nil || !info.IsDir() || !isReadable(dir) {
		return fmt.Errorf("rsync: open working group %q: %w", list, err)
	}

	exists := m.workingGroupExistsOnRemote(ctx, list)
	if !exists {
		return fmt.Errorf("rsync: file %q doesn't exist", list)
	}

	cmd := exec.CommandContext(ctx, "rsync",
		"-rltpvz0",
		"--partial",
		"--safe-links",
		endPoint+list,
		m.dataPath,
	)

	cmd.Stderr = os.Stderr

	if err := cmd.Run(); err != nil {
		return fmt.Errorf("rsync: error syncing %q: %w", list, err)
	}

	log.Info("synced working group", "working_group", list)
	return nil
}

func (m *MBox) GetLocalMessages(list string) ([]string, error) {
	path := path.Join(m.dataPath, list)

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

func (m *MBox) Read(ctx context.Context, list, bucket string) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		f, err := os.Open(path.Join(m.dataPath, list, bucket+".mail"))
		if err != nil {
			yield("", fmt.Errorf("rsync: open mbox %s/%s: %w", list, bucket, err))
			return
		}

		defer func() {
			_ = f.Close()
		}()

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
			yield("", fmt.Errorf("rsync: scan mbox %s/%s: %w", list, bucket, err))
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
