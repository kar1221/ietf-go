package rsync

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"log"
	"os"
	"path"
	"regexp"
	"strings"
)

var mboxSep = regexp.MustCompile(`^From \S+[ \t]+(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun)[ \t]+(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[ \t]+\d{1,2}[ \t]+\d{2}:\d{2}:\d{2}[ \t]+\d{4}$`)

const maxChunkSize = 1_000_000

type MBox struct {
	dataPath     string
	workingGroup string
}

func NewMBox(dataPath, workingGroup string) (*MBox, error) {
	dir := path.Join(dataPath, workingGroup)

	info, err := os.Stat(dir)
	if err != nil || !info.IsDir() || !isReadable(dir) {
		return nil, fmt.Errorf("mbox: working group %q not available", workingGroup)
	}

	return &MBox{dataPath: dataPath, workingGroup: workingGroup}, nil
}

func (m *MBox) GetSyncedMboxs() ([]string, error) {
	path := path.Join(m.dataPath, m.workingGroup)
	entries, err := os.ReadDir(path)
	if err != nil {
		return nil, fmt.Errorf("mbox: read dir: %q", path)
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
			yield("", fmt.Errorf("pipeline: open mbox %s/%s: %w", m.workingGroup, bucket, err))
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
				log.Print("mbox: chunk size exceeds 1MB, the splitters may have failed.\n")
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

		if err := scanner.Err(); err != nil && !errors.Is(err, io.EOF) {
			yield("", fmt.Errorf("pipeline: scan mbox %s/%s: %w", m.workingGroup, bucket, err))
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
