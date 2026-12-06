// Package logger provides my own opinionated structured logging system
package logger

import (
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
)

type Report struct {
	title string
	rows  [][2]string
}

func NewReport(title string) *Report {
	return &Report{title: title}
}

func (r *Report) Add(key string, value any) *Report {
	r.rows = append(r.rows, [2]string{key, fmt.Sprint(value)})
	return r
}

func (r *Report) String() string {
	var body strings.Builder

	tw := tabwriter.NewWriter(&body, 0, 4, 2, ' ', 0)
	for _, row := range r.rows {
		_, _ = fmt.Fprintf(tw, "  %s\t%s\n", row[0], row[1])
	}
	_ = tw.Flush()

	return r.title + "\n" + body.String()
}

func (r *Report) Print() { r.PrintTo(nil) }

func (r *Report) PrintTo(w io.Writer) {
	mu.Lock()
	defer mu.Unlock()

	if w == nil {
		w = out
	}
	_, _ = io.WriteString(w, r.String())
}
