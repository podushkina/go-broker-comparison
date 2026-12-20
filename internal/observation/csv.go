// Package observation writes per-event experimental data, not business state.
package observation

import (
	"encoding/csv"
	"errors"
	"os"
	"strconv"
	"time"
)

type CSV struct {
	file   *os.File
	writer *csv.Writer
}

func Open(path string, header []string) (*CSV, error) {
	if path == "" {
		return nil, nil
	}
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	c := &CSV{file: f, writer: csv.NewWriter(f)}
	if err := c.Write(header...); err != nil {
		_ = f.Close()
		return nil, err
	}
	return c, nil
}

// Flush per row makes the readiness/warmup marker observable and preserves
// partial results on process failure. Both brokers incur the same overhead.
func (c *CSV) Write(values ...string) error {
	if c == nil {
		return nil
	}
	if err := c.writer.Write(values); err != nil {
		return err
	}
	c.writer.Flush()
	return c.writer.Error()
}

func (c *CSV) Close() error {
	if c == nil {
		return nil
	}
	c.writer.Flush()
	return errors.Join(c.writer.Error(), c.file.Close())
}

func NS(t time.Time) string { return strconv.FormatInt(t.UnixNano(), 10) }
