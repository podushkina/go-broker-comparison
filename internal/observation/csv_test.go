package observation

import (
	"encoding/csv"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestCSV(t *testing.T) {
	p := filepath.Join(t.TempDir(), "metrics.csv")
	c, err := Open(p, []string{"id", "delivery"})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Write("a", "queue=1, redelivered=false"); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(p)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	want := [][]string{{"id", "delivery"}, {"a", "queue=1, redelivered=false"}}
	if !reflect.DeepEqual(rows, want) {
		t.Fatalf("got %v, want %v", rows, want)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestDisabled(t *testing.T) {
	c, err := Open("", nil)
	if err != nil || c != nil {
		t.Fatal("expected disabled recorder")
	}
	if err := c.Write("x"); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
}
