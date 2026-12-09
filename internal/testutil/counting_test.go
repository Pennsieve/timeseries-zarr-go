package testutil

import (
	"context"
	"testing"

	"github.com/pennsieve/timeseries-zarr-go/store"
)

type fixedStore struct{}

func (fixedStore) Get(context.Context, string) ([]byte, error) {
	return []byte("abcdef"), nil
}

func (fixedStore) GetRange(_ context.Context, _ string, off,
	n int64) ([]byte, error) {
	return []byte("abcdef")[off : off+n], nil
}

func (fixedStore) GetSuffix(_ context.Context, _ string,
	n int64) ([]byte, error) {
	return []byte("abcdef")[6-n:], nil
}

var _ store.Store = fixedStore{}

func TestCountingStoreRecordsEveryRequest(t *testing.T) {
	c := NewCountingStore(fixedStore{})
	ctx := context.Background()
	if data, err := c.Get(ctx, "a"); err != nil || string(data) != "abcdef" {
		t.Fatalf("Get = %q, %v", data, err)
	}
	if data, err := c.GetRange(ctx, "b", 1, 2); err != nil ||
		string(data) != "bc" {
		t.Fatalf("GetRange = %q, %v", data, err)
	}
	if data, err := c.GetSuffix(ctx, "a", 2); err != nil ||
		string(data) != "ef" {
		t.Fatalf("GetSuffix = %q, %v", data, err)
	}
	want := []string{"Get a", "GetRange b 1+2", "GetSuffix a -2"}
	got := c.Requests()
	if len(got) != len(want) || c.Len() != len(want) {
		t.Fatalf("requests %v, want %v", got, want)
	}
	for i, r := range got {
		if r.String() != want[i] {
			t.Errorf("request %d = %q, want %q", i, r, want[i])
		}
	}
	if byKey := c.ByKey("a"); len(byKey) != 2 {
		t.Errorf("ByKey(a) = %v, want 2 requests", byKey)
	}
	c.Reset()
	if c.Len() != 0 {
		t.Errorf("Len after Reset = %d, want 0", c.Len())
	}
}
