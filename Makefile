PYTHON ?= python3
STATICCHECK := honnef.co/go/tools/cmd/staticcheck@v0.8.2
TAB := $(shell printf '\t')
TEXT_FILES = git ls-files --cached --others --exclude-standard \
	-- '*.go' '*.md' '*.py' '*.yml' '*.txt' Makefile ':!:testdata'

.PHONY: check fmt vet staticcheck test race ascii bench bench-data \
	fixtures

check: fmt vet staticcheck race ascii

fmt:
	@out="$$(gofmt -l .)"; if [ -n "$$out" ]; then \
		echo "gofmt needed:"; echo "$$out"; exit 1; fi

vet:
	go vet ./...

staticcheck:
	go run $(STATICCHECK) ./...

test:
	go test ./...

race:
	go test -race ./...

ascii:
	@out="$$($(TEXT_FILES) | LC_ALL=C xargs grep -n '[^$(TAB) -~]')"; \
	if [ -n "$$out" ]; then echo "non-ASCII:"; echo "$$out"; exit 1; fi

# TSZARR_BENCH_BUNDLE is the path of the large bundle that bench-data
# writes. Without it, the benchmarks that need that bundle skip.
bench:
	TSZARR_BENCH_BUNDLE='$(TSZARR_BENCH_BUNDLE)' \
		go test -timeout=60m -run '^$$' -bench . -benchmem ./...

fixtures:
	$(PYTHON) scripts/sync-fixtures.py

bench-data:
	$(PYTHON) scripts/build-bench-bundle.py
