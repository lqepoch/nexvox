GO ?= go
GOFMT ?= gofmt

.PHONY: check fmt-check unit race vet verify
check: fmt-check vet unit race verify

fmt-check:
	@files="$$(git ls-files --cached --others --exclude-standard '*.go')"; \
	if [ -n "$$files" ]; then changes="$$(printf '%s\n' "$$files" | xargs $(GOFMT) -l)"; test -z "$$changes" || { printf '%s\n' "$$changes"; exit 1; }; fi

unit:
	$(GO) test -count=1 ./...

race:
	$(GO) test -count=1 -race ./...

vet:
	$(GO) vet ./...

verify:
	$(GO) mod verify
