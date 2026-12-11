---
name: go-development
description: Implement an approved domain/use-case slice in NexVox.
---

# go-development

- **Use:** Implement an approved domain/use-case slice.
- **Inputs:** architecture decision, issue, ownership, Go version.
- **Steps:** Use Table-driven tests, context and typed errors; format & run suite.
- **Checks:** Inspect imports, races and boundary sizes, pair EN then ZH comments.
- **Output:** Reviewed package and exact check output.
- **Tests:** gofmt, go vet, go test -race.
- **Risk / prohibited:** Don't suppress races or rely on local globals.
- **Reference:** https://go.dev/doc/effective_go
