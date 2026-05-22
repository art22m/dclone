BINARY  := dclone
CMD     := ./cmd
DIST    := dist

GOTOOLCHAIN := local

.PHONY: all build build-linux test clean

all: build

build:
	GOTOOLCHAIN=$(GOTOOLCHAIN) go build -o $(BINARY) $(CMD)

build-linux:
	GOTOOLCHAIN=$(GOTOOLCHAIN) GOOS=linux GOARCH=amd64 go build -o $(DIST)/$(BINARY)-linux-amd64 $(CMD)

test:
	GOTOOLCHAIN=$(GOTOOLCHAIN) go test ./...

clean:
	rm -f $(BINARY) $(DIST)/$(BINARY)-linux-amd64
