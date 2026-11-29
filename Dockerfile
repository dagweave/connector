# Build the manager binary.
# The builder pins to BUILDPLATFORM so a linux/arm64 image cross-compiles on an amd64 host instead
# of running the whole Go toolchain under QEMU. The runtime stage only copies a file, so a
# multi-arch build needs no emulation anywhere and no binfmt on the build host.
FROM --platform=$BUILDPLATFORM golang:1.27.4 AS builder
ARG TARGETOS
ARG TARGETARCH
# VERSION is injected into main.version at link time; defaults to "dev".
ARG VERSION=dev

WORKDIR /workspace
# Copy the Go Modules manifests
COPY go.mod go.mod
COPY go.sum go.sum
# cache deps before building and copying source so that we don't need to re-download as much
# and so that source changes don't invalidate our downloaded layer
RUN go mod download

# Copy the Go source (relies on .dockerignore to filter)
COPY . .

# TARGETOS/TARGETARCH follow --platform, and BuildKit fills them with the host's when it is not given.
RUN CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH} go build -ldflags "-X main.version=${VERSION}" -a -o manager cmd/main.go

# Use distroless as minimal base image to package the manager binary
# Refer to https://github.com/GoogleContainerTools/distroless for more details
FROM gcr.io/distroless/static:nonroot
WORKDIR /
COPY --from=builder /workspace/manager .
USER 65532:65532

ENTRYPOINT ["/manager"]
