FROM golang:1.27 AS builder
WORKDIR /workspace
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o manager ./cmd && CGO_ENABLED=0 go build -o sync ./cmd/sync

FROM gcr.io/distroless/static:nonroot
COPY --from=builder /workspace/manager /workspace/sync /
USER 65532:65532
ENTRYPOINT ["/manager"]
