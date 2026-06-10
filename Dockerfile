FROM xdel6itq0zfw8s.xuanyuan.run/golang:1.26 AS builder
WORKDIR /src
COPY go.mod go.sum ./
ENV GOPROXY=https://goproxy.cn,direct
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/demo ./cmd/demo

FROM xdel6itq0zfw8s.xuanyuan.run/busybox:1.36
COPY --from=builder /out/demo /demo
ENTRYPOINT ["/demo"]
