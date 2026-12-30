FROM golang:1.27-trixie AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/shop ./shop && CGO_ENABLED=0 go build -o /out/loadgen ./loadgen

FROM alpine:3.25
COPY --from=build /out/ /usr/local/bin/
CMD ["shop"]
