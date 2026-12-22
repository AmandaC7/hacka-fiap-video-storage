FROM golang:1.21-alpine

RUN apk add --no-cache ffmpeg

WORKDIR /app

COPY . .

RUN go mod download
RUN CGO_ENABLED=0 go build -o video-processor main.go

RUN mkdir -p uploads outputs temp

EXPOSE 8080

CMD ["./video-processor"]