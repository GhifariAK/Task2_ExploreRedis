# pakai image Golang versi Alpine agar ringan
FROM golang:1.25.6-alpine

# Set folder kerja di dalam container
WORKDIR /app

# Copy file go.mod dan go.sum, lalu download library-nya
COPY go.mod go.sum ./
RUN go mod download

# Copy seluruh source code
COPY . .

# Build aplikasi Go-nya
RUN go build -o main .

# Ekspos port 8080 untuk API kita nanti
EXPOSE 8080

# Jalankan aplikasinya
CMD ["./main"]