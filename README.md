# Task2_ExploreRedis - Riset Integrasi Golang, PostgreSQL, dan Redis (sebagai cache memory dan Message Queue)

Proyek ini adalah implementasi _backend_ berbasis Golang yang terintegrasi dengan PostgreSQL dan Redis. Repositori ini dibuat sebagai bagian dari tugas riset untuk mengeksplorasi, mengimplementasikan, dan membandingkan performa antara eksekusi _database_ secara langsung (_direct access_) dengan optimasi menggunakan Redis (sebagai _Cache_ dan _Message Stream_).

Seluruh infrastruktur telah dibungkus menggunakan Docker untuk mempermudah proses _deployment_ dan pengujian lokal.

## Arsitektur dan Logika Sistem

Berdasarkan kode yang diimplementasikan, sistem ini menjalankan beberapa mekanisme utama:

### 1. Manajemen Koneksi Database (Pooling)

Aplikasi menggunakan pustaka `pgxpool` untuk mengelola kolam koneksi (_connection pool_) ke PostgreSQL. Sistem juga menjalankan sebuah _goroutine_ di latar belakang yang berfungsi sebagai pemantau (CCTV) untuk menampilkan status koneksi secara _real-time_ ke terminal (Logging), mencakup jumlah koneksi yang sedang berjalan (JALAN), koneksi yang menganggur (IDLE), dan total koneksi keseluruhan.

### 2. Auto-Seeding Data

Saat aplikasi pertama kali terhubung ke _database_, sistem akan memeriksa jumlah baris pada tabel `users`. Jika jumlah data di bawah 5.000 baris, aplikasi akan mengosongkan tabel (TRUNCATE) dan menyuntikkan 5.000 data percobaan secara otomatis untuk keperluan pengujian performa.

### 3. Skenario Operasi API

Aplikasi ini menyediakan dua jalur utama untuk menguji interaksi data:

- **Jalur Langsung (Direct Database):**
  Permintaan API langsung diteruskan ke PostgreSQL. Pada rute GET, aplikasi mensimulasikan beban kueri yang berat menggunakan fungsi _Windowing_ (`RANK() OVER`) untuk menguji batas waktu pemrosesan (_timeout_ dibatasi pada 100ms).
- **Jalur Optimasi (Redis Cache & Stream):**
  - **Read (Cache-Aside Pattern):** Saat membaca data, sistem memeriksa Redis terlebih dahulu (_Cache Hit_). Jika data tidak ditemukan (_Cache Miss_), sistem akan mengeksekusi kueri ke PostgreSQL, mengembalikan respons ke pengguna, lalu menyimpan data tersebut ke Redis. Penyimpanan di Redis menggunakan metode **TTL Jitter** (penambahan waktu acak pada kedaluwarsa _cache_) untuk mencegah masalah beban serentak (_Cache Stampede_).
  - **Write (Safe Update/Delete):** Saat memperbarui atau menghapus data, sistem mengubah data di PostgreSQL terlebih dahulu. Setelah berhasil, sistem menghapus _cache_ terkait di Redis (_Cache Invalidation_) untuk mencegah terjadinya ketidaksinkronan data (_stale data_).
  - **Asynchronous Write (Redis Streams):** Pembuatan data baru dapat diarahkan ke rute _async_. Data dimasukkan ke dalam antrean (Redis Stream `XADD`). Klien langsung mendapatkan respons 202 Accepted. Sebuah _worker_ di latar belakang membaca antrean ini (`XREADGROUP`), memasukkan data ke PostgreSQL, dan mengirimkan sinyal konfirmasi (`XACK`). Jika sistem mati mendadak, _worker_ dikonfigurasi untuk membaca ulang data dari _Pending Entries List_ (PEL) menggunakan _offset_ `0` saat dinyalakan kembali.

## Prasyarat Lingkungan

Pastikan sistem Anda telah memasang perangkat lunak berikut:

- [Docker](https://www.docker.com/)
- [Docker Compose](https://docs.docker.com/compose/)

## Instruksi Instalasi dan Menjalankan Sistem

1.  **Kloning Repositori**
    Unduh repositori ini ke komputer lokal Anda dan masuk ke dalam direktorinya:

    ```bash
    git clone [https://github.com/GhifariAK/Task2_ExploreRedis.git](https://github.com/GhifariAK/Task2_ExploreRedis.git)
    cd Task2_ExploreRedis
    ```

2.  **Menjalankan Infrastruktur**
    Jalankan perintah berikut untuk menginstruksikan Docker membangun aplikasi Go dan menyalakan _container_ PostgreSQL serta Redis di latar belakang.

    ```bash
    docker-compose up -d
    ```

3.  **Memantau Log Aplikasi**
    Sistem membutuhkan waktu beberapa detik untuk menyuntikkan 5.000 data. Anda dapat memantau prosesnya melalui log _container_:

    ```bash
    docker logs -f task-redis-app-1
    ```

    _(Catatan: Sesuaikan nama container Go Anda jika berbeda, atau gunakan log dari Docker Desktop)._

4.  **Mematikan Sistem**
    Untuk menghentikan semua layanan dan menghapus _container_, jalankan:
    ```bash
    docker-compose down
    ```

## Dokumentasi Endpoint API

Secara _default_, _server_ API berjalan pada `http://localhost:8080`.

### A. Endpoint Mode Langsung (Direct Database)

Rute ini sama sekali tidak melibatkan Redis.

- **GET** `/api/v1/users/direct/{id}` : Mengambil data pengguna langsung dari DB.
- **PUT** `/api/v1/users/direct/{id}` : Memperbarui data pengguna di DB.
- **DELETE** `/api/v1/users/direct/{id}` : Menghapus data pengguna dari DB.

### B. Endpoint Mode Optimasi (Redis)

Rute ini mengimplementasikan _caching_ dan antrean.

- **GET** `/api/v1/users/cache/{id}` : Mengambil data pengguna (Memprioritaskan Redis Cache).
- **PUT** `/api/v1/users/{id}` : Memperbarui data di DB dan menghapus _cache_ di Redis.
- **DELETE** `/api/v1/users/{id}` : Menghapus data di DB dan menghapus _cache_ di Redis.
- **POST** `/api/v1/users` : Membuat pengguna baru secara sinkron ke DB.
- **POST** `/api/v1/users/async` : Mengirim _payload_ pengguna ke Redis Stream untuk diproses oleh _worker_.

### C. Contoh Payload Body (Untuk POST dan PUT)

```json
{
  "name": "Nama Lengkap Pengguna",
  "email": "user@company.com",
  "age": 22
}
```
