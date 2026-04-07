package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool" // Library PostgreSQL, ada fitur pool connection untuk membatasi jumlah koneksi ke DB
	"github.com/redis/go-redis/v9"    // library standar untuk ngehubungin go dengan redis
)

// 1. GLOBAL VARIABLES & CONFIG
var (
	db    *pgxpool.Pool // db: Menyimpan koneksi pool ke PostgreSQL
	cache *redis.Client // cache: Menyimpan koneksi ke Redis
)

// Model Data Utama
type User struct {
	ID    int    `json:"id"`
	Name  string `json:"name"`
	Email string `json:"email"`
	Age   int    `json:"age"`
}

// Respons API
type APIResponse struct {
	Status  string      `json:"status"` // "success" atau "error"
	Message string      `json:"message"`
	Data    interface{} `json:"data,omitempty"` // Isi datanya (bisa object User, Array, dll)
}

// 2. MAIN INITIALIZATION
func main() {
	ctx := context.Background()

	// 1. SETUP KONEKSI POSTGRESQL
	dbURL := "postgres://admin:password123@task2_postgres:5432/task2_db?sslmode=disable" //
	var err error

	// Karena Go dan DB jalan bareng di Docker,
	// kadang Go nyala lebih deluan sebelum DB siap. Ini Jadi sistem "Retry" (coba terus selama 5x).
	for i := 0; i < 5; i++ {
		db, err = pgxpool.New(ctx, dbURL)
		if err == nil && db.Ping(ctx) == nil {
			log.Println("Connected to PostgreSQL")
			break // Kalau sukses nyambung, keluar dari loop
		}
		log.Println("Waiting Database...")
		time.Sleep(2 * time.Second) // Tunggu 2 detik sebelum coba lagi
	}

	if err != nil || db.Ping(ctx) != nil {
		log.Fatalf("FATAL: Database not responding: %v", err)
	}
	defer db.Close() // Buat mastiin koneksi db di close pas selesai

	// Goroutine ini berjalan di background tanpa memblokir server API utama.
	// Tujuannya: Buat ngeliat kondisi connectuion pool ke DB secara real-time, biar keliatan beneran hemat atau tidak
	go func() {
		for {
			if db != nil {
				// Ambil snapshot kondisi kolam koneksi (Pool) saat ini
				stat := db.Stat()

				// JALAN: Koneksi yang sedang sibuk mengeksekusi query.
				// IDLE: Koneksi yang nganggur/standby menunggu request.
				log.Printf("[CCTV POOL DB] JALAN: %d | IDLE: %d | TOTAL KONEKSI: %d\n",
					stat.AcquiredConns(), stat.IdleConns(), stat.TotalConns())
			}
			// BEST PRACTICE: Sleep 1 detik agar perulangan ini tidak bikin CPU 100% (Busy Waiting)
			time.Sleep(1 * time.Second)
		}
	}()

	// 2. SETUP KONEKSI REDIS
	cache = redis.NewClient(&redis.Options{
		Addr:     "task2_redis:6379",
		DB:       0,    // DB default bawaan redis
		PoolSize: 1000, // Karena Redis itu sangat cepat dan ada di RAM, pool size-nya bisa di besarkan
	})

	if err := cache.Ping(ctx).Err(); err != nil {
		log.Fatalf("FATAL: Redis not responding: %v", err)
	}
	defer cache.Close()
	log.Println("Connected To Redis")

	// Suntik data diawal
	setupData(ctx)

	// 3. BACKGROUND WORKER (Goroutine)
	// menjalankan fungsi ini di background tanpa mengganggu jalannya API utama.
	// Fungsi ini yang akan menyelamatkan data dari Redis ke DB.
	go processQueue(ctx)

	// 4. Routing API
	// Skenario A: Get Direct DB langsung
	http.HandleFunc("GET /api/v1/users/direct/{id}", getUserDirectDB)

	// Skenario B: Get menggunakan Redis
	http.HandleFunc("GET /api/v1/users/cache/{id}", getUserWithRedis)

	// Best Practice: Safe Update & Delete
	http.HandleFunc("PUT /api/v1/users/{id}", updateUser)
	http.HandleFunc("DELETE /api/v1/users/{id}", deleteUser)

	// UPDATE & DELETE DIRECT DB
	http.HandleFunc("PUT /api/v1/users/direct/{id}", updateUserDirectDB)
	http.HandleFunc("DELETE /api/v1/users/direct/{id}", deleteUserDirectDB)

	// create Langsung ke DB
	http.HandleFunc("POST /api/v1/users", createUserSync)

	// Endpoint untuk memasukkan data lewat antrian Redis (Write-Behind)
	http.HandleFunc("POST /api/v1/users/async", createUserAsync) // Ke Redis List Dulu

	// 5. JALANIN SERVER
	log.Println("API Server berjalan di port 8080...")
	log.Fatal(http.ListenAndServe(":8080", nil))
}

// Function API HANDLERS

// Skenario A: GET TANPA REDIS (LANGSUNG DB)
func getUserDirectDB(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var user User

	// Beri waktu maksimal 100ms untuk query DB. Lebih dari itu = Timeout.
	ctx, cancel := context.WithTimeout(r.Context(), 100*time.Millisecond)
	defer cancel()

	// Simulasi load heavy database :
	complexQuery := `
		WITH UserRanking AS (
			SELECT id, name, email, age,
				   RANK() OVER (ORDER BY age DESC) as age_rank
			FROM users
		)
		SELECT id, name, email, age 
		FROM UserRanking 
		WHERE id=$1;
	`

	err := db.QueryRow(ctx, complexQuery, id).Scan(&user.ID, &user.Name, &user.Email, &user.Age)
	if err != nil {
		// Jika datanya benar-benar tidak ada
		if errors.Is(err, pgx.ErrNoRows) {
			sendJSONResponse(w, http.StatusNotFound, "error", "User tidak ditemukan", nil)
			return
		}
		// JIKA TERJADI ERROR POOLING / TIMEOUT
		sendJSONResponse(w, http.StatusInternalServerError, "error", "Database overload atau timeout", err.Error())
		return
	}

	sendJSONResponse(w, http.StatusOK, "success", "Data diambil langsung dari DB", user)
}

// 2. SKENARIO B: GET PAKAI REDIS
func getUserWithRedis(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	cacheKey := "user:" + id // key untuk nyimpen data user di Redis
	ctx := r.Context()

	// A. Cek ke Redis Dulu
	val, err := cache.Get(ctx, cacheKey).Result()
	if err == nil {
		// Cache Hit, datanya ada di memory Langsung kirim ke user.
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(val)) // Data di redis sudah dalam bentuk response utuh
		return
	}

	dbCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()

	complexQuery := `
		WITH UserRanking AS (
			SELECT id, name, email, age,
				   RANK() OVER (ORDER BY age DESC) as age_rank
			FROM users
		)
		SELECT id, name, email, age 
		FROM UserRanking 
		WHERE id=$1;
	`

	var user User

	err = db.QueryRow(dbCtx, complexQuery, id).Scan(&user.ID, &user.Name, &user.Email, &user.Age)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			sendJSONResponse(w, http.StatusNotFound, "error", "User tidak ditemukan", nil)
			return
		}
		sendJSONResponse(w, http.StatusInternalServerError, "error", "Database overload atau timeout", nil)
		return
	}

	// C. Simpan dari DB ke Redis untuk request selanjutnya (Set TTL)
	response := APIResponse{
		Status:  "success",
		Message: "Data diambil dari DB lalu disimpan ke Cache",
		Data:    user,
	}
	responseJSON, _ := json.Marshal(response)

	// // --- TEST 1: MICRO TTL (5 DETIK) ---
	// baseTTL := 5 * time.Second

	// // Jitter Best Practice: 10 - 20% dari baseTTL (5 Detik) -> Maksimal 1 Detik (1000ms)
	// // Menggunakan Int63n dan dikonversi ke int64 dari tipe time.Duration
	// randomJitter := time.Duration(rand.Int63n(int64(1000 * time.Millisecond)))

	// // Total TTL = 5 Detik + (0 s/d 1 Detik) -> Hasilnya 5.000s sampai 6.000s
	// finalTTL := baseTTL + randomJitter

	// --- TEST 2: LONG TTL (5 MENIT) ---
	baseTTL := 5 * time.Minute

	// Jitter Best Practice: 10 - 20% dari baseTTL (5 Menit / 300 Detik)
	// 10% dari 300 Detik = 30 Detik
	// Menggunakan Int63n dan dikonversi ke int64 dari tipe time.Duration
	randomJitter := time.Duration(rand.Int63n(int64(30 * time.Second)))

	// Total TTL = 5 Menit + (0 s/d 30 Detik) -> Hasilnya 5 Menit sampai 5 Menit 30 Detik
	finalTTL := baseTTL + randomJitter

	// Save ke Redis pakai finalTTL yang udah diacak
	err = cache.Set(ctx, cacheKey, responseJSON, finalTTL).Err()
	if err != nil {
		log.Println("Gagal set redis:", err)
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write(responseJSON)
}

// 3. SAFE UPDATE & DELETE (BEST PRACTICE)
func updateUser(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	ctx := r.Context()
	cacheKey := "user:" + id

	var reqUser User
	if err := json.NewDecoder(r.Body).Decode(&reqUser); err != nil {
		sendJSONResponse(w, http.StatusBadRequest, "error", "Format JSON tidak valid", nil)
		return
	}

	if reqUser.Name == "" || reqUser.Email == "" {
		sendJSONResponse(w, http.StatusBadRequest, "error", "Name dan Email wajib diisi", nil)
		return
	}

	// BEST PRACTICE: Jangan pernah mengubah/update data di Redis duluan (Cek lagi)
	// Update data di DB terlebih dulu

	// Eksekusi Update ke DB
	query := "UPDATE users SET name=$1, email=$2, age=$3 WHERE id=$4"
	result, err := db.Exec(ctx, query, reqUser.Name, reqUser.Email, reqUser.Age, id)
	if err != nil {
		sendJSONResponse(w, http.StatusInternalServerError, "error", "Gagal melakukan update data", err.Error())
		return
	}

	// Validasi Data Benar-benar Ada
	if result.RowsAffected() == 0 {
		sendJSONResponse(w, http.StatusNotFound, "error", "Update dibatalkan: ID tidak ditemukan", nil)
		return
	}

	// 2. Setelah DB aman,  Baru hapus Cache yang lama di Redis.(Cache Invalidation)
	// Jangan di-Set/Update valuenya di sini. Biarkan saat ada yang GET nanti, datanya ditarik ulang secara fresh dari DB.
	// untuk mencegah terjadinya data beda antara DB dan Redis (Stale Data).
	cache.Del(ctx, cacheKey)

	sendJSONResponse(w, http.StatusOK, "success", fmt.Sprintf("Data ID %s berhasil diupdate. Cache dihapus.", id), nil)
}

// SAFE DELETE (BEST PRACTICE)
func deleteUser(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	ctx := r.Context()
	cacheKey := "user:" + id

	// Hapus di DB Dulu
	result, err := db.Exec(ctx, "DELETE FROM users WHERE id=$1", id)
	if err != nil {
		sendJSONResponse(w, http.StatusInternalServerError, "error", "Gagal menghapus data", err.Error())
		return
	}

	if result.RowsAffected() == 0 {
		sendJSONResponse(w, http.StatusNotFound, "error", "Delete dibatalkan: ID tidak ditemukan", nil)
		return
	}

	// baru hapus di Cache Redis
	cache.Del(ctx, cacheKey)

	sendJSONResponse(w, http.StatusOK, "success", fmt.Sprintf("Data ID %s berhasil dihapus permanen.", id), nil)
}

// CREATE (Standard Insert)
func createUserSync(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	var reqUser User

	if err := json.NewDecoder(r.Body).Decode(&reqUser); err != nil {
		sendJSONResponse(w, http.StatusBadRequest, "error", "Format JSON tidak valid", nil)
		return
	}

	var newID int
	query := "INSERT INTO users (name, email, age) VALUES ($1, $2, $3) RETURNING id"
	err := db.QueryRow(ctx, query, reqUser.Name, reqUser.Email, reqUser.Age).Scan(&newID)
	if err != nil {
		sendJSONResponse(w, http.StatusInternalServerError, "error", "Gagal menyimpan user baru (mungkin email duplikat)", err.Error())
		return
	}

	reqUser.ID = newID
	sendJSONResponse(w, http.StatusCreated, "success", "User berhasil dibuat", reqUser)
}

// CREATE ASYNC
func createUserAsync(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	var reqUser User

	if err := json.NewDecoder(r.Body).Decode(&reqUser); err != nil {
		sendJSONResponse(w, http.StatusBadRequest, "error", "Format JSON tidak valid", nil)
		return
	}

	userJSON, _ := json.Marshal(reqUser)

	// Pakai cara Lpush yang lama
	// // LPush: Masukkan ke antrian Redis (Sangat ringan, di memori RAM)
	// cache.LPush(ctx, "queue:new_users", userJSON)

	// XAdd: Masukkan pesan ke dalam Stream
	err := cache.XAdd(ctx, &redis.XAddArgs{
		Stream: "stream:new_users", // Nama stream-nya sekarang pakai prefix 'stream:'
		Values: map[string]interface{}{
			"payload": userJSON, // Bungkus data JSON-nya di dalam key "payload"
		},
	}).Err()

	if err != nil {
		sendJSONResponse(w, http.StatusInternalServerError, "error", "Gagal memasukkan ke antrean", err.Error())
		return
	}

	// Mengembalikan 202 Accepted (Diterima, tapi belum selesai diproses di DB)
	sendJSONResponse(w, http.StatusAccepted, "success", "Data diterima dan masuk antrean sistem (Redis Queue)", nil)
}

// Function UPDATE DIRECT DB (NO REDIS)
func updateUserDirectDB(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	ctx := r.Context() // Bisa ditambahkan context.WithTimeout jika mau lebih aman

	var reqUser User
	if err := json.NewDecoder(r.Body).Decode(&reqUser); err != nil {
		sendJSONResponse(w, http.StatusBadRequest, "error", "Format JSON tidak valid", nil)
		return
	}

	if reqUser.Name == "" || reqUser.Email == "" {
		sendJSONResponse(w, http.StatusBadRequest, "error", "Name dan Email wajib diisi", nil)
		return
	}

	// Eksekusi Update langsung ke DB
	query := "UPDATE users SET name=$1, email=$2, age=$3 WHERE id=$4"
	result, err := db.Exec(ctx, query, reqUser.Name, reqUser.Email, reqUser.Age, id)
	if err != nil {
		sendJSONResponse(w, http.StatusInternalServerError, "error", "Gagal melakukan update data", err.Error())
		return
	}

	// Validasi Data Benar-benar Ada
	if result.RowsAffected() == 0 {
		sendJSONResponse(w, http.StatusNotFound, "error", "Update dibatalkan: ID tidak ditemukan", nil)
		return
	}

	// TANPA CACHE.DEL (Murni Direct DB)
	sendJSONResponse(w, http.StatusOK, "success", fmt.Sprintf("Data ID %s berhasil diupdate LANGSUNG ke DB.", id), nil)
}

// Function DELETE DIRECT DB (NO REDIS)
func deleteUserDirectDB(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	ctx := r.Context() // Bisa ditambahkan context.WithTimeout jika mau lebih aman

	// Hapus langsung di DB
	result, err := db.Exec(ctx, "DELETE FROM users WHERE id=$1", id)
	if err != nil {
		sendJSONResponse(w, http.StatusInternalServerError, "error", "Gagal menghapus data", err.Error())
		return
	}

	if result.RowsAffected() == 0 {
		sendJSONResponse(w, http.StatusNotFound, "error", "Delete dibatalkan: ID tidak ditemukan", nil)
		return
	}

	// TANPA CACHE.DEL (Murni Direct DB)
	sendJSONResponse(w, http.StatusOK, "success", fmt.Sprintf("Data ID %s berhasil dihapus permanen LANGSUNG dari DB.", id), nil)
}

// =========================================================================
// HELPER FUNCTIONS

// WORKER DI BACKGROUND (Yang mindahin data dari Redis ke DB)
// Karena Redis pakai mode AOF (Append Only File), kalau Go mati mendadak,
// datanya tetep aman di antrian "queue:new_users" di dalam hardisk.
// Saat Go dinyalakan lagi, worker ini akan otomatis jalan lagi dan melanjutkan sisa antriannya.
func processQueue(ctx context.Context) {
	log.Println("[WORKER] Stream Processor siap berjalan...")

	// 1. INISIALISASI PARAMETER STREAM (inisialisasi versi belajar)
	// streamName   : Nama *key* di Redis yang menyimpan struktur data Stream.
	// groupName    : Nama Consumer Group. Digunakan oleh Redis untuk men-track state
	//                pembacaan pesan agar pesan tidak diproses ganda oleh worker lain.
	// consumerName : Identifier unik untuk instance aplikasi ini. Digunakan Redis
	//                untuk mengikat pesan (lock) spesifik ke worker ini.
	streamName := "stream:new_users"
	groupName := "worker_group"
	consumerName := "worker_1" // kalau di rill case nama consumer harus dinamis

	// 2. PEMBUATAN CONSUMER GROUP
	// Menginstruksikan Redis untuk membuat Consumer Group (dan Stream-nya jika belum ada karena argumen MkStream).
	// Argumen "$" berarti group ini hanya akan membaca pesan baru yang masuk *setelah* group dibuat.
	err := cache.XGroupCreateMkStream(ctx, streamName, groupName, "$").Err()
	if err != nil && err.Error() != "BUSYGROUP Consumer Group name already exists" {
		log.Println("[WORKER] Warning Consumer Group:", err)
	}

	// 3. MEKANISME RECOVERY (OFFSET "0")
	// Di Redis Streams, ID "0" memerintahkan XReadGroup untuk membaca dari Pending Entries List (PEL).
	// Penjelasan: Setiap kali server Go menyala, dia DILARANG langsung minta pesanan baru.
	// Dia WAJIB ngecek ID "0" dulu untuk memastikan tidak ada pesanan lama yang gagal diproses gara-gara server crash kemarin.
	currentID := "0"

	for {
		// 4. MEMBACA PESAN DARI STREAM (XREADGROUP)
		// Operasi ini menarik pesan dari Stream berdasarkan currentID.
		// Secara internal, Redis otomatis memindahkan pesan ini ke dalam status PEL (Pending).
		// Pesan di-lock untuk 'worker_1' dan tidak akan diberikan ke worker lain di 'worker_group'.
		entries, err := cache.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    groupName,
			Consumer: consumerName,
			Streams:  []string{streamName, currentID},
			Count:    1,
			Block:    2 * time.Second, // Blocking I/O untuk menghemat CPU cycle jika antrean kosong
		}).Result()

		// 5. SWITCH CONTEXT: DARI PENDING KE NEW MESSAGES
		if err == redis.Nil || len(entries) == 0 || len(entries[0].Messages) == 0 {

			// Jika kita sedang melakukan pembacaan PEL ("0") dan hasilnya kosong,
			// itu mengindikasikan bahwa tidak ada pesan yang menggantung/error.
			if currentID == "0" {
				// Oleh karena itu, kita ubah offset ke ">".
				// ID ">" secara spesifik meminta Redis untuk memberikan pesan BARU
				// yang belum pernah didistribusikan ke consumer mana pun.
				log.Println("[WORKER] PEL bersih. Beralih ke pembacaan pesan baru ('>')...")
				currentID = ">" // > artinya minta yang terbaru
			}
			continue
		}

		if err != nil && err != redis.Nil {
			log.Printf("[WORKER] Error baca stream: %v\n", err)
			time.Sleep(1 * time.Second)
			continue
		}

		// 6. EKSTRAKSI DATA DAN EKSEKUSI DATABASE
		msg := entries[0].Messages[0]
		payload := msg.Values["payload"].(string)

		var user User
		json.Unmarshal([]byte(payload), &user)

		_, dbErr := db.Exec(ctx, "INSERT INTO users (name, email, age) VALUES ($1, $2, $3)", user.Name, user.Email, user.Age)

		// 7. MEKANISME ACKNOWLEDGMENT (ACK) & ERROR HANDLING
		if dbErr == nil {

			// SKENARIO A: SUKSES
			// Karena transaksi database berhasil, kita mengirim sinyal XACK ke Redis.
			// XACK akan menghapus pesan tersebut dari memori PEL secara permanen.
			cache.XAck(ctx, streamName, groupName, msg.ID)
			log.Printf("[WORKER] Transaksi DB sukses. Pesan %v di-ACK.\n", msg.ID)

		} else {

			// SKENARIO B: GAGAL DATABASE (Trigger Fallback)
			log.Printf("[WORKER] DB Error (%v). Eksekusi fallback email untuk %s...\n", dbErr, user.Email)

			// Simulasi pengiriman email (harusnya ini logic kirim email ke user , namuun ini cuman dummy kalau emailnya berashil ke kirim)
			emailSukses := true

			if emailSukses {
				// Walaupun gagal insert ke DB, proses bisnis (fallback) telah berhasil.
				// Pesan dianggap selesai. Kita mengirim XACK untuk menghapus pesan dari PEL.
				cache.XAck(ctx, streamName, groupName, msg.ID)
				log.Printf("[WORKER] Fallback sukses. Pesan %v di-ACK.\n", msg.ID)

			} else {
				// SKENARIO C: DATA LOSS PREVENTION (SERVER CRASH / FALLBACK GAGAL)
				// Di titik ini, kita sengaja TIDAK mengeksekusi fungsi cache.XAck().
				// Karena XAck tidak dikirim, Redis akan menahan pesan ini di dalam PEL.
				// Jika worker ini mati (crash) sekarang, saat di-restart, baris kode 'currentID := "0"'
				// di awal fungsi akan menarik pesan ini kembali untuk dieksekusi ulang.
				log.Printf("[WORKER] Fallback gagal. Pesan %v ditahan di PEL untuk retry.\n", msg.ID)
			}
		}
	}
}

// Helper untuk memastikan semua response API konsisten berformat JSON
func sendJSONResponse(w http.ResponseWriter, statusCode int, status, message string, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	json.NewEncoder(w).Encode(APIResponse{
		Status:  status,
		Message: message,
		Data:    data,
	})
}

// Seeding Data
func setupData(ctx context.Context) {
	log.Println("Menyiapkan tabel dan data awal...")
	// ga Set unique biar cepet insertnya
	_, _ = db.Exec(ctx, `CREATE TABLE IF NOT EXISTS users (id SERIAL PRIMARY KEY, name VARCHAR(100), email VARCHAR(100), age INT);`)

	var count int
	_ = db.QueryRow(ctx, "SELECT COUNT(*) FROM users").Scan(&count)

	// Cek kalau data kurang dari 5000, kita bersihin dan bikin ulang biar presisi
	if count < 5000 {
		log.Println("Membersihkan data lama dan menyuntikkan 5000 data baru. Tunggu sebentar...")

		// Hapus semua data lama & reset ID kembali ke 1
		_, _ = db.Exec(ctx, "TRUNCATE TABLE users RESTART IDENTITY;")

		// Suntik 5000 data
		for i := 1; i <= 5000; i++ {
			_, _ = db.Exec(ctx, "INSERT INTO users (name, email, age) VALUES ($1, $2, $3)",
				fmt.Sprintf("User RND-%d", i), fmt.Sprintf("rnd%d@company.com", i), 20+(i%10))

			// Kasih log tiap 1.000 data masuk, biar lu tau aplikasinya nggak nge-hang
			if i%1000 == 0 {
				log.Printf("Progress seed: %d / 5000 data masuk...\n", i)
			}
		}
		log.Println("5000 Data awal berhasil di-seed!")
	} else {
		log.Println("Data sudah ada 5000 lebih....")
	}
}
