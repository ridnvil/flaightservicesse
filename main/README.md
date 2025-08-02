# Dokumentasi Main Service

## Deskripsi Umum
Layanan Utama (Main Service) adalah komponen frontend dari sistem pencarian penerbangan yang menyediakan antarmuka API RESTful dan streaming data real-time menggunakan Server-Sent Events (SSE). Layanan ini bertindak sebagai jembatan antara pengguna dan layanan provider yang memproses permintaan pencarian penerbangan.

## Komponen Utama

### 1. Server Web (main.go)
File `main.go` adalah titik masuk utama aplikasi yang:
- Menginisialisasi server web menggunakan framework Fiber
- Mengatur middleware untuk logging dan CORS
- Menyajikan file statis dari direktori `./main/static`
- Menghubungkan ke Redis untuk komunikasi antar layanan
- Menangani shutdown aplikasi dengan graceful shutdown
- Menjalankan server pada port 3000

### 2. Layanan Penerbangan (flight_services.go)
File `services/flight_services.go` berisi logika bisnis utama yang:
- Mengelola permintaan pencarian penerbangan
- Mengirim permintaan pencarian ke Redis stream
- Menerima dan memproses hasil pencarian dari provider
- Mengelola koneksi klien untuk streaming hasil
- Menyimpan dan mengelola data penerbangan terbaru

Fungsi-fungsi utama:
- `RegisterClient`: Mendaftarkan klien baru untuk streaming hasil
- `RemoveClient`: Menghapus klien dari daftar
- `BroadcastFlight`: Menyiarkan informasi penerbangan ke klien terdaftar
- `SendFlightSearchRequest`: Mengirim permintaan pencarian ke Redis stream
- `GetLatestFlights`: Mendapatkan daftar penerbangan terbaru
- `SendFlightSearchResultResponse`: Memproses hasil pencarian dari Redis stream

### 3. Handler API (flight.go)
File `handlers/flight.go` menangani permintaan HTTP dengan endpoint:
- `POST /api/flight/search`: Memulai pencarian penerbangan baru
- `GET /api/flight/results/:search_id/stream`: Streaming hasil pencarian secara real-time

### 4. Struktur Data (dto.go)
File `dto/dto.go` mendefinisikan struktur data yang digunakan:
- `FlightSearch`: Data permintaan pencarian (asal, tujuan, tanggal, jumlah penumpang)
- `Flight`: Data hasil pencarian (maskapai, nomor penerbangan, waktu, harga)

### 5. Utilitas Redis (utils/redis.go)
File `utils/redis.go` menyediakan fungsi untuk koneksi ke Redis.

## Alur Kerja Sistem

1. **Permintaan Pencarian**:
   - Pengguna mengirim permintaan pencarian melalui endpoint `/api/flight/search`
   - Server membuat ID pencarian unik dan mengirim permintaan ke Redis stream
   - Provider service memproses permintaan dan mengirim hasil kembali ke Redis stream

2. **Streaming Hasil**:
   - Pengguna terhubung ke endpoint `/api/flight/results/:search_id/stream`
   - Server mendaftarkan koneksi klien dan mulai streaming hasil
   - Hasil pencarian dikirim ke klien secara real-time menggunakan SSE
   - Server mengirim heartbeat setiap 15 detik untuk menjaga koneksi tetap aktif

## Cara Penggunaan

### Memulai Pencarian Penerbangan
```
POST /api/flight/search
Content-Type: application/json

{
  "from": "CGK",
  "to": "DPS",
  "date": "2025-08-15",
  "passengers": 2
}
```

### Menerima Hasil Pencarian
```
GET /api/flight/results/{search_id}/stream
```

Respons akan dikirim sebagai event stream dengan format:
- `connected`: Koneksi berhasil dibuat
- `flightUpdate`: Update individual untuk penerbangan baru
- `flightList`: Daftar lengkap penerbangan yang tersedia
- `heartbeat`: Ping untuk menjaga koneksi tetap aktif

## Konfigurasi
Layanan ini menggunakan Redis sebagai message broker dengan konfigurasi default:
- Redis server: localhost:6379
- Stream untuk permintaan: flight.search.requested
- Stream untuk hasil: flight.search.results
- Grup konsumen: XREADGROUP
- Nama konsumen: main_consumer_1

## Penanganan Error
Layanan ini menangani berbagai error seperti:
- Kesalahan format permintaan
- Kegagalan koneksi Redis
- Kesalahan dalam pemrosesan data
- Pemutusan koneksi klien

## Graceful Shutdown
Layanan ini mendukung graceful shutdown dengan menangkap sinyal SIGTERM dan menyelesaikan semua operasi yang sedang berjalan sebelum menutup koneksi Redis dan menghentikan server.