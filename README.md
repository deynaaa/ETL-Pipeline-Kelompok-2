&lt;div align=&quot;center&quot;&gt;

# Pipeline ETL Multibahasa & Mini Data Warehouse — ChatGPT Twitter

**Orkestrasi Apache Airflow (`TaskGroup` & `PythonOperator`) di atas Docker Compose (7 Kontainer) + Portal Web Streamlit**

[Apache Airflow](https://www.google.com/search?q=https%3A%2F%2Fwww.google.com%2Fsearch%3Fq%3Dhttps%253A%252F%252Fairflow.apache.org%252F)
[Docker Compose](https://www.google.com/search?q=https%3A%2F%2Fwww.google.com%2Fsearch%3Fq%3Dhttps%253A%252F%252Fdocs.docker.com%252Fcompose%252F)
[Python](https://www.google.com/search?q=https%3A%2F%2Fwww.google.com%2Fsearch%3Fq%3Dhttps%253A%252F%252Fwww.python.org%252F)
[Streamlit](https://www.google.com/search?q=https%3A%2F%2Fwww.google.com%2Fsearch%3Fq%3Dhttps%253A%252F%252Fstreamlit.io%252F)
[SQLite](https://www.google.com/search?q=https%3A%2F%2Fwww.google.com%2Fsearch%3Fq%3Dhttps%253A%252F%252Fwww.sqlite.org%252F)

[Arsitektur](https://www.google.com/search?q=%23-arsitektur-sistem) • [Alur Pipeline](https://www.google.com/search?q=%23-alur-pipeline-etl-9-sub-proses) • [Demo & Tampilan](https://www.google.com/search?q=%23-tampilan--demo-aplikasi) • [Cara Menjalankan](https://www.google.com/search?q=%23-cara-menjalankan-proyek) • [Struktur & Output](https://www.google.com/search?q=%23-struktur-direktori--skema-output) • [Troubleshooting](https://www.google.com/search?q=%23-troubleshooting-cepat)

&lt;/div&gt;

> \[!NOTE\]
> Proyek UAS Pemrograman 3 (**Kelompok 2**) ini mengolah **50.001 tweet mentah** (`chatgpt1.csv`) lintas **61 bahasa** menjadi dataset siap analisis (49.516 baris bersih, retensi **99,03%**) lengkap dengan **pemisahan output per eksekusi (`output/runs/`)** sehingga hasil tiap *running* tidak saling menimpa.

## Ringkasan Fitur Utama

* **Orkestrasi Modular (`TaskGroup` + `PythonOperator`):** Memisahkan alur kerja ke dalam 3 kelompok tugas (`tg_extract`, `tg_transform`, `tg_load`) dengan eksekusi paralel via `CeleryExecutor`.

* **Dual-Text Preprocessing (Fokus NLP & Sentimen):** Menghasilkan dua representasi kalimat sekaligus:

  * `text_context`: Mempertahankan kapitalisasi, tanda baca, dan konversi emoji menjadi token teks (misal emoji api → `:fire:`) untuk analisis sentimen/LLM.

  * `text_normalized`: Teks huruf kecil murni bebas URL, `@mention`, dan simbol untuk *TF-IDF* / *topic modeling*.

* **Skor Interaksi & Viralitas Otomatis:** Menghitung `total_engagement` dan `virality_ratio` serta ringkasan harian UTC secara otomatis.

* **Partisi 59 Bahasa Ramah Pengguna:** Hasil diekspor menjadi file CSV terpisah yang mudah dikenali (contoh: `clean_twitter_english_en.csv` berisi **31.879** tweet Inggris).

* **Mini Data Warehouse Web Portal (`:8501`):** Antarmuka Streamlit untuk memilih riwayat *running* via *dropdown*, memantau grafik tren, memfilter bahasa, dan mengunduh CSV langsung dari browser.

## Arsitektur Sistem

Sistem berjalan menggunakan **7 kontainer Docker aktif** (+ 1 kontainer inisialisasi). **PostgreSQL** dan **Redis** bertugas sebagai infrastruktur internal Airflow, sedangkan hasil olahan data disimpan terpisah di **SQLite (`chatgpt_etl.db`)** agar ringan dibaca oleh portal web Streamlit.

```
flowchart LR
    subgraph DOCKER["Ekosistem Docker Compose (7 Kontainer Aktif)"]
        direction LR
        PG[("PostgreSQL\nMetadata DAG")]
        RD[("Redis\nAntrean Paralel")]
        AW["airflow-webserver\nUI :8080"]
        AS["airflow-scheduler\n& triggerer"]
        WK["airflow-worker\nEksekusi Task"]
        ST["etl-warehouse-web\nStreamlit :8501"]

        AS -->|Kirim Task| RD
        RD -->|Ambil Task| WK
        AS <-->|Status Run| PG
        AW <-->|Pantau Log| PG
    end

    CSV[("data/chatgpt1.csv\n50.001 baris mentah")] --> WK
    WK -->|Tulis per Run| OUT["output/runs/<timestamp>/\n59 CSV + chatgpt_etl.db"]
    OUT -->|Baca & Unduh| ST

```

## Alur Pipeline ETL (9 Sub-Proses)

Setiap kali tombol **Trigger DAG** ditekan pada `dag_etl_chatgpt_twitter`, Airflow menjalankan alur berikut:

```
flowchart TD
    subgraph E["1. tg_extract (Sekuensial)"]
        T11["1.1 read_and_validate_schema\nCek 6 kolom wajib & multiline"]
        T12["1.2 audit_raw_profile\nAudit null & 61 bahasa mentah"]
        T11 --> T12
    end

    subgraph T["2. tg_transform (Paralel)"]
        T21["2.1 clean_and_deduplicate\nBuang 446 duplikat & labeli bahasa"]
        T22["2.2 engineer_dual_text\nBuat text_context & text_normalized"]
        T23["2.3 engineer_temporal_and_engagement\nEkstrak UTC, engagement, viralitas"]
        T24["2.4 merge_transformed_features\nGabung fitur & buang 39 baris kosong"]
        T21 --> T22
        T21 --> T23
        T22 --> T24
        T23 --> T24
    end

    subgraph L["3. tg_load (3 Cabang Paralel)"]
        T31["3.1 export_partitioned_languages\n59 file CSV per bahasa"]
        T32["3.2 generate_daily_summary\nRingkasan global & per bahasa UTC"]
        T33["3.3 load_to_sqlite_and_audit\n4 tabel SQLite + run_metadata.json"]
    end

    E --> T --> L

```

### Contoh Perubahan Data Nyata (Sampel Bahasa Inggris — `@DataChaz`)

| Tahap | Kondisi Kalimat / Data | Keterangan | 
| ----- | ----- | ----- | 
| **Input Mentah** | `"[BREAKING]\n\n@Microsoft officially announces a multi-year, multi-billion dollar investment into @OpenAI! 🔥\n\n(reported by @rowancheung)\n\n#ChatGPT https://t.co/C7vDVYlqeY"` | Memuat baris baru (`\n\n`), 3 `@mention`, 1 link, 1 `#hashtag`, dan 1 emoji api. | 
| **Output `text_context`** | `"[BREAKING] officially announces a multi-year, multi-billion dollar investment into ! :fire: (reported by ) ChatGPT"` | Kapitalisasi & tanda seru terjaga; emoji diubah menjadi `:fire:` (111 karakter). | 
| **Output `text_normalized`** | `"breaking officially announces a multi year multi billion dollar investment into reported by chatgpt"` | 14 kata huruf kecil bersih bebas simbol & URL. | 
| **Output Metrik & Lokasi** | `total_engagement = 187` • `virality_ratio = 0.1755` • `language_name = English` | Tersimpan ke `by_language/clean_twitter_english_en.csv` & tabel `tweets_clean`. | 

## Tampilan & Demo Aplikasi

&lt;div align=&quot;center&quot;&gt;


*Demo Fitur Pipeline: Eksekusi DAG Airflow (:8080) & Eksplorasi Hasil di Portal Streamlit (:8501)*

&lt;/div&gt;

&lt;table&gt;
&lt;tr&gt;
&lt;td align=&quot;center&quot; width=&quot;50%&quot;&gt;
&lt;img src=&quot;docs/images/airflow-graph.png&quot; alt=&quot;Airflow Graph View&quot; width=&quot;100%&quot;/&gt;
&lt;br/&gt;&lt;b&gt;1. Airflow Graph View (:8080)&lt;/b&gt; — Seluruh 3 &lt;code&gt;TaskGroup&lt;/code&gt; &amp; 9 sub-task berhasil (hijau).
&lt;/td&gt;
&lt;td align=&quot;center&quot; width=&quot;50%&quot;&gt;
&lt;img src=&quot;docs/images/airflow-audit-log.png&quot; alt=&quot;Airflow Audit Log&quot; width=&quot;100%&quot;/&gt;
&lt;br/&gt;&lt;b&gt;2. Airflow Audit Log&lt;/b&gt; — Ringkasan metrik otomatis pada kolom &lt;code&gt;DETAILS&lt;/code&gt;.
&lt;/td&gt;
&lt;/tr&gt;
&lt;tr&gt;
&lt;td align=&quot;center&quot; colspan=&quot;2&quot;&gt;
&lt;img src=&quot;docs/images/streamlit-portal.png&quot; alt=&quot;Portal Mini Data Warehouse Streamlit&quot; width=&quot;85%&quot;/&gt;
&lt;br/&gt;&lt;b&gt;3. Portal Mini Data Warehouse (:8501)&lt;/b&gt; — Dropdown riwayat running, grafik tren harian, &amp; unduh CSV per bahasa.
&lt;/td&gt;
&lt;/tr&gt;
&lt;/table&gt;

## Cara Menjalankan Proyek

> \[!TIP\]
> Pastikan **Docker Desktop** sudah menyala sebelum menjalankan perintah di bawah ini, dan siapkan file dataset mentah di `data/chatgpt1.csv`.

### 1. Jalankan dengan Docker Compose (Direkomendasikan)

```bash
# 0. Clone repositori & masuk ke direktori proyek
git clone https://github.com/deynaaa/ETL-Pipeline-Kelompok-2.git
cd ETL-Pipeline-Kelompok-2

# 1. Build image Airflow & Portal Web serta inisialisasi database PostgreSQL
docker compose up --build airflow-init

# 2. Jalankan seluruh 7 kontainer aktif di background
docker compose up --build -d

# 3. Pastikan semua 7 kontainer berstatus Up / Healthy
docker compose ps
```

&lt;div align=&quot;center&quot;&gt;


*Simulasi clone repositori, menjalankan Docker Compose, dan verifikasi port aktif (`:8080` & `:8501`)*

&lt;/div&gt;

### 2. Akses Layanan & Jalankan Pipeline

1. Buka **Airflow Web UI** di [http://localhost:8080](https://www.google.com/search?q=https%3A%2F%2Fwww.google.com%2Fsearch%3Fq%3Dhttp%253A%252F%252Flocalhost%253A8080) (login: `airflow` / `airflow`).

2. Aktifkan toggle DAG **`dag_etl_chatgpt_twitter`**, lalu klik tombol **Play (Trigger DAG)**.

3. Tunggu hingga seluruh kotak di **Graph View** berwarna hijau tua (*success*).

4. Buka **Portal Mini Data Warehouse** di [http://localhost:8501](https://www.google.com/search?q=https%3A%2F%2Fwww.google.com%2Fsearch%3Fq%3Dhttp%253A%252F%252Flocalhost%253A8501), pilih *running* terbaru pada dropdown, lalu eksplorasi atau unduh file CSV per bahasa.

&lt;details&gt;
&lt;summary&gt;&lt;b&gt;Opsi Alternatif: Jalankan Secara Lokal Tanpa Docker&lt;/b&gt;&lt;/summary&gt;

Gunakan mode ini jika hanya ingin menguji logika Python (`src/`) tanpa menyalakan kontainer Airflow:

```
# 1. Buat & aktifkan virtual environment
python -m venv .venv
source .venv/bin/activate   # Windows PowerShell: .venv\Scripts\Activate.ps1

# 2. Pasang dependensi
pip install -r requirements.txt

# 3. Jalankan pipeline lokal end-to-end
python -m src.run_local

```

&lt;/details&gt;

## Struktur Direktori & Skema Output

&lt;details&gt;
&lt;summary&gt;&lt;b&gt;Lihat Struktur Lengkap Folder Proyek&lt;/b&gt;&lt;/summary&gt;

```
proyek_etl_chatgpt_twitter/
├── dags/
│   └── dag_etl_chatgpt_twitter.py   # Definisi DAG, TaskGroup, XCom, & Audit Log
├── src/
│   ├── utils.py                     # Regex pembersih, kamus 61 bahasa, & helper
│   ├── extract.py                   # Sub-proses 1.1 & 1.2
│   ├── transform.py                 # Sub-proses 2.1, 2.2, 2.3, & 2.4
│   ├── load.py                      # Sub-proses 3.1, 3.2, & 3.3
│   └── run_local.py                 # Runner CLI lokal tanpa Airflow
├── webapp/
│   ├── app.py                       # Aplikasi Portal Data Warehouse (Streamlit)
│   ├── Dockerfile.webapp            # Image kontainer ke-7
│   └── requirements-webapp.txt
├── data/
│   └── chatgpt1.csv                 # Dataset mentah (50.001 baris)
├── docs/
│   └── images/                      # Screenshot & GIF dokumentasi README
├── output/
│   └── runs/<timestamp>__<trigger>/ # Folder output terisolasi per eksekusi
│       ├── by_language/             # 59 CSV (mis. clean_twitter_english_en.csv)
│       ├── summary_harian_global.csv
│       ├── summary_harian_per_bahasa.csv
│       ├── chatgpt_etl.db           # SQLite (4 tabel + 3 indeks)
│       └── run_metadata.json
├── docker-compose.yaml
├── Dockerfile
└── requirements.txt

```

&lt;/details&gt;

&lt;details&gt;
&lt;summary&gt;&lt;b&gt;Lihat Daftar 23 Kolom Data Bersih &amp; 4 Tabel SQLite&lt;/b&gt;&lt;/summary&gt;

* **Identitas & Waktu (6 kolom):** `tweet_id`, `datetime_utc`, `date_utc`, `hour_utc`, `day_of_week`, `username`

* **Bahasa & Teks Ganda (4 kolom):** `Language`, `language_name`, `text_context`, `text_normalized`

* **Sinyal Teks (6 kolom):** `url_count`, `mention_count`, `is_retweet`, `emoji_count`, `char_count`, `word_count`

* **Interaksi & Viralitas (7 kolom):** `like_count`, `retweet_count`, `reply_count`, `quote_count`, `total_engagement`, `virality_ratio`, `hastag_counts`

* **Tabel di `chatgpt_etl.db`:** `tweets_clean`, `daily_engagement_summary`, `daily_summary_global`, dan `etl_run_audit`.

&lt;/details&gt;

## Troubleshooting Cepat

&lt;details&gt;
&lt;summary&gt;&lt;b&gt;Klik jika mengalami kendala saat menjalankan Docker / Airflow&lt;/b&gt;&lt;/summary&gt;

> \[!IMPORTANT\]
> Jika `airflow-webserver` tidak bisa dibuka setelah `docker compose up -d`, tunggu sekitar 30–60 detik hingga proses migrasi awal selesai, lalu cek log dengan `docker compose logs airflow-webserver`.

* **Port `8080` atau `8501` sudah dipakai aplikasi lain:** Ubah pemetaan port sebelah kiri di `docker-compose.yaml` (misalnya `"8081:8080"` atau `"8502:8501"`), lalu jalankan ulang `docker compose up -d`.

* **Dataset `chatgpt1.csv` tidak ditemukan:** Pastikan file berada tepat di folder `data/chatgpt1.csv` sebelum menjalankan *Trigger DAG*.

* **Output belum muncul di Streamlit (`:8501`):** Pastikan eksekusi DAG di Airflow sudah selesai 100% hijau, lalu tekan tombol *Rerun* atau *refresh* halaman browser Streamlit.

&lt;/details&gt;

## Tim Pengembang — Kelompok 2

| Peran / Modul | Tanggung Jawab | 
| ----- | ----- | 
| **Modul Extract (`src/extract.py`)** | Validasi skema 6 kolom wajib, deteksi multiline, & audit profil 61 bahasa | 
| **Modul Transform (`src/transform.py`)** | Deduplikasi, pembersihan dual-text, ekstraksi UTC, & metrik viralitas | 
| **Modul Load (`src/load.py`)** | Partisi 59 CSV bahasa ramah baca, ringkasan harian UTC, & indeks SQLite | 
| **Orkestrasi & Portal (`dags/`, `webapp/`)** | Konfigurasi `TaskGroup` Airflow, Docker Compose 7 kontainer, & Portal Streamlit | 
