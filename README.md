![TorrServer-RS](top.jpg)

# TorrServer-RS

[![Rust](https://img.shields.io/badge/Rust-2024%20Edition-orange?logo=rust)](https://www.rust-lang.org/)
[![Pure Rust](https://img.shields.io/badge/unsafe-forbid-brightgreen)](src/lib.rs)
[![License: GPL-3.0](https://img.shields.io/badge/License-GPL--3.0-blue.svg)](#лицензия)

**TorrServer-RS** — высокопроизводительная реализация [TorrServer](https://github.com/YouROK/TorrServer) на чистом Rust (`#![forbid(unsafe_code)]`, без C/C++ и FFI-зависимостей) на базе адаптированного движка `librqbit`, `axum`, `redb` и встроенного веб-интерфейса в стиле Material Design 3.

Сервер сохраняет полную совместимость по HTTP API и JSON-схеме с оригинальным Go TorrServer, поэтому работает «из коробки» с **Lampa**, **Kodi** (`plugin.video.torrserve`), **VLC**, **mpv**, **TorrServe Android** и другими клиентами.

---

## Основные возможности

- **Полная совместимость с API TorrServer:** `/torrents`, `/torrent/upload`, `/stream`, `/play`, `/playlist`, `/playlistall/all.m3u`, `/subs`, `/settings`, `/viewed`, `/cache`, `/waf`, `/db/import`, `/echo`, `/stat`, `/magnets`, `/download/{size}`, `/shutdown`.
- **Быстрый RAM-кэш и мгновенная перемотка:** кольцевой буфер `TorrRamCache` со строгим соблюдением `CacheSize`, опережающим чтением (`ReaderReadAHead`), кооперативной загрузкой срочных кусков и поддержкой дискового кэша (`UseDisk`). Предзагрузка (`?preload` на `/stream` / `/play`) намеренно выполняется асинхронно: эндпоинт сразу возвращает `200 OK` и прогревает начало и хвост файла в фоне (`PreloadCache`, адаптивный бюджет до четверти буфера и отмена при старте воспроизведения с байта `0`), в отличие от блокирующего ожидания в оригинальном Go TorrServer.
- **Применение настроек на лету:** изменение размера кэша, лимитов скорости (`DownloadRateLimit`, `UploadRateLimit`, `DisableUpload`) и уровня логов (`EnableDebug`) происходит без разрыва стримов; изменение сетевых параметров, трекеров или хранилища автоматически выполняет горячий рестарт только BitTorrent-сессии без остановки HTTP и Web UI.
- **Безопасность для публичного VPS:**
  - HTTP Basic Auth (`-a` / `--httpauth`, файл `accs.db`) с fail-closed запуском, защитой от перебора паролей (rate-limit) и управлением аккаунтами из Web UI.
  - Встроенный Pure-Rust **HTTPS/TLS** (`rustls` + `rustls-rustcrypto`) с горячей перезагрузкой сертификатов (`POST /tls/reload`), отдельным интерфейсом `--ssl-ip` и режимом `--ssl-only`.
  - Встроенный **WAF** (IP whitelist/blacklist с поддержкой CIDR и проверка `Referer`).
  - Защита от **SSRF** при загрузке `.torrent` по URL, обращении к TMDB и загрузке списков трекеров (`TrackersListURL`).
- **Гибкая работа с трекерами:** полная поддержка `RetrackersMode` (`0` / `1` / `2` / `3`), автозагрузка `TrackersListURL` и отключение PEX (`DisablePEX`).
- **Миграция с оригинального TorrServer:** встроенный парсер `config.db` (bbolt) на чистом Rust — импорт торрентов, настроек и истории просмотров через `--import-db` или Web UI (`/db/import`).
- **Управление из Web UI:** перезагрузка сервера (`/restart`) и ручная проверка/установка обновлений с GitHub (с проверкой SHA-256 по `SHA256SUMS.txt` и smoke-тестом бинарника перед подменой).
- **Кроссплатформенность:** один статический бинарник (~7–8 МиБ вместе с Web UI) для Windows, Linux (x86_64, ARM64, ARMv7 musl) и Android.

---

## Производительность (сравнение с Go TorrServer)

Замеры выполнены встроенным бенчмарком `bench_compare` (`CacheSize = 64 MiB`, `ReaderReadAHead = 95%`, синтетический `.mkv` 512 МиБ по loopback, `N = 3` прогона, медиана; подробности в [BENCHMARK_RESULTS.md](BENCHMARK_RESULTS.md)):

| Метрика | Go TorrServer (`MatriX.151`) | Rust `torrserver-rs` | Разница |
|---|---:|---:|---:|
| Размер бинарника (с Web UI) | 60.97 MiB | **7.22 MiB** | **8.45× меньше** |
| Время старта (до `/echo 200 OK`) | 257.2 ms | **67.3 ms** | **3.82× быстрее** |
| Потребление RAM в простое (Idle RSS) | 43.55 MiB | **11.02 MiB** | **3.95× меньше** |
| Потоковое чтение (128 MiB) | 454.9 MiB/s | **944.2 MiB/s** | **2.08× быстрее** |
| 20 быстрых Range-перемоток (среднее / p95) | 8.9 / 13.8 ms | **2.6 / 3.8 ms** | **3.4× быстрее** |
| Пиковый RSS при стриминге + перемотках | 118.78 MiB | **81.77 MiB** | **1.45× меньше** |
| Живой магнет (7 GiB, burst 8 MiB / CPU) | 0.77 MiB/s / 14.8% | **8.70 MiB/s / 7.7%** | **11× быстрее / 2× ниже CPU** |

---

## Быстрый старт

Скачайте готовый бинарник для вашей платформы со страницы [Releases](https://github.com/Fartmaster14/torrserver-rs/releases) или воспользуйтесь скриптом установки для Linux.

### Установка и обновление на Linux (`systemd`)

```bash
curl -fsSL https://raw.githubusercontent.com/Fartmaster14/torrserver-rs/main/install.sh | sudo bash
```

Скрипт определяет дистрибутив Linux (`apt`, `dnf`, `yum`, `pacman`, `zypper`, `apk`), архитектуру и проверяет контрольную сумму по `SHA256SUMS.txt`:
- **Первичная установка:** выбор между юнитом **с возможностью обновления из Web UI** ([systemd/torrserver-rs-selfupdate.service](systemd/torrserver-rs-selfupdate.service)) и юнитом **без автообновления / read-only бинарник** ([systemd/torrserver-rs.service](systemd/torrserver-rs.service)), настройка порта и HTTP Basic Auth (`-a`).
- **Найден оригинальный Go TorrServer:** выбор действия (остановить или удалить) и перенос настроек, `accs.db` и базы `config.db` через `--import-db`.
- **Найден уже установленный `torrserver-rs`:** обновление бинарника с сохранением конфигурации/БД либо удаление (с выбором, сохранять ли базу и настройки в `/var/lib/torrserver`).

Дополнительные флаги скрипта: `--port <PORT>`, `--mode selfupdate|hardened`, `--version <TAG>`, `--binary <PATH>`, `--yes`.

### Локальный запуск

```bash
./torrserver-rs -p 8090 -d ./data
```

После запуска веб-интерфейс будет доступен по адресу `http://127.0.0.1:8090`.

### Миграция базы `config.db` из оригинального Go TorrServer

```bash
# Однократный импорт и запуск сервера
./torrserver-rs -d /var/lib/torrserver --import-db /path/to/config.db

# Только импорт без запуска сервера
./torrserver-rs -d /var/lib/torrserver --import-db /path/to/config.db --import-only
```

Также базу `config.db` можно загрузить прямо через Web UI (**Настройки → Интерфейс и система → Импорт config.db**).

---

## Развёртывание на VPS

### Вариант 1: За reverse proxy (Nginx / Caddy) с HTTPS (рекомендуется)

1. Создайте файл учётных записей `accs.db` (при флаге `-a` сервер запускается в режиме **fail-closed**: если `accs.db` отсутствует, пуст или содержит невалидный JSON, сервер завершится с ошибкой):
   ```bash
   mkdir -p /var/lib/torrserver
   echo '{"admin": "ВашСложныйПароль"}' > /var/lib/torrserver/accs.db
   chmod 600 /var/lib/torrserver/accs.db
   ```
2. Привяжите сервер строго к `127.0.0.1` и включите авторизацию:
   ```bash
   ./torrserver-rs -p 8090 -i 127.0.0.1 -d /var/lib/torrserver -a
   ```
3. Настройте проксирование в Nginx/Caddy с HTTPS и передачей реального IP клиента (`X-Forwarded-For`).

### Вариант 2: Встроенный HTTPS без внешнего прокси

```bash
./torrserver-rs \
  -d /var/lib/torrserver \
  -a \
  --ssl --ssl-only \
  --ssl-ip 0.0.0.0 --sslport 8091 \
  --sslcert /etc/letsencrypt/live/example.com/fullchain.pem \
  --sslkey /etc/letsencrypt/live/example.com/privkey.pem
```

Для обновления сертификатов без перезапуска сервера достаточно вызвать `POST /tls/reload` (например, из deploy-hook `certbot`) или нажать кнопку обновления сертификатов в Web UI.

---

## Основные аргументы командной строки

| Флаг | Описание |
|---|---|
| `-p, --port <PORT>` | Порт HTTP-сервера (по умолчанию `8090`) |
| `-i, --ip <IP>` | IP-адрес привязки HTTP (можно указывать несколько раз) |
| `-d, --path <DIR>` | Каталог базы данных (`config.redb`, `settings.json`, `accs.db`) |
| `-a, --httpauth` | Включить HTTP Basic Auth по `<path>/accs.db` (fail-closed) |
| `-r, --rdb` | Режим только для чтения (блокирует изменения БД, настроек, рестарт/обновление) |
| `-s, --searchwa` | Разрешить `/poster/search` без авторизации (с лимитом 20 req/min на IP) |
| `--ssl`, `--sslport <PORT>` | Включить встроенный HTTPS и указать порт |
| `--ssl-ip <IP>` | Отдельный IP-адрес привязки для HTTPS |
| `--ssl-only` | Отключить plain HTTP и работать только по HTTPS |
| `--sslcert`, `--sslkey` | Пути к PEM-сертификату и приватному ключу |
| `--torrentaddr <ADDR>` | Явный адрес/порт для BitTorrent-клиента |
| `--proxyurl <URL>` | SOCKS5/HTTP прокси для исходящих BitTorrent-соединений пиров |
| `--torrentsdir <DIR>` | Автозагрузка `.torrent` файлов из директории при старте |
| `--maxsize <BYTES>` | Максимальный размер отдаваемого файла в байтах (`0` — без лимита) |
| `--threads <N>` | Количество рабочих потоков Tokio |
| `--import-db <FILE>` | Импорт `config.db` (bbolt) из оригинального TorrServer |

---

## Сборка из исходников

Требования: **Rust** (edition 2024) и **Node.js** (для сборки Web UI).

```bash
# 1. Сборка встроенного Web UI
cd web-ui
npm ci
npx tsc --noEmit && npm run build
cd ..

# 2. Тесты и проверка clippy
cargo test
cargo test -p librqbit --lib
cargo clippy --all-targets -- -D warnings

# 3. Релизная сборка
cargo build --release --bin torrserver-rs
```

Для кросс-компиляции под Linux `musl` и Android используйте стандартный флаг `--target` (параметры линковщиков заданы в [.cargo/config.toml](.cargo/config.toml)).

---

## Благодарности и кредиты

- **[YouROK / TorrServer](https://github.com/YouROK/TorrServer)** — оригинальный проект, идея, архитектура API, протокол взаимодействия с клиентами и экосистема.
- **[ikatson / rqbit (`librqbit`)](https://github.com/ikatson/rqbit)** — асинхронный BitTorrent-движок на Rust (лицензия Apache-2.0), послуживший основой сетевого слоя.
- Сообществу и авторам открытых библиотек: **[Tokio](https://tokio.rs/)**, **[Axum](https://github.com/tokio-rs/axum)**, **[redb](https://github.com/cberner/redb)**, **[Rustls](https://github.com/rustls/rustls)** / **RustCrypto**, **[Preact](https://preactjs.com/)** и **[Tailwind CSS](https://tailwindcss.com/)**.

---

## Лицензия

Проект распространяется под лицензией **GNU General Public License v3.0 (GPL-3.0)** — подробности см. в файле [`LICENSE`](LICENSE).
Вендоризованные компоненты `librqbit` распространяются под лицензией **Apache-2.0**.
