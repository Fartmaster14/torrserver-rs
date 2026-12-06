#!/usr/bin/env bash
set -euo pipefail

GITHUB_REPO="Fartmaster14/torrserver-rs"
DATA_DIR="/var/lib/torrserver"
SERVICE_NAME="torrserver-rs"
SERVICE_USER="torrserver"
SERVICE_GROUP="torrserver"
UNIT_PATH="/etc/systemd/system/${SERVICE_NAME}.service"
HARDENED_BIN="/usr/local/bin/torrserver-rs"
SELFUPDATE_DIR="/opt/torrserver-rs/bin"
SELFUPDATE_BIN="${SELFUPDATE_DIR}/torrserver-rs"

OPT_YES=0
OPT_VERSION="latest"
OPT_BINARY=""
OPT_PORT=""
OPT_MODE=""

DISTRO_ID="unknown"
DISTRO_LIKE=""
DISTRO_PRETTY="Linux"
PKG_MGR="unknown"
ARCH_ASSET=""
TMP_DIR=""

log_info()  { printf '[INFO] %s\n' "$*"; }
log_warn()  { printf '[WARN] %s\n' "$*" >&2; }
log_err()   { printf '[ERROR] %s\n' "$*" >&2; }
die()       { log_err "$*"; exit 1; }

cleanup() {
    if [[ -n "${TMP_DIR:-}" && -d "${TMP_DIR}" ]]; then
        rm -rf "${TMP_DIR}"
    fi
    if [[ -n "${MIGRATE_STAGED_DIR:-}" && -d "${MIGRATE_STAGED_DIR}" ]]; then
        rm -rf "${MIGRATE_STAGED_DIR}"
    fi
}
trap cleanup EXIT

usage() {
    cat <<'EOF'
Использование: install.sh [опции]

Опции:
  -h, --help                 Показать справку
  -y, --yes                  Автоматическое подтверждение по умолчанию
      --version <TAG>        Установить указанный тег релиза GitHub (по умолчанию: latest)
      --binary <PATH>        Установить готовый локальный бинарник torrserver-rs вместо загрузки с GitHub
      --port <PORT>          HTTP-порт сервера (по умолчанию: 8090)
      --mode <MODE>          Режим systemd-юнита: selfupdate | hardened
EOF
}

parse_args() {
    while [[ $# -gt 0 ]]; do
        case "$1" in
            -h|--help)
                usage
                exit 0
                ;;
            -y|--yes)
                OPT_YES=1
                shift
                ;;
            --version)
                [[ $# -ge 2 ]] || die "--version требует аргумент"
                OPT_VERSION="$2"
                shift 2
                ;;
            --binary)
                [[ $# -ge 2 ]] || die "--binary требует путь к файлу"
                OPT_BINARY="$2"
                shift 2
                ;;
            --port)
                [[ $# -ge 2 ]] || die "--port требует номер порта"
                OPT_PORT="$2"
                shift 2
                ;;
            --mode)
                [[ $# -ge 2 ]] || die "--mode требует значение selfupdate или hardened"
                [[ "$2" == "selfupdate" || "$2" == "hardened" ]] || die "Неверный --mode: $2 (ожидается selfupdate или hardened)"
                OPT_MODE="$2"
                shift 2
                ;;
            *)
                die "Неизвестная опция: $1 (используйте --help)"
                ;;
        esac
    done
}

read_input() {
    local prompt="$1"
    local default="${2:-}"
    local ans=""
    if [[ "${OPT_YES}" -eq 1 ]]; then
        printf '%s' "${default}"
        return 0
    fi
    if [[ -t 0 ]]; then
        read -r -p "${prompt}" ans || true
    elif [[ -r /dev/tty ]]; then
        read -r -p "${prompt}" ans </dev/tty || true
    else
        ans="${default}"
    fi
    if [[ -z "${ans}" ]]; then
        ans="${default}"
    fi
    printf '%s' "${ans}"
}

ask_yes_no() {
    local prompt="$1"
    local default="${2:-y}"
    local hint="[Y/n]"
    [[ "${default}" == "n" ]] && hint="[y/N]"
    while true; do
        local ans
        ans="$(read_input "${prompt} ${hint}: " "${default}")"
        case "${ans,,}" in
            y|yes|д|да) return 0 ;;
            n|no|н|нет) return 1 ;;
            *) log_warn "Введите y (да) или n (нет)." ;;
        esac
    done
}

check_root_and_os() {
    [[ "$(uname -s)" == "Linux" ]] || die "Скрипт предназначен только для Linux."
    [[ "$(id -u)" -eq 0 ]] || die "Запустите скрипт с правами root (например: sudo bash $0)."
    command -v systemctl >/dev/null 2>&1 || die "systemd (systemctl) не найден в системе."
    if [[ ! -d /run/systemd/system ]]; then
        log_warn "systemd не является активным PID 1 (возможно контейнер); настройка сервисов может потребовать ручного запуска."
    fi
}

detect_distro() {
    if [[ -r /etc/os-release ]]; then
        # shellcheck disable=SC1091
        . /etc/os-release
        DISTRO_ID="${ID:-unknown}"
        DISTRO_LIKE="${ID_LIKE:-}"
        DISTRO_PRETTY="${PRETTY_NAME:-${DISTRO_ID}}"
    fi

    if command -v apt-get >/dev/null 2>&1; then
        PKG_MGR="apt"
    elif command -v dnf >/dev/null 2>&1; then
        PKG_MGR="dnf"
    elif command -v yum >/dev/null 2>&1; then
        PKG_MGR="yum"
    elif command -v pacman >/dev/null 2>&1; then
        PKG_MGR="pacman"
    elif command -v zypper >/dev/null 2>&1; then
        PKG_MGR="zypper"
    elif command -v apk >/dev/null 2>&1; then
        PKG_MGR="apk"
    else
        PKG_MGR="unknown"
    fi

    log_info "Дистрибутив: ${DISTRO_PRETTY} (id=${DISTRO_ID}, pkg=${PKG_MGR})"
}

detect_arch() {
    local machine
    machine="$(uname -m)"
    case "${machine}" in
        x86_64|amd64)          ARCH_ASSET="torrserver-rs-linux-amd64" ;;
        aarch64|arm64)         ARCH_ASSET="torrserver-rs-linux-arm64" ;;
        armv7l|armv7|armhf|armv6l) ARCH_ASSET="torrserver-rs-linux-armv7" ;;
        *) die "Неподдерживаемая архитектура: ${machine}" ;;
    esac
    log_info "Архитектура: ${machine} -> ${ARCH_ASSET}"
}

ensure_dependencies() {
    local need_pkgs=()
    if ! command -v curl >/dev/null 2>&1 && ! command -v wget >/dev/null 2>&1; then
        need_pkgs+=("curl")
    fi
    if ! command -v sha256sum >/dev/null 2>&1 && ! command -v shasum >/dev/null 2>&1; then
        need_pkgs+=("coreutils")
    fi
    [[ ${#need_pkgs[@]} -eq 0 ]] && return 0

    log_info "Установка недостающих зависимостей: ${need_pkgs[*]}"
    case "${PKG_MGR}" in
        apt)
            DEBIAN_FRONTEND=noninteractive apt-get update -qq
            DEBIAN_FRONTEND=noninteractive apt-get install -y -qq curl ca-certificates coreutils
            ;;
        dnf)
            dnf install -y -q curl ca-certificates coreutils
            ;;
        yum)
            yum install -y -q curl ca-certificates coreutils
            ;;
        pacman)
            pacman -Sy --noconfirm --needed curl ca-certificates coreutils
            ;;
        zypper)
            zypper --non-interactive install -y curl ca-certificates coreutils
            ;;
        apk)
            apk add --no-cache curl ca-certificates coreutils bash
            ;;
        *)
            die "Не найден curl/wget или поддерживаемый пакетный менеджер; установите curl и sha256sum вручную."
            ;;
    esac
}

http_get() {
    local url="$1"
    local out="$2"
    if command -v curl >/dev/null 2>&1; then
        curl -fLsS --connect-timeout 10 --max-time 180 -H "User-Agent: torrserver-rs-installer" -o "${out}" "${url}"
    else
        wget -q -T 30 -O "${out}" "${url}"
    fi
}

verify_sha256() {
    local sums_file="$1"
    local bin_file="$2"
    local asset_name="$3"
    local expected actual
    expected="$(awk -v name="${asset_name}" '$2 == name || $2 == ("*" name) || $2 == ("./" name) { print tolower($1); exit }' "${sums_file}")"
    [[ -n "${expected}" ]] || die "В SHA256SUMS.txt отсутствует контрольная сумма для ${asset_name}"
    if command -v sha256sum >/dev/null 2>&1; then
        actual="$(sha256sum "${bin_file}" | awk '{print tolower($1)}')"
    else
        actual="$(shasum -a 256 "${bin_file}" | awk '{print tolower($1)}')"
    fi
    [[ "${expected}" == "${actual}" ]] || die "Контрольная сумма SHA-256 не совпала! Ожидалось ${expected}, получено ${actual}"
    log_info "SHA-256 проверен: ${actual}"
}

fetch_release_binary() {
    local dest="$1"
    TMP_DIR="$(mktemp -d)"

    if [[ -n "${OPT_BINARY}" ]]; then
        [[ -f "${OPT_BINARY}" ]] || die "Локальный бинарник не найден: ${OPT_BINARY}"
        cp -f "${OPT_BINARY}" "${dest}"
        chmod 0755 "${dest}"
        "${dest}" --version >/dev/null 2>&1 || die "Проверка ${dest} --version завершилась ошибкой"
        log_info "Используется локальный бинарник: $("${dest}" --version 2>/dev/null || true)"
        return 0
    fi

    local api_url
    if [[ "${OPT_VERSION}" == "latest" ]]; then
        api_url="https://api.github.com/repos/${GITHUB_REPO}/releases/latest"
    else
        api_url="https://api.github.com/repos/${GITHUB_REPO}/releases/tags/${OPT_VERSION}"
    fi

    local release_json="${TMP_DIR}/release.json"
    log_info "Запрос информации о релизе (${OPT_VERSION}) из ${GITHUB_REPO}..."
    if ! http_get "${api_url}" "${release_json}"; then
        die "Не удалось получить релиз с GitHub (${api_url}). Проверьте наличие опубликованного релиза или используйте --binary <путь>."
    fi

    local tag asset_url sums_url
    tag="$(grep -oE '"tag_name"[[:space:]]*:[[:space:]]*"[^"]+"' "${release_json}" | head -n1 | sed -E 's/.*"([^"]+)"$/\1/' || true)"
    asset_url="$(grep -oE '"browser_download_url"[[:space:]]*:[[:space:]]*"[^"]+"' "${release_json}" | sed -E 's/.*"([^"]+)"$/\1/' | grep -E "/${ARCH_ASSET}\$" | head -n1 || true)"
    sums_url="$(grep -oE '"browser_download_url"[[:space:]]*:[[:space:]]*"[^"]+"' "${release_json}" | sed -E 's/.*"([^"]+)"$/\1/' | grep -E "/SHA256SUMS\\.txt\$" | head -n1 || true)"

    [[ -n "${asset_url}" ]] || die "В релизе ${tag:-unknown} не найден файл ${ARCH_ASSET}"
    log_info "Загрузка ${ARCH_ASSET} (${tag:-unknown})..."
    local dl_bin="${TMP_DIR}/${ARCH_ASSET}"
    http_get "${asset_url}" "${dl_bin}"

    if [[ -n "${sums_url}" ]]; then
        local sums_file="${TMP_DIR}/SHA256SUMS.txt"
        http_get "${sums_url}" "${sums_file}"
        verify_sha256 "${sums_file}" "${dl_bin}" "${ARCH_ASSET}"
    else
        log_warn "SHA256SUMS.txt отсутствует в релизе ${tag:-unknown}; проверка контрольной суммы пропущена."
    fi

    chmod 0755 "${dl_bin}"
    "${dl_bin}" --version >/dev/null 2>&1 || die "Скачанный бинарник не прошёл проверку --version"
    mv -f "${dl_bin}" "${dest}"
    chmod 0755 "${dest}"
    log_info "Бинарник готов: $("${dest}" --version 2>/dev/null || true)"
}

find_unit_file() {
    local unit="$1"
    for dir in /etc/systemd/system /lib/systemd/system /usr/lib/systemd/system; do
        if [[ -f "${dir}/${unit}" ]]; then
            printf '%s' "${dir}/${unit}"
            return 0
        fi
    done
    local frag=""
    frag="$(systemctl show -p FragmentPath --value "${unit}" 2>/dev/null || true)"
    if [[ -n "${frag}" && -f "${frag}" ]]; then
        printf '%s' "${frag}"
        return 0
    fi
    return 1
}

parse_unit_exec_line() {
    local unit_file="$1"
    grep -E '^[[:space:]]*ExecStart=' "${unit_file}" | tail -n1 | sed -E 's/^[[:space:]]*ExecStart=[-@:+!]*//' || true
}

extract_arg_from_cmdline() {
    local cmdline="$1"
    shift
    local tokens=()
    read -r -a tokens <<< "${cmdline}" || true
    local i=0
    while [[ $i -lt ${#tokens[@]} ]]; do
        local tok="${tokens[$i]}"
        for flag in "$@"; do
            if [[ "${tok}" == "${flag}" && $((i + 1)) -lt ${#tokens[@]} ]]; then
                printf '%s' "${tokens[$((i + 1))]}"
                return 0
            elif [[ "${tok}" == "${flag}="* ]]; then
                printf '%s' "${tok#*=}"
                return 0
            fi
        done
        i=$((i + 1))
    done
    return 1
}

has_flag_in_cmdline() {
    local cmdline="$1"
    shift
    local tokens=()
    read -r -a tokens <<< "${cmdline}" || true
    for tok in "${tokens[@]}"; do
        for flag in "$@"; do
            [[ "${tok}" == "${flag}" ]] && return 0
        done
    done
    return 1
}

ensure_service_user() {
    if ! getent group "${SERVICE_GROUP}" >/dev/null 2>&1; then
        groupadd --system "${SERVICE_GROUP}" 2>/dev/null || addgroup -S "${SERVICE_GROUP}" 2>/dev/null || true
    fi
    if ! id -u "${SERVICE_USER}" >/dev/null 2>&1; then
        local nologin="/usr/sbin/nologin"
        [[ -x "${nologin}" ]] || nologin="/sbin/nologin"
        [[ -x "${nologin}" ]] || nologin="/bin/false"
        useradd --system --gid "${SERVICE_GROUP}" --home-dir "${DATA_DIR}" --shell "${nologin}" --no-create-home "${SERVICE_USER}" 2>/dev/null \
            || adduser -S -H -G "${SERVICE_GROUP}" -h "${DATA_DIR}" -s "${nologin}" "${SERVICE_USER}"
    fi
    mkdir -p "${DATA_DIR}"
    chown -R "${SERVICE_USER}:${SERVICE_GROUP}" "${DATA_DIR}"
}

RS_FOUND=0
RS_UNIT_FILE=""
RS_BIN=""
RS_DATA_DIR="${DATA_DIR}"
RS_MODE=""
RS_PORT="8090"
RS_HTTPAUTH=0

GO_FOUND=0
GO_UNIT_NAME=""
GO_UNIT_FILE=""
GO_BIN=""
GO_DATA_DIR=""
GO_PORT=""
GO_HTTPAUTH=0
GO_CONFIG_DB=""
GO_ACCS_DB=""

detect_existing_rs() {
    if RS_UNIT_FILE="$(find_unit_file "${SERVICE_NAME}.service")"; then
        RS_FOUND=1
        local exec_line
        exec_line="$(parse_unit_exec_line "${RS_UNIT_FILE}")"
        if [[ -n "${exec_line}" ]]; then
            read -r RS_BIN _ <<< "${exec_line}" || true
            RS_BIN="${RS_BIN#\"}"
            RS_BIN="${RS_BIN%\"}"
            RS_DATA_DIR="$(extract_arg_from_cmdline "${exec_line}" "-d" "--path" | tr -d '"' || printf '%s' "${DATA_DIR}")"
            [[ -n "${RS_DATA_DIR}" ]] || RS_DATA_DIR="${DATA_DIR}"
            RS_PORT="$(extract_arg_from_cmdline "${exec_line}" "-p" "--port" | tr -d '"' || printf '8090')"
            [[ -n "${RS_PORT}" ]] || RS_PORT="8090"
            has_flag_in_cmdline "${exec_line}" "-a" "--httpauth" && RS_HTTPAUTH=1
        fi
        if grep -qE 'ReadWritePaths=.*(/opt/torrserver-rs/bin|\b'"${SELFUPDATE_DIR}"'\b)' "${RS_UNIT_FILE}" 2>/dev/null \
            || [[ "${RS_BIN}" == "${SELFUPDATE_BIN}" ]]; then
            RS_MODE="selfupdate"
        else
            RS_MODE="hardened"
        fi
    fi

    if [[ -z "${RS_BIN}" ]]; then
        for cand in "${SELFUPDATE_BIN}" "${HARDENED_BIN}" "$(command -v torrserver-rs 2>/dev/null || true)"; do
            [[ -n "${cand}" && -x "${cand}" ]] || continue
            if "${cand}" --version 2>/dev/null | grep -qi "torrserver-rs"; then
                RS_FOUND=1
                RS_BIN="$(readlink -f "${cand}" 2>/dev/null || printf '%s' "${cand}")"
                if [[ "${RS_BIN}" == "${SELFUPDATE_BIN}" ]]; then
                    RS_MODE="${RS_MODE:-selfupdate}"
                else
                    RS_MODE="${RS_MODE:-hardened}"
                fi
                break
            fi
        done
    fi
}

detect_existing_go() {
    local cand_units=("torrserver.service" "TorrServer.service" "torrserver-go.service")
    for u in "${cand_units[@]}"; do
        local uf=""
        if uf="$(find_unit_file "${u}")"; then
            local exec_line bin_cand=""
            exec_line="$(parse_unit_exec_line "${uf}")"
            read -r bin_cand _ <<< "${exec_line}" || true
            bin_cand="${bin_cand#\"}"
            bin_cand="${bin_cand%\"}"
            if [[ -n "${bin_cand}" ]] && "${bin_cand}" --version 2>/dev/null | grep -qi "torrserver-rs"; then
                continue
            fi
            GO_FOUND=1
            GO_UNIT_NAME="${u}"
            GO_UNIT_FILE="${uf}"
            GO_BIN="${bin_cand}"
            GO_DATA_DIR="$(extract_arg_from_cmdline "${exec_line}" "-d" "--path" | tr -d '"' || true)"
            GO_PORT="$(extract_arg_from_cmdline "${exec_line}" "-p" "--port" | tr -d '"' || true)"
            has_flag_in_cmdline "${exec_line}" "-a" "--httpauth" && GO_HTTPAUTH=1
            if [[ -z "${GO_DATA_DIR}" ]]; then
                GO_DATA_DIR="$(grep -E '^[[:space:]]*WorkingDirectory=' "${uf}" | tail -n1 | sed -E 's/^[[:space:]]*WorkingDirectory=//' | tr -d '"' || true)"
            fi
            if [[ -z "${GO_DATA_DIR}" && -n "${GO_BIN}" ]]; then
                GO_DATA_DIR="$(dirname "${GO_BIN}")"
            fi
            break
        fi
    done

    if [[ -z "${GO_BIN}" ]]; then
        local cands=(
            "/opt/torrserver/torrserver"
            "/usr/local/bin/torrserver"
            "/usr/local/bin/TorrServer"
            "/usr/bin/torrserver"
            "/usr/bin/TorrServer"
            "$(command -v torrserver 2>/dev/null || true)"
        )
        for p in /opt/torrserver/TorrServer*; do
            [[ -e "$p" ]] && cands+=("$p")
        done
        for cand in "${cands[@]}"; do
            [[ -n "${cand}" && -x "${cand}" && ! -d "${cand}" ]] || continue
            if "${cand}" --version 2>/dev/null | grep -qi "torrserver-rs"; then
                continue
            fi
            GO_FOUND=1
            GO_BIN="${cand}"
            break
        done
    fi

    if pgrep -fa '(^|/)(torrserver|TorrServer)(-linux-[^ ]*)?( |$)' 2>/dev/null | grep -qv "torrserver-rs"; then
        GO_FOUND=1
    fi

    local search_dirs=()
    [[ -n "${GO_DATA_DIR}" ]] && search_dirs+=("${GO_DATA_DIR}")
    [[ -n "${GO_BIN}" ]] && search_dirs+=("$(dirname "${GO_BIN}")")
    search_dirs+=("/opt/torrserver" "/var/lib/torrserver" "/etc/torrserver")
    for d in "${search_dirs[@]}"; do
        [[ -d "${d}" ]] || continue
        if [[ -z "${GO_CONFIG_DB}" && -f "${d}/config.db" ]]; then
            GO_CONFIG_DB="${d}/config.db"
            GO_FOUND=1
            [[ -z "${GO_DATA_DIR}" ]] && GO_DATA_DIR="${d}"
        fi
        if [[ -z "${GO_ACCS_DB}" && -f "${d}/accs.db" ]]; then
            GO_ACCS_DB="${d}/accs.db"
        fi
    done
}

write_systemd_unit() {
    local mode="$1"
    local bin_path="$2"
    local data_dir="$3"
    local port="$4"
    local use_auth="$5"

    local exec_args="-p ${port} -d ${data_dir}"
    [[ "${use_auth}" -eq 1 ]] && exec_args="${exec_args} -a"

    if [[ "${mode}" == "selfupdate" ]]; then
        cat > "${UNIT_PATH}" <<EOF
[Unit]
Description=TorrServer-RS BitTorrent HTTP Streaming Server (Web UI Self-Update Enabled)
After=network-online.target nss-lookup.target
Wants=network-online.target

[Service]
Type=simple
User=${SERVICE_USER}
Group=${SERVICE_GROUP}
StateDirectory=torrserver
WorkingDirectory=${data_dir}
Environment=RUST_LOG=info,librqbit_upnp=error
ExecStart=${bin_path} ${exec_args}
KillSignal=SIGINT
TimeoutStopSec=15
Restart=on-failure
RestartSec=5s
LimitNOFILE=65536

# Security hardening with dedicated writable bin dir for Web UI /update/apply + exec() restart.
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ProtectHome=read-only
ReadWritePaths=${data_dir} ${SELFUPDATE_DIR}

[Install]
WantedBy=multi-user.target
EOF
    else
        cat > "${UNIT_PATH}" <<EOF
[Unit]
Description=TorrServer-RS BitTorrent HTTP Streaming Server (Hardened / No Self-Update)
After=network-online.target nss-lookup.target
Wants=network-online.target

[Service]
Type=simple
User=${SERVICE_USER}
Group=${SERVICE_GROUP}
StateDirectory=torrserver
WorkingDirectory=${data_dir}
Environment=RUST_LOG=info,librqbit_upnp=error
ExecStart=${bin_path} ${exec_args}
KillSignal=SIGINT
TimeoutStopSec=15
Restart=on-failure
RestartSec=5s
LimitNOFILE=65536

# Security hardening: executable stays read-only (root:root). Web UI self-update is disabled.
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ProtectHome=read-only
ReadWritePaths=${data_dir}

[Install]
WantedBy=multi-user.target
EOF
    fi
    chmod 0644 "${UNIT_PATH}"
}

uninstall_rs() {
    local data_dir="${RS_DATA_DIR:-${DATA_DIR}}"
    local keep_data=1
    if [[ -d "${data_dir}" ]]; then
        if ask_yes_no "Сохранить настройки и базу торрентов в ${data_dir}?" "y"; then
            keep_data=1
        else
            keep_data=0
        fi
    fi

    log_info "Остановка и удаление сервиса ${SERVICE_NAME}..."
    systemctl stop "${SERVICE_NAME}.service" 2>/dev/null || true
    systemctl disable "${SERVICE_NAME}.service" 2>/dev/null || true
    if [[ -n "${RS_UNIT_FILE}" && -f "${RS_UNIT_FILE}" ]]; then
        rm -f "${RS_UNIT_FILE}"
    fi
    rm -f "${UNIT_PATH}"
    systemctl daemon-reload || true

    rm -f "${HARDENED_BIN}" "${SELFUPDATE_BIN}"
    if [[ -n "${RS_BIN}" && -f "${RS_BIN}" ]]; then
        rm -f "${RS_BIN}"
    fi
    rm -rf "/opt/torrserver-rs"

    if [[ "${keep_data}" -eq 0 && -n "${data_dir}" && "${data_dir}" != "/" ]]; then
        log_warn "Удаление каталога данных ${data_dir}..."
        rm -rf "${data_dir}"
        if id -u "${SERVICE_USER}" >/dev/null 2>&1; then
            userdel "${SERVICE_USER}" 2>/dev/null || deluser "${SERVICE_USER}" 2>/dev/null || true
        fi
        if getent group "${SERVICE_GROUP}" >/dev/null 2>&1; then
            groupdel "${SERVICE_GROUP}" 2>/dev/null || delgroup "${SERVICE_GROUP}" 2>/dev/null || true
        fi
        log_info "torrserver-rs и все его данные удалены."
    else
        log_info "torrserver-rs удалён. Настройки и база торрентов сохранены в: ${data_dir}"
    fi
}

update_existing_rs() {
    local target_bin="${RS_BIN}"
    local mode="${RS_MODE:-hardened}"
    if [[ -z "${target_bin}" ]]; then
        if [[ "${mode}" == "selfupdate" ]]; then
            target_bin="${SELFUPDATE_BIN}"
        else
            target_bin="${HARDENED_BIN}"
        fi
    fi

    local new_bin_stage
    new_bin_stage="$(mktemp "/tmp/torrserver-rs.new.XXXXXX")"
    fetch_release_binary "${new_bin_stage}"

    log_info "Остановка ${SERVICE_NAME} на время обновления..."
    systemctl stop "${SERVICE_NAME}.service" 2>/dev/null || true

    mkdir -p "$(dirname "${target_bin}")"
    mv -f "${new_bin_stage}" "${target_bin}"
    chmod 0755 "${target_bin}"
    if [[ "${mode}" == "selfupdate" ]]; then
        ensure_service_user
        chown -R "${SERVICE_USER}:${SERVICE_GROUP}" "/opt/torrserver-rs"
        ln -sf "${target_bin}" "${HARDENED_BIN}"
    else
        chown root:root "${target_bin}"
    fi

    if [[ -f "${UNIT_PATH}" ]]; then
        systemctl daemon-reload || true
        systemctl restart "${SERVICE_NAME}.service" || systemctl start "${SERVICE_NAME}.service"
        log_info "Обновление завершено. Текущий статус сервиса:"
        systemctl --no-pager --full status "${SERVICE_NAME}.service" | head -n 12 || true
    else
        log_info "Бинарник ${target_bin} обновлён."
    fi
}

handle_existing_rs() {
    echo ""
    log_info "Обнаружена существующая установка torrserver-rs:"
    [[ -n "${RS_UNIT_FILE}" ]] && log_info "  Юнит:    ${RS_UNIT_FILE}"
    [[ -n "${RS_BIN}" ]]       && log_info "  Бинарник:${RS_BIN} ($("${RS_BIN}" --version 2>/dev/null || echo 'unknown'))"
    log_info "  Данные:  ${RS_DATA_DIR} (режим: ${RS_MODE:-hardened}, порт: ${RS_PORT})"
    echo ""
    echo "Что сделать с существующим torrserver-rs?"
    echo "  1) Обновить (сохранить настройки, базу и текущий режим юнита)"
    echo "  2) Удалить torrserver-rs"
    echo "  3) Выйти без изменений"

    while true; do
        local ch
        ch="$(read_input "Выберите вариант [1-3] (по умолчанию 1): " "1")"
        case "${ch}" in
            1) update_existing_rs; exit 0 ;;
            2) uninstall_rs; exit 0 ;;
            3) log_info "Отменено пользователем."; exit 0 ;;
            *) log_warn "Введите 1, 2 или 3." ;;
        esac
    done
}

MIGRATE_STAGED_DIR=""
MIGRATE_PORT=""
MIGRATE_HTTPAUTH=0

handle_existing_go() {
    echo ""
    log_warn "Обнаружена установка оригинального Go TorrServer:"
    [[ -n "${GO_UNIT_FILE}" ]] && log_info "  Сервис:   ${GO_UNIT_NAME} (${GO_UNIT_FILE})"
    [[ -n "${GO_BIN}" ]]       && log_info "  Бинарник: ${GO_BIN}"
    [[ -n "${GO_DATA_DIR}" ]]  && log_info "  Каталог:  ${GO_DATA_DIR}"
    [[ -n "${GO_CONFIG_DB}" ]] && log_info "  База DB:  ${GO_CONFIG_DB}"
    [[ -n "${GO_ACCS_DB}" ]]   && log_info "  Аккаунты: ${GO_ACCS_DB}"
    echo ""
    echo "Что сделать с оригинальным TorrServer?"
    echo "  1) Остановить и отключить автозапуск (оставить файлы на диске)"
    echo "  2) Удалить сервис и бинарник оригинального TorrServer"
    echo "  3) Не трогать (может возникнуть конфликт портов при запуске)"

    local go_action="1"
    while true; do
        go_action="$(read_input "Выберите действие [1-3] (по умолчанию 1): " "1")"
        [[ "${go_action}" == "1" || "${go_action}" == "2" || "${go_action}" == "3" ]] && break
        log_warn "Введите 1, 2 или 3."
    done

    local want_migrate=0
    if [[ -n "${GO_CONFIG_DB}" || -n "${GO_ACCS_DB}" ]]; then
        if ask_yes_no "Перенести настройки и базу торрентов из оригинального TorrServer в torrserver-rs?" "y"; then
            want_migrate=1
        fi
    fi

    # Сначала создаём резервную копию переносимых файлов (до остановки/удаления старого TorrServer).
    if [[ "${want_migrate}" -eq 1 ]]; then
        MIGRATE_STAGED_DIR="$(mktemp -d "/tmp/torrserver-migrate.XXXXXX")"
        if [[ -n "${GO_CONFIG_DB}" && -f "${GO_CONFIG_DB}" ]]; then
            cp -f "${GO_CONFIG_DB}" "${MIGRATE_STAGED_DIR}/config.db"
            log_info "Скопирована база Go для импорта: ${GO_CONFIG_DB}"
        fi
        if [[ -n "${GO_ACCS_DB}" && -f "${GO_ACCS_DB}" ]]; then
            cp -f "${GO_ACCS_DB}" "${MIGRATE_STAGED_DIR}/accs.db"
            log_info "Скопирован файл авторизации: ${GO_ACCS_DB}"
        fi
        if [[ -n "${GO_DATA_DIR}" && -f "${GO_DATA_DIR}/settings.json" ]]; then
            cp -f "${GO_DATA_DIR}/settings.json" "${MIGRATE_STAGED_DIR}/settings.json"
        fi
        [[ -n "${GO_PORT}" ]] && MIGRATE_PORT="${GO_PORT}"
        [[ "${GO_HTTPAUTH}" -eq 1 ]] && MIGRATE_HTTPAUTH=1
    fi

    if [[ "${go_action}" == "1" || "${go_action}" == "2" ]]; then
        if [[ -n "${GO_UNIT_NAME}" ]]; then
            log_info "Остановка ${GO_UNIT_NAME}..."
            systemctl stop "${GO_UNIT_NAME}" 2>/dev/null || true
            systemctl disable "${GO_UNIT_NAME}" 2>/dev/null || true
        fi
        pkill -TERM -f '(^|/)(torrserver|TorrServer)(-linux-[^ ]*)?( |$)' 2>/dev/null || true
        sleep 1
    fi

    if [[ "${go_action}" == "2" ]]; then
        log_info "Удаление оригинального TorrServer..."
        if [[ -n "${GO_UNIT_FILE}" && -f "${GO_UNIT_FILE}" ]]; then
            rm -f "${GO_UNIT_FILE}"
            systemctl daemon-reload || true
        fi
        if [[ -n "${GO_BIN}" && -f "${GO_BIN}" && "${GO_BIN}" != "${HARDENED_BIN}" && "${GO_BIN}" != "${SELFUPDATE_BIN}" ]]; then
            rm -f "${GO_BIN}"
        fi
        if [[ -n "${GO_DATA_DIR}" && "${GO_DATA_DIR}" != "${DATA_DIR}" && "${GO_DATA_DIR}" != "/" ]]; then
            if [[ "${want_migrate}" -eq 1 ]] || ask_yes_no "Удалить старый каталог ${GO_DATA_DIR}?" "n"; then
                rm -rf "${GO_DATA_DIR}"
            fi
        fi
    fi
}

fresh_install() {
    local mode="${OPT_MODE}"
    if [[ -z "${mode}" ]]; then
        echo ""
        echo "Выберите вариант systemd-юнита для torrserver-rs:"
        echo "  1) С возможностью обновления из Web UI (/opt/torrserver-rs/bin, права на запись в бинарник)"
        echo "  2) Без автообновления (/usr/local/bin, бинарник read-only для защиты системы)"
        while true; do
            local ch
            ch="$(read_input "Выберите режим [1-2] (по умолчанию 1): " "1")"
            case "${ch}" in
                1) mode="selfupdate"; break ;;
                2) mode="hardened"; break ;;
                *) log_warn "Введите 1 или 2." ;;
            esac
        done
    fi

    local default_port="${OPT_PORT:-${MIGRATE_PORT:-8090}}"
    local port="${default_port}"
    if [[ -z "${OPT_PORT}" ]]; then
        port="$(read_input "HTTP-порт сервера [${default_port}]: " "${default_port}")"
    fi
    if ! [[ "${port}" =~ ^[0-9]+$ ]] || [[ "${port}" -lt 1 || "${port}" -gt 65535 ]]; then
        die "Некорректный порт: ${port}"
    fi

    local bin_target
    if [[ "${mode}" == "selfupdate" ]]; then
        bin_target="${SELFUPDATE_BIN}"
    else
        bin_target="${HARDENED_BIN}"
    fi

    local dl_stage
    dl_stage="$(mktemp "/tmp/torrserver-rs.install.XXXXXX")"
    fetch_release_binary "${dl_stage}"

    ensure_service_user

    if [[ "${mode}" == "selfupdate" ]]; then
        mkdir -p "${SELFUPDATE_DIR}"
        mv -f "${dl_stage}" "${bin_target}"
        chmod 0755 "${bin_target}"
        chown -R "${SERVICE_USER}:${SERVICE_GROUP}" "/opt/torrserver-rs"
        ln -sf "${bin_target}" "${HARDENED_BIN}"
    else
        mkdir -p "$(dirname "${bin_target}")"
        mv -f "${dl_stage}" "${bin_target}"
        chmod 0755 "${bin_target}"
        chown root:root "${bin_target}"
    fi

    # Миграция данных из оригинального Go TorrServer, если была выбрана
    if [[ -n "${MIGRATE_STAGED_DIR}" && -d "${MIGRATE_STAGED_DIR}" ]]; then
        if [[ -f "${MIGRATE_STAGED_DIR}/config.db" ]]; then
            log_info "Импорт базы Go (bbolt -> redb) в ${DATA_DIR}..."
            "${bin_target}" -d "${DATA_DIR}" --import-db "${MIGRATE_STAGED_DIR}/config.db" --import-only
        fi
        if [[ -f "${MIGRATE_STAGED_DIR}/accs.db" ]]; then
            cp -f "${MIGRATE_STAGED_DIR}/accs.db" "${DATA_DIR}/accs.db"
            chmod 0600 "${DATA_DIR}/accs.db"
            log_info "Перенесён файл аккаунтов ${DATA_DIR}/accs.db"
        fi
        if [[ -f "${MIGRATE_STAGED_DIR}/settings.json" && ! -f "${DATA_DIR}/settings.json" ]]; then
            cp -f "${MIGRATE_STAGED_DIR}/settings.json" "${DATA_DIR}/settings.json"
        fi
        rm -rf "${MIGRATE_STAGED_DIR}"
        MIGRATE_STAGED_DIR=""
    elif [[ "${GO_FOUND}" -eq 1 && -f "${DATA_DIR}/config.db" && ! -f "${DATA_DIR}/config.redb" ]]; then
        mv -f "${DATA_DIR}/config.db" "${DATA_DIR}/config.db.bak"
        log_warn "Отказ от миграции: прежний ${DATA_DIR}/config.db переименован в config.db.bak, чтобы избежать автоимпорта при старте."
    fi

    local use_auth="${MIGRATE_HTTPAUTH}"
    if [[ -f "${DATA_DIR}/accs.db" && "${use_auth}" -eq 0 ]]; then
        if ask_yes_no "Найден файл ${DATA_DIR}/accs.db. Включить HTTP Basic Auth (-a)?" "y"; then
            use_auth=1
        fi
    elif [[ ! -f "${DATA_DIR}/accs.db" ]]; then
        if ask_yes_no "Включить HTTP Basic Auth (-a) и создать аккаунт прямо сейчас?" "n"; then
            local auth_user auth_pass
            auth_user="$(read_input "Логин [admin]: " "admin")"
            auth_pass="$(read_input "Пароль (мин. 4 символа): " "")"
            if [[ ${#auth_pass} -lt 4 ]]; then
                log_warn "Пароль короче 4 символов — авторизация не включена (можно настроить позже в Web UI -> Security)."
            else
                printf '{"%s":"%s"}\n' "${auth_user//\"/\\\"}" "${auth_pass//\"/\\\"}" > "${DATA_DIR}/accs.db"
                chmod 0600 "${DATA_DIR}/accs.db"
                use_auth=1
            fi
        fi
    fi

    chown -R "${SERVICE_USER}:${SERVICE_GROUP}" "${DATA_DIR}"
    [[ -f "${DATA_DIR}/accs.db" ]] && chmod 0600 "${DATA_DIR}/accs.db"

    write_systemd_unit "${mode}" "${bin_target}" "${DATA_DIR}" "${port}" "${use_auth}"
    systemctl daemon-reload
    systemctl enable --now "${SERVICE_NAME}.service"

    echo ""
    log_info "Установка torrserver-rs завершена успешно!"
    log_info "  Режим юнита:  ${mode} ($( [[ "${mode}" == "selfupdate" ]] && echo "обновление из Web UI включено" || echo "read-only бинарник" ))"
    log_info "  Юнит:         ${UNIT_PATH}"
    log_info "  Бинарник:     ${bin_target}"
    log_info "  База/данные:  ${DATA_DIR}"
    log_info "  Web UI:       http://<IP-сервера>:${port}"
    [[ "${use_auth}" -eq 1 ]] && log_info "  Авторизация:  включена (-a, ${DATA_DIR}/accs.db)"
    echo ""
    systemctl --no-pager --full status "${SERVICE_NAME}.service" | head -n 12 || true
}

main() {
    parse_args "$@"
    check_root_and_os
    detect_distro
    detect_arch
    ensure_dependencies

    detect_existing_rs
    if [[ "${RS_FOUND}" -eq 1 ]]; then
        handle_existing_rs
        exit 0
    fi

    detect_existing_go
    if [[ "${GO_FOUND}" -eq 1 ]]; then
        handle_existing_go
    fi

    fresh_install
}

main "$@"
