#!/usr/bin/env bash
# Bring an Ubuntu host (24.04, or 22.04 given a newer Python) from nothing to a
# capture that is proven to write, or an installed one to the version checked out
# at /opt/market-capture now. Run as root; safe to run again.
#
#   deploy/install.sh --tapes bybit-linear,binance-usdm --start
#
#   --tapes A,B            the tapes this host records, each a deploy/capture/<tape>.toml
#   --start                start them, or restart those that run anything older, and wait until rows land
#   --remote-base R:PATH   the rclone folder they are shipped to (default: the one this host ships to
#                          already, or storagebox:market-tape)
#   --no-remote            keep them on this host: nothing is packed or uploaded
#   --dry-run              print every step and take none
#
# No tape is enabled or restarted whose `market-tape preflight` FAILs, and the
# packing timer only once the remote passes its own. What /etc/market-capture
# already holds is never overwritten, and a unit someone edited is kept beside the
# one that replaces it. Exit 0 says all that was asked for is in
# place; 1 that something is left, which the last lines name; 2 a wrong call.
set -euo pipefail
shopt -s inherit_errexit

home=/opt/market-capture
conf=/etc/market-capture
state=/var/lib/market-capture
units=/etc/systemd/system
chrony=/etc/chrony/chrony.conf
repository=https://github.com/rob435/MarketCapture
python=$home/.venv/bin/python
user=market-capture

tapes=() start="" ships=yes remote_base="" dry=""
# What a person has to do before all of it is in place, and what one should know.
left=() notes=()

usage() {
    printf 'install.sh: %s\n' "$1" >&2
    exit 2
}

die() {
    printf 'install.sh: %s\n' "$1" >&2
    exit 1
}

step() { printf '\n== %s\n' "$1"; }

# Show a command that changes the host, and run it unless this is a dry run.
run() {
    printf '  '
    printf ' %q' "$@"
    printf '\n'
    [[ -n $dry ]] || "$@"
}

packages() {
    local name missing=()
    for name; do
        # shellcheck disable=SC2016  # dpkg's own field
        [[ $(dpkg-query -W -f='${db:Status-Status}' "$name" 2>/dev/null) == installed ]] || missing+=("$name")
    done
    ((${#missing[@]})) || return 0
    run apt-get update -q
    run env DEBIAN_FRONTEND=noninteractive apt-get install -yq "${missing[@]}"
}

unit_of() {
    case $1 in
        bybit-linear) echo market-capture-bybit.service ;;
        binance-usdm) echo market-capture-binance.service ;;
        *) echo "market-capture@$1.service" ;;
    esac
}

is_active() { systemctl is-active --quiet "$1" 2>/dev/null; }

# The first Python the recorder runs on, and that can make a venv.
pick_python() {
    local name
    for name in python3 python3.14 python3.13 python3.12 python3.11; do
        if "$name" -c 'import ensurepip, sys; sys.exit(sys.version_info < (3, 11))' 2>/dev/null; then
            command -v "$name"
            return
        fi
    done
    return 1
}

# drop_in UNIT SETTING...: what this host's tapes are to a unit, beside it and not in it.
drop_in() {
    local path=$units/$1.d/tapes.conf lines
    shift
    lines=$(printf '%s\n' "# Written by deploy/install.sh, and again by its next run." "[Service]" "$@")
    run install -d -m 0755 "${path%/*}"
    printf '   write %s\n' "$path"
    printf '%s\n' "$lines" | sed 's/^/      /'
    [[ -n $dry ]] || printf '%s\n' "$lines" >"$path"
}

# What a recorder started now would run: the code, the units and configs beside it, and its packages.
version() {
    {
        git -C "$home" rev-parse HEAD
        git -C "$home" diff HEAD
        cat "$home"/deploy/capture/*.toml
        "$python" -m pip freeze
    } | sha256sum | cut -d' ' -f1
}

# The verb as the recorder's own user, who has to read and write all it needs.
as_recorder() {
    run runuser -u "$user" -- env PYTHONDONTWRITEBYTECODE=1 "$python" -m market_tape "$@"
}

read_arguments() {
    while (($#)); do
        case $1 in
            --tapes) IFS=, read -ra tapes <<<"${2:-}" && shift ;;
            --remote-base) remote_base=${2:?it names an rclone folder} && shift ;;
            --no-remote) ships="" ;;
            --start) start=yes ;;
            --dry-run) dry=yes ;;
            *) usage "no such argument: $1" ;;
        esac
        shift
    done
    ((${#tapes[@]})) || usage "name the tapes this host records: --tapes bybit-linear,binance-usdm"
    if [[ -z $ships ]]; then remote_base=""; else remote_base=${remote_base:-$(shipped_to)}; fi
}

# The remote the host ships to already, as its pack unit and then the drop-ins over it name one:
# an archive is not split in two because a run did not say where it is.
shipped_to() {
    local pack=$units/market-tape-pack.service said
    said=$(
        cat "$pack" "$pack".d/*.conf 2>/dev/null |
            sed -nE 's/^Environment="?REMOTE_BASE=([^"]+)"?$/\1/p; s/^[^#]*--remote-base ([^ $\\]+).*/\1/p' | tail -n 1
    ) || true
    echo "${said:-storagebox:market-tape}"
}

check_host() {
    local wanted unit tape
    if [[ -z $dry ]]; then
        ((EUID == 0)) || die "run it as root"
        # shellcheck source=/dev/null
        [[ $(. /etc/os-release && echo "$ID $VERSION_ID") =~ ^ubuntu\ (22|24)\.04$ ]] || die "this is for Ubuntu 22.04 and 24.04"
    fi
    wanted=" $(for tape in "${tapes[@]}"; do unit_of "$tape"; done | tr '\n' ' ')"
    for unit in "$units"/multi-user.target.wants/market-capture*.service; do
        [[ -L $unit ]] || continue
        unit=${unit##*/}
        [[ $wanted == *" $unit "* ]] ||
            die "$unit is enabled and not among --tapes, so it would record and never ship: name its tape too, or systemctl disable --now $unit"
    done
}

# The units run what is at $home, so its own copy of this script does the work.
take_checkout() {
    [[ ! ${BASH_SOURCE[0]:-} -ef $home/deploy/install.sh ]] || return 0
    step "the code, at $home"
    packages git ca-certificates
    [[ -e $home ]] || run git clone "$repository" "$home"
    [[ -z $dry ]] || return 0
    [[ -x $home/deploy/install.sh ]] || die "$home is older than this script: git -C $home pull --ff-only, and run its own"
    exec "$home/deploy/install.sh" "$@"
}

install_packages() {
    local with
    step "packages"
    packages git ca-certificates python3-venv zstd chrony ${remote_base:+rclone openssh-client}
    step "the recorder's Python"
    if [[ ! -x $python ]]; then
        if ! with=$(pick_python); then
            [[ -n $dry ]] || die "no Python 3.11 or newer with venv here (Ubuntu 22.04's own is 3.10). Either
    add-apt-repository -y ppa:deadsnakes/ppa && apt-get install -y python3.12 python3.12-venv
and run this again, which takes it up, or use Ubuntu 24.04"
            with=python3
        fi
        run "$with" -m venv "$home/.venv"
    fi
    run "$python" -m pip install -q --disable-pip-version-check -e "${home}[fast]"
}

set_clock() {
    step "the clock"
    # The package's own file, as it was unpacked, is nobody's choice.
    if [[ -e $chrony ]] && ! cmp -s /usr/share/chrony/chrony.conf "$chrony"; then
        cmp -s "$home/deploy/chrony.conf" "$chrony" || notes+=("$chrony is this host's own and was kept; deploy/chrony.conf says what a capture's should hold")
        return
    fi
    run install -m 0644 "$home/deploy/chrony.conf" "$chrony"
    run systemctl restart chrony
    # A minute at most; the preflight says whether it came to anything.
    run chronyc waitsync 30 0 0 2 | grep -v '^try:' || true
}

write_settings() {
    local tape
    step "user, settings and roots"
    id -u "$user" >/dev/null 2>&1 || run useradd --system --user-group --no-create-home --shell /usr/sbin/nologin "$user"
    run install -d -m 0750 "$conf"
    [[ -e $conf/metrics.env ]] || run install -m 0600 "$home/deploy/metrics.env.example" "$conf/metrics.env"
    if [[ -n $remote_base ]]; then
        [[ -e $conf/rclone.conf ]] || run install -m 0600 "$home/deploy/rclone.conf.example" "$conf/rclone.conf"
        [[ -e $conf/storagebox_ed25519 ]] || run ssh-keygen -q -t ed25519 -N '' -C market-capture -f "$conf/storagebox_ed25519"
    fi
    for tape in "${tapes[@]}"; do run install -d -o "$user" -g "$user" -m 0750 "$state/$tape"; done
}

# The disk may have enough for each of the tapes alone and not for all of them.
check_disk() {
    local held said
    [[ -z $dry ]] || return 0
    held=$(du -sb "$state" 2>/dev/null | cut -f1) || true
    said=$(
        "$python" - "$state" "${held:-0}" "${tapes[@]}" <<'EOF'
import shutil, sys
from pathlib import Path
from market_tape.config import load_config
root, held, *tapes = sys.argv[1:]
caps = [load_config(Path(f"deploy/capture/{tape}.toml")).storage for tape in tapes]
room, wanted = (shutil.disk_usage(root).free + int(held)) / 1024**3, sum(cap.max_disk_gb for cap in caps)
wanted += max(cap.min_free_disk_gb for cap in caps)
if room < wanted:
    print(f"the tapes' max_disk_gb and the free floor come to {wanted:g} GB and the disk has {room:.0f}: once it is full the oldest hours go, shipped or not")
EOF
    )
    [[ -z $said ]] || notes+=("$said")
}

# A unit here that no version of this repository ever shipped is someone's own work: kept, and said.
keep_edited() {
    local unit name
    for unit in "$home"/deploy/systemd/*; do
        name=${unit##*/}
        if [[ ! -e $units/$name ]] || cmp -s "$unit" "$units/$name"; then continue; fi
        if git -C "$home" rev-list --objects HEAD -- "deploy/systemd/$name" | grep "^$(git hash-object "$units/$name") " >/dev/null; then continue; fi
        run cp -p --backup=numbered "$units/$name" "$units/$name.edited"
        notes+=("$name was edited on this host and is this version's again: what was there is in $units/$name.edited; put what you changed into a drop-in, systemctl edit $name, which no install touches")
    done
}

install_units() {
    local tape held shipped="" sampled="" roots=""
    step "units"
    keep_edited
    run install -m 0644 "$home"/deploy/systemd/*.service "$home"/deploy/systemd/*.timer "$units/"
    for tape in "${tapes[@]}"; do
        shipped+=" --tape $tape=$state/$tape"
        sampled+=" --status ${tape%%-*}=$state/$tape/status.json"
        roots+=" -$state/$tape"
    done
    # A tape no longer recorded may hold hours that have not shipped.
    for held in "$state"/*/manifest.jsonl; do
        tape=$(basename "${held%/*}")
        [[ -e $held && " ${tapes[*]} " != *" $tape "* ]] || continue
        shipped+=" --tape $tape=$state/$tape"
        roots+=" -$state/$tape"
    done
    drop_in market-tape-metrics.service "Environment=\"RECORDERS=${sampled# }\""
    [[ -z $remote_base ]] ||
        drop_in market-tape-pack.service "Environment=\"TAPES=${shipped# }\"" "Environment=\"REMOTE_BASE=$remote_base\"" "ReadWritePaths=${roots# }"
    run systemctl daemon-reload
}

ship() {
    if [[ -z $remote_base ]]; then
        [[ ! -L $units/timers.target.wants/market-tape-pack.timer ]] || run systemctl disable --now market-tape-pack.timer
        notes+=("nothing is shipped: a tape keeps what its max_disk_gb holds, and loses its oldest hour to the newest")
        return
    fi
    step "the remote, $remote_base"
    if run env RCLONE_CONFIG="$conf/rclone.conf" "$python" -m market_tape preflight --remote "$remote_base"; then
        run systemctl enable --now market-tape-pack.timer
        return
    fi
    if cmp -s "$home/deploy/rclone.conf.example" "$conf/rclone.conf"; then
        left+=("put the store's host and user into $conf/rclone.conf, which is still the example")
    fi
    left+=("let the store take this host's key, if it is an SFTP one: $(cat "$conf/storagebox_ed25519.pub")")
    left+=("then run this again: until the remote passes, nothing is shipped and the disk fills to max_disk_gb")
}

main() {
    local tape unit now="" line files=$home passed=() stale=() behind=()
    read_arguments "$@"
    check_host
    take_checkout "$@"
    [[ -e $files ]] || files=$(dirname "${BASH_SOURCE[0]}")/.. # a dry run on a host with nothing yet
    for tape in "${tapes[@]}"; do
        [[ -f $files/deploy/capture/$tape.toml ]] || usage "no such tape: there is no deploy/capture/$tape.toml"
    done
    cd "$files"
    install_packages
    set_clock
    write_settings
    check_disk

    for tape in "${tapes[@]}"; do
        step "can $tape be recorded here?"
        if as_recorder preflight --config "$home/deploy/capture/$tape.toml" --root "$state/$tape"; then
            passed+=("$tape")
        elif is_active "$(unit_of "$tape")"; then
            left+=("$tape goes on as it was started, and not on this version: mend its FAIL lines above and run this again")
        else
            left+=("$tape is not recorded: mend its FAIL lines above and run this again")
        fi
    done
    install_units
    for tape in "${passed[@]}"; do run systemctl enable "$(unit_of "$tape")"; done
    run systemctl enable ${start:+--now} market-tape-metrics.timer

    [[ -n $dry ]] || now=$(version)
    for tape in "${passed[@]}"; do
        unit=$(unit_of "$tape")
        ! is_active "$unit" || [[ $(cat "$state/started/$tape" 2>/dev/null) != "$now" ]] || continue
        stale+=("$tape") behind+=("$unit")
    done
    if [[ -n $start ]] && ((${#stale[@]})); then
        step "start"
        # Together: each says it is up once its venue's tables have answered, or would not.
        run systemctl restart "${behind[@]}" || true # the proof below says more of one that fails
        run install -d -m 0755 "$state/started"
        for tape in "${stale[@]}"; do [[ -n $dry ]] || printf '%s\n' "$now" >"$state/started/$tape"; done
    fi
    for tape in ${start:+"${passed[@]}"}; do
        step "does $tape land rows?"
        as_recorder preflight --config "$home/deploy/capture/$tape.toml" --root "$state/$tape" --running ||
            left+=("$tape does not land rows: journalctl -u $(unit_of "$tape")")
    done
    ship

    step "$([[ -n $dry ]] && echo "a dry run: nothing was done" || echo "done")"
    [[ -n $start ]] || ((${#stale[@]} == 0)) || notes+=("${stale[*]}: not started on this version; --start does that and proves it")
    for line in "${notes[@]}"; do printf 'note: %s\n' "$line"; done
    for line in "${left[@]}"; do printf 'left for you: %s\n' "$line"; done
    [[ -n $dry ]] || ((${#left[@]} == 0))
}

main "$@"
exit
