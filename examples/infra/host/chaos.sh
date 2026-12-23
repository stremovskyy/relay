# Source before starting a disposable demo. Docker stays on the host.
infra_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
export RELAY_DEMO_CHAOS=0
case ${CHAOS:-0} in
  0) ;;
  1|random|error|crash|delay|network|check)
    export RELAY_DEMO_CHAOS=1 ;;
  *) echo 'Use CHAOS=1, error, crash, delay or network.' >&2; exit 1 ;;
esac

prepare_host() {
  demo_dir=$(mktemp -d)
  demo_host=$demo_dir/host
  GOWORK=off CGO_ENABLED=0 go -C "$infra_dir" build -mod=readonly -o "$demo_host" .
  if [[ $RELAY_DEMO_CHAOS == 1 ]]; then
    "$demo_host" validate-chaos
  fi
}

start_chaos() {
  if [[ $RELAY_DEMO_CHAOS == 1 && $CHAOS != check ]]; then
    "$demo_host" chaos &
    chaos_pid=$!
  fi
}

remove_host() {
  if [[ -n ${demo_dir:-} ]]; then
    rm -f "$demo_dir/host"
    rmdir "$demo_dir"
  fi
}

stop_chaos() {
  if [[ -n ${chaos_pid:-} ]]; then
    kill "$chaos_pid" 2>/dev/null || true
    wait "$chaos_pid" || true
  fi
}
