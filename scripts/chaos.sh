# Source before starting a disposable demo. Docker stays on the host.
chaos_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
export RELAY_DEMO_CHAOS=0
case ${CHAOS:-0} in
  0) ;;
  1|random|error|crash|delay|network|check)
    export RELAY_DEMO_CHAOS=1
    python3 "$chaos_dir/chaos.py" --validate ;;
  *) echo 'Use CHAOS=1, error, crash, delay or network.' >&2; exit 1 ;;
esac

start_chaos() {
  if [[ $RELAY_DEMO_CHAOS == 1 && $CHAOS != check ]]; then
    python3 "$chaos_dir/chaos.py" &
    chaos_pid=$!
  fi
}

stop_chaos() {
  if [[ -n ${chaos_pid:-} ]]; then
    kill "$chaos_pid" 2>/dev/null || true
    wait "$chaos_pid" || true
  fi
}
