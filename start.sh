#!/bin/bash
cd -- "$(dirname -- "$0")" || exit 1
if [[ -f app/main.py && -f app/bot.py ]]; then
    cd app || exit 1
fi

# Keep the payment webhook and Telegram polling in the same lifecycle.
uvicorn main:app --host 0.0.0.0 --port 8000 &
server_pid=$!
bot_pid=

cleanup() {
    trap - EXIT INT TERM
    if [[ -n "$bot_pid" ]]; then
        kill "$bot_pid" 2>/dev/null || true
    fi
    kill "$server_pid" 2>/dev/null || true
    wait
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

echo "Ожидание запуска FastAPI сервера..."
server_ready=false
for ((attempt = 0; attempt < 30; attempt++)); do
    if ! kill -0 "$server_pid" 2>/dev/null; then
        echo "FastAPI завершился во время запуска." >&2
        exit 1
    fi
    if python -c 'from urllib.request import urlopen; urlopen("http://127.0.0.1:8000/healthz", timeout=1).close()' 2>/dev/null; then
        server_ready=true
        break
    fi
    sleep 1
done

if [[ "$server_ready" != true ]]; then
    echo "FastAPI не подтвердил готовность за время ожидания." >&2
    exit 1
fi

echo "Запуск Telegram бота..."
python bot.py &
bot_pid=$!
wait -n "$server_pid" "$bot_pid"
exit_code=$?
if [[ "$exit_code" == 0 ]]; then
    exit_code=1
fi
exit "$exit_code"
