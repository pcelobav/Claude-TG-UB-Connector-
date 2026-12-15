#!/usr/bin/env sh
# Tests of the Hikka module (hikka/tgmcp.py) against a fake Hikka (hk/loader.py, hk/utils.py) and a fake
# Telegram client (t.py). Uses upstream Telethon, which is newer than the fork some Hikka builds ship: the module
# is written to work with both.
set -e
cd "$(dirname "$0")"
if [ ! -x .venv/bin/python ]; then
  python3 -m venv .venv
  .venv/bin/pip install -q "telethon==1.46.*" "aiohttp>=3.9" pyflakes
fi
cp ../../hikka/tgmcp.py hk/modules/tgmcp.py
.venv/bin/pyflakes ../../hikka/tgmcp.py
for t in t t2 t3 t4 t5 t6 t7 t8; do
  .venv/bin/python "$t.py" > /dev/null || { echo "FAILED: $t.py (run .venv/bin/python test/hikka/$t.py to see why)"; exit 1; }
  echo "ok  $t.py"
done
