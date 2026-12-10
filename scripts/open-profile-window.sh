#!/bin/sh
# Mở CÓ CỬA SỔ đúng hồ sơ Chrome mà Muse MCP dùng, để cài / bật extension (vd VPN) vào hồ sơ đó.
# Extension cài ở đây sẽ tự chạy cả khi Muse chạy headless (driver dùng --headless=new, không tắt extension).
# Dùng: sh scripts/open-profile-window.sh            → hồ sơ chính (.muse-profile, MCP)
#       sh scripts/open-profile-window.sh batch      → hồ sơ batch (.muse-profile-batch, shim 8788)
# Cửa sổ mở trên đúng cổng CDP của driver → muse-server GẮN VÀO cửa sổ này (dùng luôn VPN đang bật, vd Surfshark).
# Cứ để cửa sổ mở (thu nhỏ). Cmd+Q thì Muse tự mở lại headless — extension VPN KHÔNG tự kết nối ở headless (đo 2026-12-03).
cd "$(dirname "$0")/.."
P="$PWD/.muse-profile"; PORT=9333
[ "$1" = batch ] && { P="$PWD/.muse-profile-batch"; PORT=${MUSE_CDP_PORT:-9334}; }
echo "Tắt mọi muse-server + Chrome đang giữ $P …"
pkill -f "muse-server.mjs" 2>/dev/null
pkill -f -- "--user-data-dir=$P( |$)" 2>/dev/null
sleep 2
# Cờ khoá cookie PHẢI giống driver (mock keychain), không thì mất đăng nhập Meta
open -n -a "/Applications/Google Chrome.app" --args \
  --user-data-dir="$P" --remote-debugging-port=$PORT --use-mock-keychain --password-store=basic \
  --no-first-run --no-default-browser-check \
  "https://chromewebstore.google.com/" "https://muse.ai/"
echo "Đã mở. Cài extension VPN, đăng nhập, bật chọn nước (vd US), mở tab muse.ai thử gen video, rồi Cmd+Q."
