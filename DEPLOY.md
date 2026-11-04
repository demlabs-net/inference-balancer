# Inference Balancer — деплой (atlant)

Прод: `/opt/inference-balancer/inference-balancer`, конфиг `/opt/inference-balancer/config.json`,
systemd `inference-balancer.service` (user `inference`), слушает `:20129`. Unit лежит в репозитории:
`strata-balancer/inference-balancer.service`; он обязан содержать
`EnvironmentFile=-/etc/inference-balancer.env`.

## Правило №1: не перезаписывать конфиг целиком

При первом деплое я скопировал репозиторный `config.json` поверх прод-конфига и потерял
`admin_password` — админка открылась без пароля. Так делать нельзя.

- В репозитории конфиг **не содержит** пароль/токен/ключи.
- `admin_password`, `dashboard_token`, `queue_timeout_s`, `shutdown_drain_s` — runtime-поля: при деплое их
  надо **мержить** из текущего файла, а не заменять.
- при сохранении из админки `atomic_write` создаёт файл как `0600` владельца `inference`; деплой-скрипт
  пишет `0640 root:inference`. Оба варианта читаются сервисом; это нормально.
- `api_key` нод — только placeholder `${ENV_NAME}`; значения лежат в
  `/etc/inference-balancer.env` (0640 root:inference), systemd подхватывает его через
  `EnvironmentFile=-/etc/inference-balancer.env`.
- Перед изменениями — бэкап: `cp config.json config.json.bak-$(date +%Y%m%d-%H%M%S)`.

Пример безопасного мержа (запускать на atlant, `new` — новый конфиг):

```python
import json, os, time, grp
cur = json.load(open("/opt/inference-balancer/config.json"))
new = json.load(open("/tmp/config.new.json"))
for key in ("admin_password", "dashboard_token"):
    if cur.get(key) and not new.get(key):
        new[key] = cur[key]
if "queue_timeout_s" not in new and "queue_timeout_s" in cur:
    new["queue_timeout_s"] = cur["queue_timeout_s"]
backup = f"/opt/inference-balancer/config.json.bak-{time.strftime('%Y%m%d-%H%M%S')}"
os.replace("/opt/inference-balancer/config.json", backup)
tmp = "/opt/inference-balancer/config.json.tmp"
with open(tmp, "w") as fh:
    json.dump(new, fh, indent=2)
os.chmod(tmp, 0o640)
os.chown(tmp, 0, grp.getgrnam("inference").gr_gid)
os.replace(tmp, "/opt/inference-balancer/config.json")
```

## Деплой бинаря

Предпочтительно — `./deploy.sh` (идемпотентный): собирает и тестирует, заливает бинарь и
`config.json`, мержит runtime-секреты через `deploy/merge_config.py`, перезапускает unit,
проверяет `/api/dashboard` и при ошибке откатывает бинарь/конфиг. Хост задаётся
`BALANCER_HOST` (по умолчанию `root@atlant-llm0`).

Ручной вариант:

```bash
cargo test --release
cargo build --release
scp target/release/inference-balancer root@atlant-llm0:/tmp/
ssh root@atlant-llm0 '
  install -m 755 /tmp/inference-balancer /opt/inference-balancer/inference-balancer.new
  mv /opt/inference-balancer/inference-balancer.new /opt/inference-balancer/inference-balancer
  systemctl restart inference-balancer
'
```

Проверка после рестарта:

```bash
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:20129/api/admin/state   # 401, если пароль задан
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:20129/api/dashboard     # 200
# вход с паролем из config.json + /api/admin/state → backends[*].enabled/up
```

## Рестарт без обрыва стримов

`systemctl restart` НЕ рвёт активные генерации: по SIGTERM балансер перестаёт принимать новые
запросы (`503 balancer_draining`), ждёт завершения тех, что уже в полёте (`shutdown_drain_s`,
по умолчанию 300 с), затем передаёт управление axum graceful shutdown. Поэтому рестарт может
занять минуты: это нормально, уже принятые стримы дообслуживаются. Не ставьте
`shutdown_drain_s` больше `TimeoutStopSec` (в юните 900 с) и не рестартуйте через
`kill -9`: SIGKILL обрывает стримы, и агенты перезапускают целые ходы
(`upstream connection lost`).

До 04.11.2026 стоял жёсткий выход через 25 с — каждый рестарт резал все длинные ходы роя
(наблюдалось 15 stream drop'ов за день, все совпали по секунде с рестартами балансера).

Если `admin_password` пуст, `/api/admin/state` отвечает 200 — это открытая админка, и процесс
пишет в лог `WARNING: /admin has no password`. Не оставлять так в проде: `deploy.sh` теперь
считает деплой неуспешным, если admin без авторизации не отдаёт `401`.

## Секреты

- `/etc/inference-balancer.env`:
  `INFERNIX_API_KEY=<ключ>`; права `0640 root:inference`.
- В `config.json` у zeus: `"api_key": "${INFERNIX_API_KEY}"`. Админка показывает placeholder,
  а не `***`, чтобы сохранение настроек не записало раскрытый ключ обратно в файл.
- При ротации ключа: обновить env-файл и перезапустить балансер.
- Локальный `config.json` в репозитории не содержит ключей и пароля.
