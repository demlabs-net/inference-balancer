# Inference Balancer — деплой и эксплуатация

Документ про наши стенды. Общее описание продукта — [README.md](README.md),
история — [CHANGELOG.md](CHANGELOG.md).

## Что где живёт

| Узел | Путь | Запуск | Особенности |
|---|---|---|---|
| **atlant** (`10.0.44.6:20129`) | `/opt/inference-balancer/` | systemd `inference-balancer.service` (user `inference`) | основной, `node_id: atlant`, `deploy.sh` |
| **zeus** (`10.0.44.10:20129`) | `/opt/zeus-balancer/` | docker `zeus-balancer` (`--network host`, env-file `/etc/zeus-balancer.env`) | образ `inference-balancer:local` из `zeus/Dockerfile`, `node_id: zeus` |
| **mira** (Mac Studio, `10.0.44.4:20129`) | `~/balancer/` | docker `mira-balancer` (`-p 20129:20129`, том `mira-balancer-state`) | ARM64-кросс-сборка, env-file `~/.config/inference-env.docker` (**docker-формат, без `export`**), `node_id: mira` |

Все три видят друг друга как пиры по AWG-адресам (`peers` — общий ростер из трёх
адресов, узел сам себя из него выбрасывает по имени из `/health.node`).

## Правило №1: не перезаписывать конфиг целиком

При первом деплое репозиторный `config.json` скопировали поверх прод-конфига и потеряли
`admin_password` — админка открылась без пароля. Так делать нельзя.

- В репозитории конфиг **не содержит** секретов: `admin_password` и `dashboard_token` —
  placeholder'ы `${ADMIN_PASSWORD}` / `${DASHBOARD_TOKEN}`, значения приходят из окружения.
- `deploy.sh` мержит runtime-секреты из живого файла (`deploy/merge_config.py`) и падает,
  если после рестарта `/api/admin/state` не отдаёт `401`.
- Сохранение из админки делает `atomic_write` (0600, владелец `inference`); деплой пишет
  `0640 root:inference` — оба варианта сервис читает.
- Перед ручными правками — бэкап: `cp config.json config.json.bak-$(date +%Y%m%d-%H%M%S)`.

## Секреты

- `/etc/inference-balancer.env` (`0640 root:inference`, systemd `EnvironmentFile=-…`):
  `ADMIN_PASSWORD=…`, `NATS_PASSWORD=…`, ключи движков (`INFERNIX_API_KEY`, …).
- В `config.json` — только placeholder'ы: `"api_key": "${INFERNIX_API_KEY}"`,
  `"password": "${NATS_PASSWORD}"`, `"admin_password": "${ADMIN_PASSWORD}"`.
  Неразвёрнутая переменная остаётся литералом — аутентификация громко ломается, а не
  отправляет пустой ключ.
- Админка показывает placeholder, а не `***`, чтобы сохранение настроек не записало
  раскрытый ключ обратно.
- Ротация ключа: обновить env-файл → перезапустить узел.

## Сборка и деплой

```bash
./deploy.sh                                  # atlant: тесты, бинарь, merge секретов, проверка, откат
BALANCER_HOST=root@other ./deploy.sh         # другой systemd-узел
```

`deploy.sh` идемпотентен: собирает и тестирует, заливает бинарь и `config.json`, мержит
runtime-секреты, ждёт окно без in-flight (до 30 с), перезапускает unit, проверяет
`/api/dashboard` = 200 и `/api/admin/state` = 401; при провале откатывает бинарь и конфиг.
На хосте держится flock, поэтому два параллельных деплоя не оставят узел без слушателя.

Docker-узлы (zeus, mira):

```bash
scp target/release/inference-balancer naeper@zeus.local:/tmp/inference-balancer.new
ssh naeper@zeus.local 'sudo install -m 755 /tmp/inference-balancer.new /opt/zeus-balancer/inference-balancer
  cd /opt/zeus-balancer && sudo docker build -q -t inference-balancer:local .
  sudo docker rm -f zeus-balancer
  sudo docker run -d --name zeus-balancer --network host --restart unless-stopped \
    --env-file /etc/zeus-balancer.env \
    -v /opt/zeus-balancer/config.json:/etc/inference-balancer/config.json:ro \
    -v /opt/zeus-balancer/state:/var/lib/inference-balancer \
    -v /run/systemd/resolve/stub-resolv.conf:/etc/resolv.conf:ro \
    inference-balancer:local'

# Docker snapshots the container's /etc/resolv.conf at creation; mount the host's
# systemd-resolved stub read-only so DNS changes (and the LAN demlabs zone) apply live.
# ARM64 для Mac Studio собирается кросс-компиляцией на zeus/локальном x86:
CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-linux-gnu-gcc \
  cargo build --release --target aarch64-unknown-linux-gnu
```

Проверка после рестарта:

```bash
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:20129/api/admin/state   # 401
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:20129/api/dashboard     # 200
curl -s http://127.0.0.1:20129/health | python3 -c 'import json,sys; d=json.load(sys.stdin); print(d["node"], d["ok"], [(b["name"], b["up"], b["busy"]) for b in d["backends"]])'
```

## Рестарт без обрыва стримов

`systemctl restart` не рвёт активные генерации: по SIGTERM балансер перестаёт принимать
новые запросы (`503 balancer_draining`), ждёт завершения тех, что уже в полёте
(`shutdown_drain_s`, по умолчанию 300 с), затем отдаёт управление axum graceful shutdown.
Рестарт может занять минуты — это нормально. Не ставить `shutdown_drain_s` больше
`TimeoutStopSec` (в юните 900 с) и не рестартовать через `kill -9`: SIGKILL обрывает
стримы, и агенты перезапускают целые ходы (`upstream connection lost`).

## Общий стор (NATS JetStream KV)

- Кластер из трёх `nats-server` v2.15.x: zeus/atlant — `/opt/nats/bin/nats-server` +
  unit `nats-server.service` (`/etc/nats/nats-server.conf`), mira — `~/bin/nats-server`,
  конфиг `~/.nats/nats-server.conf`, cron `@reboot` + keepalive.
  Клиент `:4222`, маршруты `:6222`, мониторинг `:8222`, meta-группа **size 3 / quorum 2**.
- Бакет `ib-config` (`history: 10`, `replicas: 3`). Пароли — `/etc/nats/{client,route}.pass`
  (`0600`), клиентское значение продублировано как `NATS_PASSWORD` в env-файлах балансеров.
- Проверка: `curl -s http://127.0.0.1:20129/api/admin/store` (после входа) — `connected`,
  `bucket`, `node_id`, число сущностей; в шапке админки бейдж `store: <node> · N nodes`.
- Одна нода может лечь — quorum 2 держит запись. Все три лежат — балансеры продолжают
  обслуживать трафик из снапшота, бейдж краснеет, после подъёма состояние догоняется.
- Пересоздать бакет после смены схемы: `nats kv del ib-config -f` (данные пропадут,
  бакет засеется из `config.json`).

## Токены и лимиты (эксплуатация)

1. `/admin` → **Users & tokens**: создать юзера, затем токен (allowlist моделей/узлов,
   `rpm`, `concurrency`, квоты). Секрет показывается **один раз**.
2. Переключатель `auth_mode` там же: `open` (по умолчанию, токены не обязательны) → `token`.
   Применяется на весь флот примерно за секунду, без рестартов.
3. Отказы видны в истории запросов (`ip`, `user`, hint токена) и в логе админки.

Квоты `daily/monthly` — глобальные: каждый узел раз в 5 с публикует абсолютный расход в
`usage.<node>.<token>.<window>`, проверка складывает ключи всех узлов. Перерасход
ограничен этими 5 секундами трафика.

**Лимиты лейнов по моделям** (`model_lanes`) — там же в **Users & tokens**:

- панель **Model lanes — defaults**: `default` для моделей без записи + строки
  `модель: лейнов`; это потолок на **каждого юзера** по каждой модели;
  поле **fleet totals** (`model_lanes_total`) — общий потолок на модель для всех
  юзеров вместе (счётчик `m:<модель>`), `total_default` — для моделей без записи;
- **edit** у юзера: его собственная карта (`модель: лейнов`, `0` = снять потолок);
- редактор токена: карта роли, ещё жёстче юзерской.
- Лейн = одновременный запрос; держится до конца тела ответа (стрим — до последнего
  байта). Сверх лимита запрос **паркуется в очередь** (как за слотом движка) и ждёт
  освобождения лейна в пределах общего `queue_timeout_s`; по таймауту — `504
  queue_timeout` с указанием капа. Анонимные вызовы (open-режим) получают флотские
  дефолты с учётом по TCP-адресу пира (XFF клиента не учитываем — за локальным прокси
  все анонимы делят один пул, это безопасная сторона). Счётчики **флотские**: лейн —
  CAS-инкремент ключа в бакете `<bucket>-lanes`, один кап на все балансеры; у каждого
  процесса heartbeat-инстанс, мёртвый процесс вычитается sweeper'ом за ~75 с; при
  недоступном NATS — политика `lane_store_policy`: `local` (дефолт) — локальный
  счётчик, кап держится по узлам (сумма может превысить общий, в админке баннер
  деградации); `closed` — парковать запросы с капом до возврата стора (строго).
  Отказ одной ноды NATS из трёх сюда не приводит — кворум 2/3.
  Освобождение публикуется в NATS (`ib.lanes.released`), поэтому ожидающие на всех
  балансерах просыпаются сразу, а не по таймеру. Пер-токенный `concurrency` — тот же
  флотский счётчик (subject `c:<token>`). Алиасы
  одной модели (метка бэкенда, `model_map`: `auto-big`, `qwen3.8-flash-next`, полное имя)
  делят один пул. Меняется на флоте без рестарта.

## Виджетный дашборд

- `/dashboard` — доски **свои у каждого балансера**: `board.<node>.<name>` и
  `board_default.<node>`. Имя `main` есть у всех (при апгрейде старые общие
  `dashboard.<name>` один раз копируются в неймспейс каждого узла), но правки на одном
  узле других не трогают. `GET /api/dashboards` отвечает `node` — по нему же и фильтрует.
- `★` назначает доску по умолчанию **для этого узла**; новый браузер (без `#` и без
  `localStorage`) открывает её.
- `#<имя>` в URL — прямая ссылка на доску.
- После апгрейда доски не трогаем: раскладки в сторе, фронтенд — в бинаре
  (статика отдаётся `no-cache` + ETag, браузер подхватывает новую версию сам).
- ⚠️ Вотчер стора подписан через `LastPerSubject`, а не `watch_all`
  (`DeliverPolicy::New`): последний не проигрывает текущее состояние, и запись, пришедшая
  между стартовым чтением бакета и созданием консьюмера, терялась до следующего изменения
  ключа — так пропала `board.zeus.main`. Запись досок к тому же сразу применяется локально,
  чтобы сохранение было видно следующему запросу, а не после круга через NATS.

## Диагностика

| Симптом | Что смотреть |
|---|---|
| `store: DISCONNECTED` в админке | `systemctl status nats-server` / `docker ps` на трёх узлах, `/var/lib/nats/jetstream`, пароль в env |
| `bucket creation failed: replicas > 1…` | однонодовый NATS: выставить `store.replicas: 1` (бинарь и сам откатится на 1 с предупреждением) |
| узел `down` у одного балансера и `up` у другого | путь между узлами (AWG), `peers` в конфиге стора; `/health.node` пиров |
| очередь виджета показывает узел дважды | устаревший бакет/бинарь без `node` в `/health` — обновить все узлы |
| после деплоя старый дашборд | браузер держит `dashboard.js`: ассеты идут `no-cache`+ETag, нужен обычный reload |
| `401 wrong password` при верном пароле | `admin_password` в конфиге не развернулся: проверить `ADMIN_PASSWORD` в env и рестарт |
| «unknown API token» у клиента | в логе балансера строка `rejected an unknown API token (ib_…)` — сравнить hint со списком токенов; в админке тот же отказ виден как `token_rejected` в audit |
| виджет Token usage пуст | `/api/token-usage?window=today` — если `store:false`, у узла нет стора; если `rows:[]` — расхода ещё не публиковали (раз в 5 с) |
| Routing без линий | линии рисуются только по живым запросам **этого** узла; при простое так и должно быть, у движков в карточке видно `0 prefill · 0 decode` |
| доска есть в `nats kv ls`, а `/api/dashboards` её не видит | узел на бинаре до 0.2.2 (`watch_all` терял запись на старте) — передеплоить; у нового бинаря `/api/dashboards` показывает `node` и только свои `board.<node>.*` |
| доска с одного балансера не видна на другом | так и задумано: с 0.2.2 доски per node (`board.<node>.<name>`), общих больше нет |

## Правила, которые лучше не нарушать

- Не деплоить две сессии одновременно на один узел (flock в `deploy.sh` спасает, но
  docker-узлы собираются вручную).
- Не `kill -9`, не `docker kill` — только graceful stop.
- Не хранить секреты в `config.json` — только placeholders.
- Не менять `listen`/`port` из админки в store-режиме: это единственное, что требует
  рестарта; правится в файле руками.
