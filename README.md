# Qwen Realtime — голосовой плагин YaJarvis на Rust

Speech-to-speech через Qwen Audio Realtime: колонка слушает, модель отвечает голосом, а
микрофон, плеер, перебивания, журнал и инструменты Джарвиса остаются у ядра. Плагин
появляется в профиле ассистента в списке **«Голосовой режим»** рядом с GPT-Live и Gemini Live.

Это не замена `[../yajarvis-qwen](../yajarvis-qwen)` (Lua-текстовый провайдер), а отдельный
контракт: `kind: "rust"`, `api: 2`, `provides: ["realtime"]`. Ядро требует именно это —
валидатор в `jarvis/core/src/plugins/mod.rs:745` отклоняет realtime для Lua и для `api: 1`.

## Контракт (из исходников ядра 0.11.9)

| Направление | Что | Таймаут |
| --- | --- | --- |
| ядро → плагин | `realtime.open` `{id, instructions, voice, model, language, input_rate: 16000, tools}` → `{rate, model}` | 20 с |
| ядро → плагин | `realtime.feed` `{id, pcm}` — base64 PCM16 mono 16 кГц, каждые 20 мс | 3 с |
| ядро → плагин | `realtime.say` `{id, text}`, `realtime.interrupt` `{id}`, `realtime.close` `{id}` | 20 / 0.5 / 1 с |
| плагин → ядро | `host.realtime_event(id, kind, value, last)` — `audio`, `user`, `bot`, `speech_started`, `working` (±1), `error`, `closed` | 5 с |
| плагин → ядро | `host.realtime_tool(id, name, arguments)` → текст результата инструмента | 15 с (play_music 35 с) |

`realtime.feed` отвечает сразу: PCM кладётся в канал, а в Qwen уходит из отдельной задачи —
иначе 3-секундный лимит сбивает разговор.

## Сторона Qwen

- `wss://token-plan.maas.qwencloudapi.com/api-ws/v1/realtime?model=<модель>`, `Authorization: Bearer <ключ>`;
- вход PCM 16 кГц / выход PCM 24 кГц — совпадает с тем, что ждёт ядро (`rate: 24000`);
- `session.update` с `server_vad`, `tools` (вложенный OpenAI-формат), `voice`, `instructions`;
- вызов инструмента приходит в `response.function_call_arguments.done` → `host.realtime_tool` →
  `conversation.item.create` с `function_call_output` → обязательный `response.create`;
- перебивание: `input_audio_buffer.speech_started` → `realtime_event("speech_started")`, а остаток
  отменённого ответа гасится локальным флагом до следующего `response.created`.

Модели: `qwen-audio-3.0-realtime-plus`, `qwen-audio-3.0-realtime-flash`. Голоса: `longanqian`,
`longanlingxin`, `longanlingxi`, `longanxiaoxin`, `longanlufeng`. Каталог `realtime` в манифесте
обязан совпадать с настройкой `model` — ядро проверяет это при установке.

## Сборка

Локального Rust-тулчейна нет, сборка идёт в GitHub Actions (`.github/workflows/release.yml`):
`cargo check` под хост → `build.sh` с zig cc для `aarch64-unknown-linux-musl` и
`armv7-unknown-linux-musleabihf` → артефакты `dist/jarvis-plugin-arm64.zip`,
`dist/jarvis-plugin-armv7.zip`, `dist/SHA256SUMS`. Тег `v<версия>` дополнительно публикует Release.

SDK закреплён за `rev` ядра v0.11.9 (`165a92df2ffaa20f645eb7b536538e1f8d4e62a6`) — так сборка
воспроизводима. `Cargo.lock` не коммитится (его нечем сгенерировать локально), `build.sh` работает
без `--locked`.

## Установка

1. Прогнать workflow, скачать **оба** ZIP (или нужный).
2. Определить архитектуру колонки: панель → «Настройки» → диагностика/о системе. `arm64` — Станция 2,
   Миди, Maxi, Лайт 2; `armv7` — старые Станция 1 и Мини. Ядро сверяет поле `arch` с ELF-заголовком
   и откажет при несовпадении.
3. Панель → «Плагины» → установка из ZIP. Права: `realtime` (микрофон во время разговора) и
   `network` — ядро спросит согласие.
4. Включить, ввести API-ключ (тот же Token Plan, что у текстового плагина).
5. Профиль ассистента → вкладка **Модель** → «Голосовой режим» → **Qwen Realtime**. Модель, голос,
   язык, паузу VAD и инструкции можно выбрать прямо в профиле — для этого и нужен каталог `realtime`.

## Что проверено и что нет

- `python check.py` — 137 сверок манифеста с правилами ядра (каталог Realtime, select-коды,
  границы `silence`, ≤512 байт в default, совпадение констан Rust с манифестом). Прогоняется и в CI.
- **Код не компилировался локально** — тулчейна нет. Первая проверка — `cargo check --all-targets`
  в CI. Ожидаемые шероховатости: имена вариантов `Message::Text` в разных версиях tungstenite,
  сигнатура `builder_with_provider`, типы в `tokio-socks`.
- Поведение с живой колонкой и моделью не проверялось: доступность `qwen-audio-3.0-realtime-*`
  под конкретным ключом, реакция Qwen на поля `language`/`tools`, реальные тайминги VAD.

## Ограничения первой версии

- нет переподключения: оборвалось WS — ядро покажет ошибку и закончит разговор;
- нет расширений `realtime.feedback.v1` (`cut.v2`, `turn.v1`) — перебивание грубое, границы
  отменённого звука не размечаются;
- нет `realtime.preview`-ответа (образца голоса) и `tts.voices`;
- `network_allow` для Rust-плагинов ядром не исполняется (сокет открывает сам процесс), он нужен
  для корректного согласия в панели.
