"""Проверка plugin.json против правил ядра YaJarvis (jarvis/core/src/plugins/{mod,realtime,access}.rs).

CI запускает это до сборки: манифест Realtime валидируется строго, и ошибку видно
только при установке на колонку. Запуск: python check.py
"""
import json
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent
manifest = json.loads((ROOT / "plugin.json").read_text(encoding="utf-8"))
rust = (ROOT / "src" / "main.rs").read_text(encoding="utf-8")
cargo = (ROOT / "Cargo.toml").read_text(encoding="utf-8")

RESERVED = ["", "live", "openai", "gemini", "grok", "eleven_realtime", "elevenlabs", "chatgpt", "classic"]
FIELD_KINDS = {"number", "bool", "select", "text"}
SETTING_KINDS = {"text", "textarea", "password", "bool", "select", "number", "range", "table", "repeater", "sequence"}

fails = []


def check(cond, label):
    print(("ok   " if cond else "FAIL ") + label)
    if not cond:
        fails.append(label)
    return cond


def valid_id(i):
    return bool(i) and len(i) <= 128 and re.fullmatch(r"[A-Za-z0-9._-]+", i) and i not in {
        "__proto__", "constructor", "prototype"}


def network_rule(rule):
    if re.fullmatch(r"[0-9a-fA-F:.]+/\d{1,3}", rule):
        return True
    if rule.startswith(("http://", "https://")):
        return re.fullmatch(r"https?://[A-Za-z0-9._-]+(:\d+)?", rule) is not None
    host = rule[2:] if rule.startswith("*.") else rule
    return re.fullmatch(r"[A-Za-z0-9._-]+(:\d+)?", host) is not None


# --- общие поля манифеста -------------------------------------------------
check(re.fullmatch(r"[a-z0-9-]{2,32}", manifest["id"]) is not None, "id: a-z 0-9 - и длина 2..32")
check(manifest["id"] not in RESERVED, "id не зарезервирован движками ядра")
check(manifest["kind"] == "rust", "realtime требует kind: rust")
check(manifest.get("api") == 2, "realtime требует api: 2")
check(re.fullmatch(r"[A-Za-z0-9._-]+", manifest["main"]) is not None, "main — имя бинарника без путей")
check(manifest.get("min_core", "") != "", "min_core указан")
check("realtime" in manifest.get("provides", []), "provides содержит realtime")
check("realtime" in manifest.get("permissions", []) and "network" in manifest["permissions"],
      "permissions: realtime + network")
check(all(re.fullmatch(r"[a-z][a-z0-9._-]*", p) for p in manifest["permissions"]), "permissions: имена корректны")
check(all(network_rule(r) for r in manifest.get("network_allow", [])), "network_allow: хост/origin/*.домен/CIDR")
check(len((ROOT / "plugin.json").read_bytes()) <= 256 * 1024, "plugin.json <= 256 КБ")

keys = [s["key"] for s in manifest["settings"]]
check(len(keys) == len(set(keys)), "ключи настроек уникальны")
for s in manifest["settings"]:
    check(s["type"] in SETTING_KINDS, f"{s['key']}: тип {s['type']} допустим")
    check(bool(s.get("label", "").strip()), f"{s['key']}: label заполнен")
by = {s["key"]: s for s in manifest["settings"]}


def codes(s):
    return s.get("option_ids") or s.get("options") or []


def choices(key, why):
    """Аналог Manifest::choices — select с валидными уникальными кодами и default."""
    s = by.get(key)
    if not check(s is not None, f"{why}: поле «{key}» объявлено"):
        return None
    ids, opts = codes(s), s.get("options", [])
    if not check(s["type"] == "select", f"{why}: «{key}» — select"):
        return None
    if not check(1 <= len(ids) <= 512 and len(ids) == len(opts), f"{why}: коды и подписи «{key}» совпадают"):
        return None
    if not check(all(valid_id(i) for i in ids) and len(set(ids)) == len(ids), f"{why}: коды «{key}» валидны и уникальны"):
        return None
    if not check(all(0 < len(o.encode()) <= 256 for o in opts) and len(set(opts)) == len(opts),
                 f"{why}: подписи «{key}» непустые, <=256 байт, уникальны"):
        return None
    if not check(s.get("default") in ids, f"{why}: default «{key}» есть в списке"):
        return None
    return s


# --- каталог Realtime ----------------------------------------------------
cat = manifest.get("realtime")
check(isinstance(cat, dict), "есть каталог realtime")
if isinstance(cat, dict):
    models = cat.get("models", [])
    check(1 <= len(models) <= 32, "models: 1..32")
    ids = [mm.get("id", "") for mm in models]
    check(all(valid_id(i) for i in ids) and len(set(ids)) == len(ids), "ids моделей валидны и уникальны")
    check(cat.get("default_model") in ids, "default_model есть в models")

    model_setting = cat.get("model_setting", "")
    field = choices(model_setting, "каталог") if model_setting else None
    if field is not None:
        check(field.get("default") == cat.get("default_model"), "модель по умолчанию совпадает с каталогом")
        check(set(codes(field)) == set(ids) and len(codes(field)) == len(ids),
              "каталог соответствует выбору модели")

    owned = {model_setting} | {mm.get("voices", "") for mm in models} | {mm.get("web_search", "") for mm in models}
    for mm in models:
        tag = f"модель {mm.get('id')}"
        check(bool(str(mm.get("name", "")).strip()) and len(mm.get("name", "")) <= 160, f"{tag}: name 1..160")
        check(len(mm.get("description", "")) <= 1024, f"{tag}: description <= 1024")
        fields = mm.get("fields", [])
        check(len(fields) <= 24 and len(set(fields)) == len(fields), f"{tag}: fields уникальны и <= 24")
        check(len(mm.get("requires", [])) <= 4, f"{tag}: requires <= 4")
        voices = mm.get("voices", "")
        if voices:
            check(voices != model_setting and valid_id(voices), f"{tag}: поле голосов корректно")
            choices(voices, tag)
        language = mm.get("language", "")
        if language:
            check(language in fields, f"{tag}: language входит в fields")
            s = choices(language, tag)
            if s is not None:
                check(not s.get("visible_if"), f"{tag}: поле языка без visible_if")
                check(all(i == "auto" or i == "inherit" or re.fullmatch(r"[a-z]{2}", i) for i in codes(s)),
                      f"{tag}: коды языка — auto/inherit/две буквы")
        search = mm.get("web_search", "")
        if search:
            check(by.get(search, {}).get("type") == "bool", f"{tag}: поиск — переключатель")
        for k in mm.get("requires", []):
            check(by.get(k, {}).get("type") == "text" and k not in owned, f"{tag}: {k} — текстовое поле подключения")
        for key in fields:
            s = by.get(key)
            if not check(s is not None, f"{tag}: поле «{key}» объявлено"):
                continue
            check(valid_id(key) and s["type"] in FIELD_KINDS, f"{tag}: «{key}» — number/bool/select/text")
            check(key != model_setting and key not in {mm.get("voices"), mm.get("web_search")},
                  f"{tag}: «{key}» не перекрывает голоса/поиск")
            check("default" in s, f"{tag}: у «{key}» есть default")
            if s["type"] == "select":
                check(1 <= len(s.get("options", [])) <= 128, f"{tag}: «{key}» options 1..128")
            lo, hi = s.get("min"), s.get("max")
            check(lo is None or hi is None or lo <= hi, f"{tag}: «{key}» min <= max")
            default = s.get("default")
            if s["type"] == "number":
                check(isinstance(default, int) and (lo is None or default >= lo) and (hi is None or default <= hi),
                      f"{tag}: default «{key}» — целое в границах")
            elif isinstance(default, str):
                check(len(default.encode()) <= 512, f"{tag}: default «{key}» <= 512 байт")
            for rule in s.get("visible_if", []) + s.get("required_if", []):
                check(rule.get("key") == model_setting or rule.get("key") in fields[:fields.index(key)],
                      f"{tag}: зависимость «{key}» объявлена позже")

    # поле подключения не может зависеть от ассистента
    for s in manifest["settings"]:
        if s["key"] in owned:
            continue
        for rule in s.get("visible_if", []) + s.get("required_if", []):
            check(rule.get("key") not in owned, f"{s['key']}: поле подключения не зависит от каталога")

# --- консистентность кода и манифеста ------------------------------------
def rust_const(name):
    found = re.search(rf"const {name}: &str = (.*?);", rust, re.S)
    if not found:
        return None
    parts = re.findall(r'"((?:[^"\\]|\\.)*)"', found.group(1), re.S)
    return re.sub(r"\\\n\s*", "", "".join(parts))


def rust_num(name):
    found = re.search(rf"const {name}: u\d+ = ([0-9_]+);", rust)
    return int(found.group(1).replace("_", "")) if found else None


if isinstance(cat, dict):
    pairs = [
        ("DEFAULT_WS", by.get("ws_url", {}).get("default"), "адрес Realtime"),
        ("DEFAULT_MODEL", cat.get("default_model"), "модель по умолчанию"),
        ("DEFAULT_VOICE", by.get("voice", {}).get("default"), "голос по умолчанию"),
        ("DEFAULT_INSTRUCTIONS", by.get("instructions", {}).get("default"), "инструкции"),
    ]
    for name, value, label in pairs:
        got = rust_const(name)
        check(got is not None and got == value, f"{name} в коде = {label} из манифеста")
    silence = rust_num("DEFAULT_SILENCE")
    check(silence is not None and silence == by.get("silence", {}).get("default"), "DEFAULT_SILENCE = default поля silence")
    check(rust_const("DEFAULT_MODEL") in ids, "DEFAULT_MODEL есть в каталоге")
    check(rust_const("DEFAULT_VOICE") in codes(by["voice"]), "DEFAULT_VOICE есть в списке голосов")

check(f'[[bin]]\nname = "{manifest["main"]}"' in cargo, "имя бинарника в Cargo.toml = main манифеста")
check(re.search(r'rev = "[0-9a-f]{40}"', cargo) is not None, "SDK закреплён за rev (воспроизводимая сборка)")
check("base64" not in rust, "нет неиспользуемого импорта base64")
check("process::serve_rpc" in rust, "используется serve_rpc (протокол 2)")
check('"rate": OUT_RATE' in rust or "OUT_RATE" in rust, "realtime.open отвечает частотой голоса")

print(f"\nпровалено: {len(fails)}")
sys.exit(1 if fails else 0)
