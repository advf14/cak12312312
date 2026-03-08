import requests
import json
import time
import random
import os
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Lock

API_KEY = "20E370Nma0qQGyGBwJE1eAd77Qa3B7QxdMMDzDgaFnsQgB3pZXlKaGJHY2lPaUpTVXpJMU5pSXNJbXRwWkNJNkluTnBaeTB5TURJeExUQTNMVEV6VkRFNE9qVXhPalE1V2lJc0luUjVjQ0k2SWtwWFZDSjkuZXlKaGRXUWlPaUpTYjJKc2IzaEpiblJsY201aGJDSXNJbWx6Y3lJNklrTnNiM1ZrUVhWMGFHVnVkR2xqWVhScGIyNVRaWEoyYVdObElpd2lZbUZ6WlVGd2FVdGxlU0k2SWpJd1JUTTNNRTV0WVRCeFVVZDVSMEozU2tVeFpVRmtOemRSWVROQ04xRjRaRTFOUkhwRVoyRkdibk5SWjBJemNDSXNJbTkzYm1WeVNXUWlPaUl4TXpFeE9URTVNVGN6SWl3aVpYaHdJam94TnpjeU9UTTBOalV4TENKcFlYUWlPakUzTnpJNU16RXdOVEVzSW01aVppSTZNVGMzTWprek1UQTFNWDAubTJFX1BwSXpvR3pWUm9XeVpNd0RTMGdIMmlfV0hTZ2RvdXQyMkxvQnhldXNoWktZRnJoOWFhUUY3M0s1eEdVLXdHWXltZl9tckt1YWh0QzNEX1Fnb2JnVzd6aFUzMXo3ZGZsX1AxaDdJa3FuVC1Wbk1CbVJtb1liUEJpc0s4UEl4TVlHSkxZVnlMR0pzdVhsRGlReDg0MmpQRzNHZjJ5TXJVTmx3NGxxaHFFeGlITW5sSUE0T3Z3X2lUMS1VY3diNnNxUmZWS3l2NGVvTkVzMDQ5MG9CSTF5OUs4NGN3UUwyX2d2V1k5WkdsQmJ1dHlxNUZaNm9WdUwtdFhRdWw4RkRPT3FEaktxWE5aZGJxcDJib3M3bzVPUWVObWVaSlVqbE9yeG8wTlZjZGN1RndxcUdleE1ya1lEMkExTDktaktMekltTzBLT3ZfNWEyQkRZaFdpTUhn"
UNIVERSE_ID = "8473808558"
DATASTORE = "DataStats"
BACKUP_FILE = "backup.json"
FAILED_FILE = "failed_keys.json"

MAX_WORKERS = 5          # số luồng chạy song song
MAX_RETRIES = 10         # số lần retry tối đa mỗi key
AUTOSAVE_EVERY = 50      # tự lưu mỗi N key
RATE_LIMIT_SLEEP = 2.0   # sleep khi bị rate limit (giây)
ERROR_SLEEP = 3.0        # sleep khi lỗi network (giây)

headers = {"x-api-key": API_KEY}

backup_data = {}
failed_keys = []
lock = Lock()
save_counter = [0]

# ===== LOAD OLD BACKUP =====
def load_backup():
    global backup_data, failed_keys

    if os.path.exists(BACKUP_FILE):
        try:
            with open(BACKUP_FILE, "r", encoding="utf-8") as f:
                backup_data = json.load(f)
            print(f"[✓] Loaded backup: {len(backup_data)} entries")
        except Exception as e:
            print(f"[!] Backup file corrupted: {e} — starting fresh")
            backup_data = {}
    else:
        print("[i] No backup found — starting fresh")

    if os.path.exists(FAILED_FILE):
        try:
            with open(FAILED_FILE, "r", encoding="utf-8") as f:
                failed_keys = json.load(f)
            print(f"[!] Found {len(failed_keys)} previously failed keys — will retry")
        except Exception:
            failed_keys = []

# ===== SAVE BACKUP (thread-safe) =====
def save_backup(force=False):
    with lock:
        save_counter[0] += 1
        if not force and save_counter[0] % AUTOSAVE_EVERY != 0:
            return
        try:
            tmp = BACKUP_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(backup_data, f, ensure_ascii=False, indent=2)
            os.replace(tmp, BACKUP_FILE)  # atomic write — không bị corrupt nếu crash
            print(f"[💾] Saved: {len(backup_data)} entries")
        except Exception as e:
            print(f"[!] Save failed: {e}")

def save_failed():
    with open(FAILED_FILE, "w", encoding="utf-8") as f:
        json.dump(failed_keys, f, ensure_ascii=False, indent=2)
    if failed_keys:
        print(f"[⚠] {len(failed_keys)} keys failed — saved to {FAILED_FILE}")

# ===== GET ALL KEYS =====
def get_keys():
    print("\n[→] Fetching key list...")
    url = f"https://apis.roblox.com/datastores/v1/universes/{UNIVERSE_ID}/standard-datastores/datastore/entries"
    params = {"datastoreName": DATASTORE, "limit": 100}
    keys = []

    while True:
        attempt = 0
        while True:
            try:
                r = requests.get(url, headers=headers, params=params, timeout=15)

                if r.status_code == 429:
                    wait = RATE_LIMIT_SLEEP * (1 + attempt * 0.5)
                    print(f"[⏳] Rate limited (keys page) — sleeping {wait:.1f}s")
                    time.sleep(wait)
                    attempt += 1
                    continue

                if r.status_code != 200:
                    print(f"[!] HTTP {r.status_code} — retry in {ERROR_SLEEP}s")
                    time.sleep(ERROR_SLEEP)
                    continue

                data = r.json()
                batch = [entry["key"] for entry in data.get("keys", [])]
                keys.extend(batch)
                print(f"[+] Page loaded — total keys: {len(keys)}")

                cursor = data.get("nextPageCursor")
                if cursor:
                    params["cursor"] = cursor
                else:
                    return keys

            except requests.exceptions.RequestException as e:
                wait = ERROR_SLEEP * (1 + attempt)
                print(f"[!] Network error (keys): {e} — retry in {wait:.1f}s")
                time.sleep(wait)
                attempt += 1

# ===== GET ONE PLAYER'S DATA =====
def get_player(key):
    url = f"https://apis.roblox.com/datastores/v1/universes/{UNIVERSE_ID}/standard-datastores/datastore/entries/entry"
    params = {"datastoreName": DATASTORE, "entryKey": key}

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            r = requests.get(url, headers=headers, params=params, timeout=15)

            # Rate limited → exponential backoff
            if r.status_code == 429:
                wait = RATE_LIMIT_SLEEP * (2 ** (attempt - 1)) + random.uniform(0, 1)
                wait = min(wait, 30)  # cap tối đa 30s
                print(f"[⏳] Rate limited: {key} — wait {wait:.1f}s (attempt {attempt})")
                time.sleep(wait)
                continue

            # Server error → retry
            if r.status_code >= 500:
                wait = ERROR_SLEEP * attempt + random.uniform(0, 1)
                print(f"[!] Server error {r.status_code}: {key} — retry {attempt}/{MAX_RETRIES}")
                time.sleep(wait)
                continue

            # Not found → skip (key bị xóa)
            if r.status_code == 404:
                print(f"[~] Key not found (deleted?): {key}")
                return True  # coi như thành công, bỏ qua

            if r.status_code != 200:
                print(f"[!] HTTP {r.status_code}: {key} — retry {attempt}/{MAX_RETRIES}")
                time.sleep(ERROR_SLEEP)
                continue

            data = r.json()

            # API trả về lỗi trong body
            if "error" in data:
                print(f"[!] API error for {key}: {data['error']} — retry {attempt}/{MAX_RETRIES}")
                time.sleep(ERROR_SLEEP * attempt)
                continue

            # Thành công
            with lock:
                backup_data[key] = data
            print(f"[✓] Backed up: {key}")
            save_backup()
            return True

        except requests.exceptions.Timeout:
            wait = ERROR_SLEEP * attempt + random.uniform(0, 1)
            print(f"[!] Timeout: {key} — retry {attempt}/{MAX_RETRIES} in {wait:.1f}s")
            time.sleep(wait)

        except requests.exceptions.RequestException as e:
            wait = ERROR_SLEEP * attempt + random.uniform(0, 1)
            print(f"[!] Network error: {key} ({e}) — retry {attempt}/{MAX_RETRIES} in {wait:.1f}s")
            time.sleep(wait)

    # Hết retry → đánh dấu failed
    print(f"[✗] FAILED after {MAX_RETRIES} retries: {key}")
    with lock:
        failed_keys.append(key)
    return False

# ===== BATCH BACKUP (multi-threaded) =====
def run_backup(keys_to_process):
    if not keys_to_process:
        print("[i] Nothing to backup.")
        return

    print(f"\n[→] Starting backup: {len(keys_to_process)} keys | {MAX_WORKERS} threads\n")
    done = 0
    total = len(keys_to_process)

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(get_player, key): key for key in keys_to_process}
        for future in as_completed(futures):
            done += 1
            if done % 10 == 0 or done == total:
                print(f"[📊] Progress: {done}/{total} ({done*100//total}%)")

# ===== MAIN =====
if __name__ == "__main__":
    load_backup()

    # Lấy toàn bộ keys
    all_keys = get_keys()
    print(f"\n[→] Total keys found: {len(all_keys)}")

    # Bỏ qua key đã backup, thêm lại key bị fail trước đó
    pending = [k for k in all_keys if k not in backup_data]
    retry_old_failed = [k for k in failed_keys if k not in backup_data]

    if retry_old_failed:
        print(f"[↩] Re-queuing {len(retry_old_failed)} previously failed keys")
        failed_keys.clear()
        pending = list(set(pending + retry_old_failed))

    print(f"[i] Already backed up: {len(all_keys) - len(pending)} | Remaining: {len(pending)}")

    # Chạy backup
    run_backup(pending)

    # Lưu lần cuối
    save_backup(force=True)
    save_failed()

    print(f"\n{'='*40}")
    print(f"[✅] Backup complete!")
    print(f"    Total backed up : {len(backup_data)}")
    print(f"    Failed keys      : {len(failed_keys)}")
    if failed_keys:
        print(f"    → Re-run script to retry failed keys automatically")
    print(f"{'='*40}\n")
