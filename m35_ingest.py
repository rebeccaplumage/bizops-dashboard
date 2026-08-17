import json, sys, argparse, urllib.request, urllib.error, os

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--input",      required=True,  help="news_dedup.json 路径")
    p.add_argument("--date-info",  required=True,  help="date_info.json 路径")
    p.add_argument("--app-url",    required=True,  help="Render 应用 URL，如 https://bizops-dashboard.onrender.com")
    p.add_argument("--secret",     default="",     help="INGEST_SECRET 环境变量的值（可选）")
    a = p.parse_args()

    with open(a.input,     encoding="utf-8") as f: data     = json.load(f)
    with open(a.date_info, encoding="utf-8") as f: date_info = json.load(f)

    batch_date = date_info.get("exec_date", "")
    payload = json.dumps({"batch_date": batch_date, "data": data}).encode("utf-8")

    url = a.app_url.rstrip("/") + "/api/ingest"
    req = urllib.request.Request(
        url,
        data    = payload,
        method  = "POST",
        headers = {
            "Content-Type":    "application/json",
            "X-Ingest-Secret": a.secret,
        },
    )

    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            result = json.loads(resp.read().decode("utf-8"))
        print(f"[M3.5] 入库完成 | 批次:{batch_date} | "
              f"写入:{result['inserted']} 跳过:{result['skipped']} | "
              f"查看: {a.app_url}")
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", errors="replace")
        print(f"[M3.5] 入库失败 | HTTP {e.code} | {body}", file=sys.stderr)
        sys.exit(1)
    except Exception as e:
        print(f"[M3.5] 入库失败 | {e}", file=sys.stderr)
        sys.exit(1)

if __name__ == "__main__":
    main()
