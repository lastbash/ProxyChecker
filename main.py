from __future__ import annotations
import argparse, asyncio, sys, time
import aiohttp
from aiohttp_socks import ProxyConnector

TEST_URL = "https://httpbin.org/ip" 
SCHEMES = ("http", "socks5", "socks4")


def parse_line(line: str) -> str | None:
    line = line.strip()
    if not line or line.startswith("#"):
        return None
    return line


async def check_one(raw: str, timeout: float, sem: asyncio.Semaphore) -> tuple[str, float] | None:
    candidates = [raw] if "://" in raw else [f"{s}://{raw}" for s in SCHEMES]
    async with sem:
        for url in candidates:
            t0 = time.monotonic()
            connector = None
            try:
                if url.startswith("http"):
                    connector = aiohttp.TCPConnector(ssl=False)
                    kwargs = {"proxy": url}
                else:
                    connector = ProxyConnector.from_url(url)
                    kwargs = {}
                timeout_cfg = aiohttp.ClientTimeout(total=timeout)
                async with aiohttp.ClientSession(connector=connector, timeout=timeout_cfg) as s:
                    async with s.get(TEST_URL, **kwargs) as r:
                        if r.status != 200:
                            continue
                        try:
                            data = await r.json(content_type=None)
                        except Exception:
                            continue
                        if not (data.get("origin") or data.get("ip")):
                            continue
                        return url, time.monotonic() - t0
            except Exception:
                continue
            finally:
                if connector:
                    try:
                        await connector.close()
                    except Exception:
                        pass
    return None


async def run(proxies: list[str], concurrency: int, timeout: float) -> list[tuple[str, float]]:
    sem = asyncio.Semaphore(concurrency)
    tasks = [asyncio.create_task(check_one(p, timeout, sem)) for p in proxies]
    results, done, total = [], 0, len(tasks)
    for coro in asyncio.as_completed(tasks):
        res = await coro
        done += 1
        if res:
            results.append(res)
        print(f"\r[{done}/{total}] vivants: {len(results)}", end="", flush=True)
    print()
    return results


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("infile", help="fichier avec un proxy par ligne (ip:port)")
    ap.add_argument("-o", "--out", default="live.txt")
    ap.add_argument("-c", "--concurrency", type=int, default=300)
    ap.add_argument("-t", "--timeout", type=float, default=8.0)
    args = ap.parse_args()

    try:
        with open(args.infile, encoding="utf-8") as f:
            proxies = [p for p in (parse_line(l) for l in f) if p]
    except OSError as e:
        sys.exit(f"erreur lecture {args.infile}: {e}")

    if not proxies:
        sys.exit("aucun proxy dans le fichier")

    print(f"[i] {len(proxies)} proxies a tester, concurrence={args.concurrency}, timeout={args.timeout}s")
    t0 = time.monotonic()
    results = asyncio.run(run(proxies, args.concurrency, args.timeout))
    results.sort(key=lambda x: x[1])

    with open(args.out, "w", encoding="utf-8") as f:
        for url, lat in results:
            f.write(f"{url}  # {lat*1000:.0f}ms\n")

    dt = time.monotonic() - t0
    print(f"[+] {len(results)}/{len(proxies)} proxies valides en {dt:.1f}s -> {args.out}")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n[stop]")
