#!/usr/bin/env python3
"""Filter large XMLTV feeds down to the handful of channels a Tablo receives.

Configured by JSON (default /data/channels.json):

  {
    "sources": [
      "https://epgshare01.online/epgshare01/epg_ripper_US_LOCALS1.xml.gz",
      "https://vcicio.github.io/US-EPG/states/MN.xml.gz"
    ],
    "channels": {
      "WCCO-DT.us_locals1": {"id": "4.1", "name": "4.1 WCCO"}
    }
  }

"sources" is tried in order and the results are merged; the round stops as soon
as every mapped channel has listings. A single "source" string is also accepted
(older configs). Feeds may be gzip or plain XML — the first bytes are sniffed.

Why more than one source: a public feed can be republished truncated (the gz is
valid, the XML inside stops mid-element) and then misses whole channel ranges —
epgshare01's US_LOCALS1 shipped 6 MB of a 57 MB file on 2026-11-29 11:39 and
every Minneapolis station vanished. A truncated feed still contributes what was
parsed before the break, and a fallback feed covers the rest, so the guide never
sits stale for a whole cycle because of one publisher.

The output is replaced only when every mapped channel has listings, so a bad
download never throws away a good guide; failures retry after EPG_RETRY seconds
instead of waiting out the full EPG_INTERVAL.

"id" is what the guide publishes as the channel id. Clients match it against
the playlist tvg-id first and fall back to a display-name, so either form
works; this deployment uses station call signs because Dispatcharr's EPG
channel mapping was built on them. "name" becomes the first display-name and
is the safest thing to match on.
"""
import gzip
import json
import os
import sys
import time
import urllib.request
import xml.etree.ElementTree as ET

CONFIG = os.environ.get("EPG_CONFIG", "/data/channels.json")
OUT = os.environ.get("EPG_OUT", "/data/guide.xml")
INTERVAL = int(os.environ.get("EPG_INTERVAL", "21600"))
RETRY = int(os.environ.get("EPG_RETRY", "1800"))
UA = os.environ.get("EPG_UA", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                                  "(KHTML, like Gecko) Chrome/126.0 Safari/537.36")

FIELDS = {"title": "title", "sub-title": "sub", "desc": "desc",
          "category": "cat", "episode-num": "episode"}


def log(msg):
    sys.stderr.write("%s\n" % msg)
    sys.stderr.flush()


def esc(text):
    return (text or "").replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def load_config():
    with open(CONFIG, encoding="utf-8") as f:
        cfg = json.load(f)
    sources = cfg.get("sources") or ([cfg["source"]] if cfg.get("source") else [])
    if not sources:
        raise RuntimeError("no sources configured in %s" % CONFIG)
    mapping = {}
    for site_id, meta in cfg["channels"].items():
        mapping[site_id] = {"id": str(meta["id"]), "name": meta.get("name") or str(meta["id"])}
    return sources, mapping


class _Prefixed(object):
    """Replays the bytes already sniffed off an HTTP response, then delegates."""

    def __init__(self, prefix, raw):
        self._prefix = prefix
        self._raw = raw

    def read(self, n=-1):
        if self._prefix:
            head, self._prefix = self._prefix, b""
            return head
        return self._raw.read(n)

    def close(self):
        try:
            self._raw.close()
        except Exception:  # noqa: BLE001
            pass


def fetch_stream(url):
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    resp = urllib.request.urlopen(req, timeout=600)
    probe = resp.read(2)
    raw = _Prefixed(probe, resp)
    if probe == b"\x1f\x8b":
        return gzip.GzipFile(fileobj=raw)
    return raw


def parse(stream, mapping):
    """Streaming parse; keeps only mapped channels so memory stays flat.

    Returns (names, progs, truncated). truncated is True when the feed breaks or
    ends mid-XML: everything emitted before the break is still returned, so a
    truncated feed is useful instead of worthless.
    """
    names, progs = {}, []
    cur = curch = None
    truncated = False
    try:
        for event, elem in ET.iterparse(stream, events=("start", "end")):
            tag = elem.tag.split("}")[-1]
            if event == "start":
                if tag == "programme":
                    cid = elem.get("channel")
                    cur = ({"channel": mapping[cid]["id"], "start": elem.get("start"),
                            "stop": elem.get("stop"), "title": "", "sub": "",
                            "desc": "", "cat": "", "episode": ""} if cid in mapping else None)
                elif tag == "channel":
                    cid = elem.get("id")
                    curch = {"id": mapping[cid]["id"], "names": []} if cid in mapping else None
                continue
            if tag == "programme":
                if cur and cur["start"] and cur["stop"]:
                    progs.append(cur)
                cur = None
            elif tag == "channel":
                if curch:
                    names[curch["id"]] = curch["names"]
                curch = None
            elif cur is not None and tag in FIELDS:
                cur[FIELDS[tag]] = (elem.text or "").strip()
            elif curch is not None and tag == "display-name":
                if elem.text:
                    curch["names"].append(elem.text.strip())
            elem.clear()
    except Exception as exc:  # noqa: BLE001 - ParseError, EOFError, zlib.error, IncompleteRead
        truncated = True
        log("  feed ended early after %d programmes: %s" % (len(progs), exc))
    return names, progs, truncated


def write_guide(progs, names, mapping):
    tmp = OUT + ".tmp"
    os.makedirs(os.path.dirname(OUT) or ".", exist_ok=True)
    with open(tmp, "w", encoding="utf-8") as f:
        f.write('<?xml version="1.0" encoding="UTF-8"?>\n')
        f.write('<tv generator-info-name="tablo-legacy-m3u">\n')
        for tvg in sorted({m["id"] for m in mapping.values()}):
            label = next(m["name"] for m in mapping.values() if m["id"] == tvg)
            f.write('  <channel id="%s">\n' % tvg)
            f.write("    <display-name>%s</display-name>\n" % esc(label))
            for dn in names.get(tvg, [])[:3]:
                f.write("    <display-name>%s</display-name>\n" % esc(dn))
            f.write("  </channel>\n")
        for p in progs:
            f.write('  <programme start="%s" stop="%s" channel="%s">\n'
                    % (p["start"], p["stop"], p["channel"]))
            f.write("    <title>%s</title>\n" % esc(p["title"] or "Unknown"))
            if p["sub"]:
                f.write("    <sub-title>%s</sub-title>\n" % esc(p["sub"]))
            if p["desc"]:
                f.write("    <desc>%s</desc>\n" % esc(p["desc"]))
            if p["cat"]:
                f.write("    <category>%s</category>\n" % esc(p["cat"]))
            if p["episode"]:
                f.write('    <episode-num system="onscreen">%s</episode-num>\n' % esc(p["episode"]))
            f.write("  </programme>\n")
        f.write("</tv>\n")
    os.replace(tmp, OUT)


def build():
    sources, mapping = load_config()
    wanted = sorted({m["id"] for m in mapping.values()})
    progs, seen, names = [], set(), {}
    got = {}
    for url in sources:
        try:
            stream = fetch_stream(url)
            try:
                names_i, progs_i, truncated = parse(stream, mapping)
            finally:
                stream.close()
        except Exception as exc:  # noqa: BLE001 - network/HTTP/gzip failure for this source
            log("source %s: FAILED %s" % (url, exc))
            continue
        added = 0
        for p in progs_i:
            key = (p["channel"], p["start"])
            if key in seen:
                continue
            seen.add(key)
            progs.append(p)
            got[p["channel"]] = got.get(p["channel"], 0) + 1
            added += 1
        for tvg, dns in names_i.items():
            names.setdefault(tvg, dns)
        log("source %s: %d programmes, %d new (%s); have %s"
            % (url, len(progs_i), added, "truncated" if truncated else "complete",
               ", ".join("%s=%d" % (c, got.get(c, 0)) for c in wanted)))
        if all(got.get(c) for c in wanted):
            break
    missing = [c for c in wanted if not got.get(c)]
    if missing:
        raise RuntimeError("no listings for %s after %d source(s)" % (", ".join(missing), len(sources)))
    thin = [c for c in wanted if got[c] < 12]
    if thin:
        log("warning: thin coverage (<12 programmes): %s"
            % ", ".join("%s=%d" % (c, got[c]) for c in thin))
    progs.sort(key=lambda p: (p["channel"], p["start"]))
    write_guide(progs, names, mapping)
    return len(progs)


def main():
    while True:
        started = time.time()
        delay = INTERVAL
        try:
            n = build()
            log("epg: wrote %d programmes in %.0fs" % (n, time.time() - started))
        except Exception as exc:  # noqa: BLE001
            log("epg: FAILED %s (retry in %ds)" % (exc, RETRY))
            delay = min(INTERVAL, RETRY)
        time.sleep(delay)


if __name__ == "__main__":
    if os.environ.get("EPG_ONESHOT"):
        print("programmes:", build())
    else:
        main()
