"""Serve the local HDFS dashboard with browser-reachable WebHDFS read redirects."""
import json
import shutil
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit, urlunsplit


def desktop_location(location):
    target = urlsplit(location)
    if target.hostname not in {"master", "worker1"}:
        return location
    conn = HTTPConnection("127.0.0.1", 9870, timeout=5)
    try:
        conn.request("GET", "/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo")
        info = json.load(conn.getresponse())["beans"][0]
        nodes = json.loads(info["LiveNodes"])
        address = nodes[f"{target.hostname}:9866"]["infoAddr"]
        return urlunsplit(target._replace(netloc=address))
    finally:
        conn.close()


class Dashboard(BaseHTTPRequestHandler):
    def do_GET(self):
        target = urlsplit(self.path)
        if target.netloc or target.scheme or not self.path.startswith("/"):
            self.send_error(400)
            return
        upstream = HTTPConnection("127.0.0.1", 9870, timeout=15)
        try:
            upstream.request("GET", self.path, headers={"Accept-Encoding": "identity"})
            reply = upstream.getresponse()
            params = parse_qs(target.query)
            body = None
            location = reply.getheader("Location")
            if target.path.startswith("/webhdfs/v1/") and params.get("op") == ["OPEN"]:
                if location:
                    location = desktop_location(location)
                elif reply.status == 200 and params.get("noredirect") == ["true"]:
                    data = json.load(reply)
                    data["Location"] = desktop_location(data["Location"])
                    body = json.dumps(data).encode()
            self.send_response(reply.status)
            for key, value in reply.getheaders():
                if key.lower() not in {"connection", "transfer-encoding", "content-length", "location"}:
                    self.send_header(key, value)
            if location:
                self.send_header("Location", location)
            if body is not None:
                self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if body is None:
                shutil.copyfileobj(reply, self.wfile)
            else:
                self.wfile.write(body)
        except (OSError, ValueError, KeyError) as exc:
            self.send_error(502, explain=str(exc))
        finally:
            upstream.close()


if __name__ == "__main__":
    print("HDFS preview dashboard: http://127.0.0.1:9871/explorer.html#/", flush=True)
    ThreadingHTTPServer(("127.0.0.1", 9871), Dashboard).serve_forever()
