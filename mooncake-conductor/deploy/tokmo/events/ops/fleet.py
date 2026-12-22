import subprocess as sp
import urllib.request as u
import json


def run(*a):
    return sp.check_output(a, timeout=8, text=True, stderr=sp.DEVNULL).strip()


op = u.build_opener(u.ProxyHandler({}))


def get(url):
    return op.open("http://" + url, timeout=4).read().decode()


def inspect(c):
    return json.loads(run("docker", "inspect", c))[0]
