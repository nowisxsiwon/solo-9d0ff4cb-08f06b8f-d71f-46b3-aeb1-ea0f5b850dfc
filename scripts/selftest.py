#!/usr/bin/env python3
"""演练台端到端自测：通过真实 HTTP 接口驱动页面同款 API。

覆盖场景：
  1. 首份成功样本只做基线 -> 待判断
  2. 增量错误率 > 5% -> 告警
  3. 增量错误率 <= 5% -> 解除
  4. 抓取失败（500）-> 待判断，原告警照旧
  5. 无新增请求 -> 待判断，原告警照旧
  6. 每轮最多一笔在途，重复发起被 409 拒绝
  7. 切换实例立即开新轮，可马上抓取
  8. 旧轮次迟到回包（延迟期间切换）被丢弃，不改基线/告警
  9. 切换实例本身不改变全局告警
 10. 重置后回到初始状态
 ---- 告警档案（dossier）----
 11. 新告警建档：记录判定时刻与两次抓取（实例/轮次/编号/累计计数），可复算错误率
 12. 跨实例沿用同一档案：B 上持续告警追加 continuation，B 上解除写入解除两次抓取
 13. 抓取记录滚动淘汰后，档案内累计计数仍可复算错误率
 14. 重置中断未解除档案；run_id 递增；新档案只收录本次演练样本
 15. 重置与回包交叠：迟到的“解除/告警回包”不能二次结束档案；重复重置不再结束
 16. 容器/进程重启：未解除档案标记中断、计数保留；重启后新建档案 run_id 不同
 17. 存档出错：实时告警照常，state/dossiers 同时带 archive_error，页面 200；恢复后自动消错
 18. 已解除档案不会被后续判定再次结束或重复建档

用法：python3 -I scripts/selftest.py [base_url]
"""
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
import urllib.error

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:5000"
HERE = os.path.dirname(os.path.abspath(__file__))
APP_PATH = os.path.abspath(os.path.join(HERE, "..", "app.py"))
PASS, FAIL = 0, 0


def call(method, path, body=None, base=BASE):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        base + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode())


def get(path, base=BASE):
    with urllib.request.urlopen(base + path, timeout=15) as resp:
        return resp.status, resp.read().decode()


def state(base=BASE):
    return call("GET", "/api/state", base=base)[1]


def dossiers(base=BASE):
    return call("GET", "/api/dossiers", base=base)[1]


def wait_complete(scrape_id, timeout=12, base=BASE):
    """等待某笔抓取离开 in_flight。"""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        st = state(base)
        for s in st["scrapes"]:
            if s["scrape_id"] == scrape_id and s["status"] != "in_flight":
                return s
        time.sleep(0.1)
    raise AssertionError(f"抓取 #{scrape_id} 超时未完成")


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  [PASS] {name}")
    else:
        FAIL += 1
        print(f"  [FAIL] {name} {detail}")


def scrape_ok(base=BASE):
    status, data = call("POST", "/api/scrape", base=base)
    assert status == 200, (status, data)
    return data["scrape_id"], data["round_id"]


def make_alarm(base, inst="A", req=100, fail=20):
    """在指定实例上走 基线 -> 告警 两步，返回 (基线sid, 告警sid)。"""
    call("POST", "/api/incr", {"instance": inst, "requests": 100, "failures": 0}, base=base)
    sid0, _ = scrape_ok(base)
    wait_complete(sid0, base=base)
    call("POST", "/api/incr", {"instance": inst, "requests": req, "failures": fail}, base=base)
    sid1, _ = scrape_ok(base)
    wait_complete(sid1, base=base)
    return sid0, sid1


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def wait_ready(base, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            state(base)
            return
        except OSError:
            time.sleep(0.2)
    raise AssertionError(f"服务 {base} 启动超时")


def start_server(data_dir, port=None):
    port = port or free_port()
    base = f"http://127.0.0.1:{port}"
    env = dict(os.environ)
    env.update({
        "PORT": str(port),
        "DATA_DIR": data_dir,
        "SCRAPE_URL": f"{base}/metrics",
    })
    logf = tempfile.NamedTemporaryFile(
        prefix="drill-server-", suffix=".log", delete=False, mode="w"
    )
    proc = subprocess.Popen(
        [sys.executable, APP_PATH], env=env,
        stdout=logf, stderr=subprocess.STDOUT,
    )
    try:
        wait_ready(base)
    except Exception:
        proc.terminate()
        print(logf.read())
        raise
    return proc, logf, base


def stop_server(proc, logf):
    proc.terminate()
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)
    logf.close()


def recalc(pair):
    a, b = pair["first_scrape"], pair["second_scrape"]
    d_req = b["requests_total"] - a["requests_total"]
    d_fail = b["failures_total"] - a["failures_total"]
    return d_fail / d_req, d_req, d_fail


def main():
    print(f"目标：{BASE}\n== 重置环境 ==")
    call("POST", "/api/reset")
    call("POST", "/api/clear-faults")

    print("== 场景1：首份成功样本只做基线 ==")
    call("POST", "/api/incr", {"instance": "A", "requests": 100, "failures": 0})
    sid, rid = scrape_ok()
    s = wait_complete(sid)
    st = state()
    check("基线已记录", st["round"]["baseline"] is not None)
    check("首份样本后为待判断", st["round"]["verdict"] == "pending", str(st["round"]))
    check("首份样本不产生告警", st["alarm_active"] is False)
    check("抓取记录成功", s["status"] == "success" and s["http_status"] == 200)

    print("== 场景2：错误率 > 5% -> 告警（100 请求 / 10 失败 = 10%）==")
    call("POST", "/api/incr", {"instance": "A", "requests": 100, "failures": 10})
    sid, _ = scrape_ok()
    wait_complete(sid)
    st = state()
    check("判定为告警", st["round"]["verdict"] == "alarm", str(st["round"]))
    check("全局告警已置位", st["alarm_active"] is True)
    check("错误率记录为 10%", abs(st["round"]["last_rate"] - 0.10) < 1e-9)

    print("== 场景3：错误率 <= 5% -> 解除（100 请求 / 2 失败 = 2%）==")
    call("POST", "/api/incr", {"instance": "A", "requests": 100, "failures": 2})
    sid, _ = scrape_ok()
    wait_complete(sid)
    st = state()
    check("判定为正常/解除", st["round"]["verdict"] == "ok", str(st["round"]))
    check("全局告警已清除", st["alarm_active"] is False)

    print("== 场景4：抓取失败 -> 待判断，原告警照旧 ==")
    # 先制造一个告警
    call("POST", "/api/incr", {"instance": "A", "requests": 100, "failures": 20})
    sid, _ = scrape_ok()
    wait_complete(sid)
    st = state()
    check("前置：告警再次置位", st["alarm_active"] is True)
    call("POST", "/api/fail")
    sid, _ = scrape_ok()
    s = wait_complete(sid)
    st = state()
    check("失败抓取记录为 failed/500", s["status"] == "failed" and s["http_status"] == 500)
    check("失败后为待判断", st["round"]["verdict"] == "pending")
    check("原告警保持不变", st["alarm_active"] is True)

    print("== 场景5：无新增请求 -> 待判断，原告警照旧 ==")
    sid, _ = scrape_ok()
    wait_complete(sid)
    st = state()
    check("无新增请求时待判断", st["round"]["verdict"] == "pending", str(st["round"]))
    check("原告警保持不变", st["alarm_active"] is True)

    print("== 场景6：每轮最多一笔在途，重复发起被 409 ==")
    call("POST", "/api/delay", {"seconds": 2})
    sid1, rid1 = scrape_ok()
    status, data = call("POST", "/api/scrape")
    check("在途时第二次抓取被拒(409)", status == 409, str((status, data)))
    s1 = wait_complete(sid1)
    check("延迟抓取最终成功", s1["status"] == "success" and s1["elapsed_ms"] >= 1500)

    print("== 场景7：切换实例立即开新轮，可马上抓取 ==")
    status, data = call("POST", "/api/switch", {})
    check("切换到 B", data["active_instance"] == "B" and data["round_id"] == rid1 + 1)
    st = state()
    check("新轮无在途、无基线", st["round"]["baseline"] is None and st["in_flight"] is False)
    call("POST", "/api/incr", {"instance": "B", "requests": 50, "failures": 0})
    sid, rid_b = scrape_ok()
    check("切换后可立即抓取", rid_b == rid1 + 1)
    s = wait_complete(sid)
    st = state()
    check("B 首份样本做基线、待判断", s["status"] == "success" and st["round"]["verdict"] == "pending")

    print("== 场景8：旧轮迟到回包在切回后到达 -> 丢弃，不改基线/告警 ==")
    # B 轮制造延迟抓取，在途时切回 A（再切到 B 验证“切回原实例后才到”）
    call("POST", "/api/delay", {"seconds": 3})
    sid_late, rid_late = scrape_ok()  # 属于 B 轮
    call("POST", "/api/switch", {})   # -> A，新轮
    call("POST", "/api/incr", {"instance": "A", "requests": 10, "failures": 0})
    sid_a, rid_a = scrape_ok()        # A 轮立即抓取并应先完成
    s_a = wait_complete(sid_a)
    st = state()
    check("A 轮抓取正常完成并成为基线", s_a["status"] == "success"
          and st["round"]["baseline"]["scrape_id"] == sid_a)
    alarm_before_late = st["alarm_active"]
    call("POST", "/api/switch", {})   # -> B，模拟“切回原实例”
    s_late = wait_complete(sid_late)  # 此时 B 的迟到回包才到
    st = state()
    check("迟到回包标记 stale 已丢弃", s_late["stale"] is True and s_late["status"] == "success")
    check("丢弃不改变全局告警", st["alarm_active"] == alarm_before_late)
    check("当前轮基线不被迟到回包改写",
          st["round"]["baseline"] is None or st["round"]["baseline"]["scrape_id"] != sid_late)

    print("== 场景9：切换实例本身不改变全局告警 ==")
    call("POST", "/api/reset")
    # 场景8 结束时当前实例为 B，这里显式切到 A 再构造告警
    st0 = state()
    if st0["active_instance"] != "A":
        call("POST", "/api/switch", {"instance": "A"})
    call("POST", "/api/incr", {"instance": "A", "requests": 100, "failures": 0})
    sid, _ = scrape_ok(); wait_complete(sid)  # 基线
    call("POST", "/api/incr", {"instance": "A", "requests": 100, "failures": 30})
    sid, _ = scrape_ok(); wait_complete(sid)  # 增量 30/100 = 30% > 5% 告警
    st = state()
    check("前置：告警置位（增量错误率 30%）",
          st["alarm_active"] is True and st["round"]["verdict"] == "alarm"
          and abs(st["round"]["last_rate"] - 0.30) < 1e-9)
    call("POST", "/api/switch", {})
    st = state()
    check("切换后告警依旧", st["alarm_active"] is True)
    check("切换后新一轮待判断", st["round"]["verdict"] == "pending")

    print("== 场景10：重置恢复初始状态 ==")
    call("POST", "/api/reset")
    st = state()
    check("告警清除", st["alarm_active"] is False)
    check("回到实例 A 第 1 轮", st["active_instance"] == "A" and st["current_round_id"] == 1)
    check("计数清零", st["instances"]["A"]["requests_total"] == 0
          and st["instances"]["B"]["failures_total"] == 0)
    check("无在途抓取", st["in_flight"] is False)

    # ==================== 告警档案（dossier）场景 ====================
    print("== 场景11：新告警建档，记录两次抓取与累计计数，可复算 ==")
    call("POST", "/api/reset")
    run_before = state()["current_run_id"]
    sid0, sid1 = make_alarm(BASE, "A", req=100, fail=20)
    st = state()
    ds = dossiers()
    d = ds["dossiers"][0]  # 最新一份
    check("档案状态 active 且为当前活动档案",
          d["status"] == "active" and ds["active_dossier_id"] == d["id"])
    check("档案归属当前 run", d["run_id"] == run_before and st["current_run_id"] == run_before)
    pair = d["alarm_pair"]
    check("记录实际采用的两次抓取编号",
          pair["first_scrape"]["scrape_id"] == sid0 and pair["second_scrape"]["scrape_id"] == sid1)
    check("两次抓取保存实例/轮次/累计请求数/失败数",
          pair["first_scrape"]["instance"] == "A"
          and pair["second_scrape"]["round_id"] == pair["round_id"]
          and pair["first_scrape"]["requests_total"] == 100
          and pair["second_scrape"]["requests_total"] == 200
          and pair["second_scrape"]["failures_total"] == 20)
    check("判定时刻已记录", bool(pair["decided_at"]) and bool(d["alarm_at"]))
    rate_calc, dr, df = recalc(pair)
    check("档案计数可复算错误率 20%", abs(rate_calc - 0.20) < 1e-9 and (dr, df) == (100, 20))

    print("== 场景12：跨实例沿用同一档案，B 上解除并补记解除两次抓取 ==")
    dossier_id = d["id"]
    call("POST", "/api/switch", {})  # -> B
    call("POST", "/api/incr", {"instance": "B", "requests": 100, "failures": 0})
    sid_b0, _ = scrape_ok(); wait_complete(sid_b0)  # B 基线，告警照旧，档案不变
    call("POST", "/api/incr", {"instance": "B", "requests": 100, "failures": 30})
    sid_b1, _ = scrape_ok(); wait_complete(sid_b1)  # B 上 30%，告警持续
    ds = dossiers()
    same = next(x for x in ds["dossiers"] if x["id"] == dossier_id)
    check("换实例后沿用原档案（数量不增、id 不变）",
          ds["active_dossier_id"] == dossier_id and same["status"] == "active")
    check("持续判定追加到 continuations 且带 B 的两次抓取",
          len(same["continuations"]) == 1
          and same["continuations"][0]["instance"] == "B"
          and same["continuations"][0]["first_scrape"]["scrape_id"] == sid_b0
          and same["continuations"][0]["second_scrape"]["scrape_id"] == sid_b1)
    call("POST", "/api/incr", {"instance": "B", "requests": 100, "failures": 1})
    sid_b2, _ = scrape_ok(); wait_complete(sid_b2)  # 1% <= 5%，解除
    st = state()
    ds = dossiers()
    same = next(x for x in ds["dossiers"] if x["id"] == dossier_id)
    check("全局告警已清除且无活动档案", st["alarm_active"] is False and ds["active_dossier_id"] is None)
    check("档案置为 resolved 且只结束一次",
          same["status"] == "resolved" and same["end_reason"] == "告警解除"
          and bool(same["ended_at"]) and same["resolved_at"] == same["ended_at"])
    rp = same["resolve_pair"]
    check("解除补记实际采用的两次抓取",
          rp["first_scrape"]["scrape_id"] == sid_b1
          and rp["second_scrape"]["scrape_id"] == sid_b2
          and rp["instance"] == "B")
    rate_calc, _, _ = recalc(rp)
    check("解除样本可复算错误率 1%", abs(rate_calc - 0.01) < 1e-9)
    # 场景18（合并）：已解除后再来低错误率判定，不能重复结束/建档
    n_before = len(dossiers()["dossiers"])
    call("POST", "/api/incr", {"instance": "B", "requests": 100, "failures": 0})
    sid, _ = scrape_ok(); wait_complete(sid)
    ds = dossiers()
    check("已解除档案不被后续判定二次结束、不重复建档",
          len(ds["dossiers"]) == n_before
          and next(x for x in ds["dossiers"] if x["id"] == dossier_id)["status"] == "resolved"
          and ds["active_dossier_id"] is None)
    status1, html1 = get("/")
    status2, html2 = get("/archives")
    check("主页与档案页均可打开(200)", status1 == 200 and status2 == 200
          and "告警档案" in html2 and "档案" in html1)

    print("== 场景13：抓取记录滚动淘汰后，档案计数仍可复算 ==")
    call("POST", "/api/reset")
    sid0, sid1 = make_alarm(BASE, "A", req=100, fail=10)  # 新档案，引用 #1 #2
    ds = dossiers()
    d_alarm = ds["dossiers"][0]
    for _ in range(30):  # 无新增请求 => 待判断，但每条都进抓取记录触发淘汰
        sid, _ = scrape_ok()
        wait_complete(sid)
    st = state()
    alive_ids = {s["scrape_id"] for s in st["scrapes"]}
    check("早期抓取已被滚动淘汰", sid0 not in alive_ids and sid1 not in alive_ids
          and len(st["scrapes"]) == 30)
    pair = d_alarm["alarm_pair"]
    rate_calc, dr, df = recalc(pair)
    check("档案内累计计数仍可复算 10% 错误率", abs(rate_calc - 0.10) < 1e-9
          and (dr, df) == (100, 10), str(pair))

    print("== 场景14：重置中断档案、run 隔离，新档案只收本次演练样本 ==")
    run_pre14 = state()["current_run_id"]
    status, data = call("POST", "/api/reset")
    run_new = state()["current_run_id"]
    ds = dossiers()
    interrupted = next(x for x in ds["dossiers"] if x["id"] == d_alarm["id"])
    check("重置返回中断档案数且 run_id 递增",
          data["interrupted_dossiers"] >= 1 and run_new == run_pre14 + 1)
    check("未解除档案标记 interrupted",
          interrupted["status"] == "interrupted"
          and interrupted["end_reason"] == "演练重置" and bool(interrupted["ended_at"]))
    check("旧档案的解除区保持为空", interrupted["resolve_pair"] is None)
    sid0, sid1 = make_alarm(BASE, "A", req=100, fail=50)
    st = state()
    ds = dossiers()
    newest = ds["dossiers"][0]
    check("重置后新建档案归属新 run", newest["run_id"] == run_new
          and ds["active_dossier_id"] == newest["id"])
    check("新档案只收录本次演练样本（编号为本 run 内小序号）",
          newest["alarm_pair"]["first_scrape"]["scrape_id"] == sid0
          and newest["alarm_pair"]["second_scrape"]["scrape_id"] == sid1
          and all(s["run_id"] == run_new for s in st["scrapes"]))
    check("旧档案保持中断不被新判定改写",
          next(x for x in ds["dossiers"] if x["id"] == d_alarm["id"])["status"] == "interrupted")

    print("== 场景15：重置与解除/告警回包交叠，同一份档案只能结束一次 ==")
    # 15a：在途回包本将给出“解除”判定，重置先到 -> 迟到回包不得解除档案
    active_id = ds["active_dossier_id"]
    call("POST", "/api/incr", {"instance": "A", "requests": 100, "failures": 0})  # 0% 本应解除
    call("POST", "/api/delay", {"seconds": 3})
    sid_clear, _ = scrape_ok()
    status, reset_data = call("POST", "/api/reset")  # 重置先于回包处理
    time.sleep(4.5)  # 等延迟回包走完（其记录已被重置清空，将在入口直接丢弃）
    ds = dossiers()
    victim = next(x for x in ds["dossiers"] if x["id"] == active_id)
    check("交叠：档案保持 interrupted，未被迟到回包解除",
          victim["status"] == "interrupted" and victim["resolve_pair"] is None
          and victim["end_reason"] == "演练重置")
    check("重置后无活动档案、无全局告警",
          ds["active_dossier_id"] is None and state()["alarm_active"] is False)
    # 15b：在途回包本将给出“告警”判定，重置先到 -> 不得新建/激活档案
    call("POST", "/api/incr", {"instance": "A", "requests": 100, "failures": 0})
    sid_b, _ = scrape_ok(); wait_complete(sid_b)  # 基线
    call("POST", "/api/incr", {"instance": "A", "requests": 100, "failures": 40})
    call("POST", "/api/delay", {"seconds": 3})
    sid_alarm, _ = scrape_ok()
    n_before = len(dossiers()["dossiers"])
    call("POST", "/api/reset")
    time.sleep(4.5)
    ds = dossiers()
    check("交叠：迟到告警回包不得在重置后建档",
          len(ds["dossiers"]) == n_before and ds["active_dossier_id"] is None)
    # 15c：没有活动档案时再重置，不应结束任何档案（每份只结束一次）
    status, data = call("POST", "/api/reset")
    check("重复重置不再结束档案", data["interrupted_dossiers"] == 0)

    print("== 场景16：进程重启 -> 未解除档案中断、计数保留、run 继续递增 ==")
    tmp = tempfile.mkdtemp(prefix="drill-restart-")
    try:
        proc, logf, sbase = start_server(tmp)
        try:
            call("POST", "/api/reset", base=sbase)
            run1 = state(sbase)["current_run_id"]
            sid0, sid1 = make_alarm(sbase, "A", req=100, fail=20)
            ds1 = dossiers(sbase)
            d1 = ds1["dossiers"][0]
            check("独立实例：告警建档并落盘",
                  d1["status"] == "active" and d1["run_id"] == run1
                  and os.path.exists(os.path.join(tmp, "dossiers.json")))
        finally:
            stop_server(proc, logf)
        # 用同一数据卷重启
        proc, logf, sbase = start_server(tmp, port=int(sbase.rsplit(":", 1)[1]))
        try:
            ds2 = dossiers(sbase)
            d1b = next(x for x in ds2["dossiers"] if x["id"] == d1["id"])
            check("重启后未解除档案标记中断",
                  d1b["status"] == "interrupted"
                  and d1b["end_reason"] == "容器/进程重启" and bool(d1b["ended_at"]))
            rate_calc, _, _ = recalc(d1b["alarm_pair"])
            check("重启后档案计数保留且可复算 20%", abs(rate_calc - 0.20) < 1e-9)
            check("重启后 run_id 继续递增、无活动档案、无告警",
                  state(sbase)["current_run_id"] == run1 + 1
                  and ds2["active_dossier_id"] is None
                  and state(sbase)["alarm_active"] is False)
            sid0, sid1 = make_alarm(sbase, "A", req=100, fail=15)
            ds3 = dossiers(sbase)
            d2 = ds3["dossiers"][0]
            check("重启后新告警另建新档案且属新 run",
                  d2["id"] != d1["id"] and d2["status"] == "active"
                  and d2["run_id"] == run1 + 1)
        finally:
            stop_server(proc, logf)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)

    print("== 场景17：存档出错 -> 实时告警照常，错误与结果同时展示，恢复后消错 ==")
    tmp2 = tempfile.mkdtemp(prefix="drill-fault-")
    bad_data_dir = os.path.join(tmp2, "notadir")
    with open(bad_data_dir, "w") as fh:  # DATA_DIR 被占成普通文件，写入必失败
        fh.write("blocker")
    try:
        proc, logf, sbase = start_server(bad_data_dir)
        try:
            sid0, sid1 = make_alarm(sbase, "A", req=100, fail=20)
            st = state(sbase)
            ds = dossiers(sbase)
            check("存档故障下实时告警仍正常置位", st["alarm_active"] is True)
            check("state 同时携带存档错误", bool(st["archive_error"]))
            check("dossiers 接口同时携带存档错误", bool(ds["archive_error"]))
            status1, html1 = get("/", sbase)
            status2, html2 = get("/archives", sbase)
            check("故障时主页/档案页仍 200 可查", status1 == 200 and status2 == 200
                  and "告警档案" in html2)
        finally:
            stop_server(proc, logf)
        # 恢复数据目录后重启：写入恢复，错误清除
        os.unlink(bad_data_dir)
        os.makedirs(bad_data_dir)
        proc, logf, sbase = start_server(bad_data_dir, port=int(sbase.rsplit(":", 1)[1]))
        try:
            sid0, sid1 = make_alarm(sbase, "A", req=100, fail=10)
            st = state(sbase)
            ds = dossiers(sbase)
            check("存储恢复后存档错误清除且档案落盘",
                  st["archive_error"] is None and ds["archive_error"] is None
                  and ds["dossiers"] and ds["dossiers"][0]["status"] == "active"
                  and os.path.exists(os.path.join(bad_data_dir, "dossiers.json")))
        finally:
            stop_server(proc, logf)
    finally:
        shutil.rmtree(tmp2, ignore_errors=True)

    print(f"\n结果：{PASS} 通过 / {FAIL} 失败")
    sys.exit(1 if FAIL else 0)


if __name__ == "__main__":
    main()
