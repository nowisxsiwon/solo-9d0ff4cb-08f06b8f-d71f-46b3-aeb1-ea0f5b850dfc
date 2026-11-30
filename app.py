"""告警解除演练台（服务换实例场景）。

页面与逻辑全部在本文件内：
- 两个样例实例（A/B）轮流挂在同一个 HTTP 地址（/metrics）上，以 Prometheus
  文本格式暴露 requests_total / failures_total；
- 后台抓取线程真正通过 HTTP 请求该地址；每轮（一次切换周期）最多一笔抓取在途；
- 每次切换开启新一轮，旧抓取即使晚到，也会因轮次号不匹配被整体丢弃，
  既不能建立基线也不能改动告警；
- 用同一轮内相邻两个成功样本的计数增量计算错误率：
  失败增量 / 请求增量 > 5% 告警，<= 5% 解除；
- 抓取失败 / 只有基线 / 无新增请求 => “待判断”，原告警状态保持不变。

告警档案（dossier）：
- 每次新告警建立一份档案，记录判定时刻与实际采用的两次抓取（含实例、轮次、
  抓取编号、两次抓取时的累计请求数/失败数，便于抓取记录滚动淘汰后复算错误率）；
- 换实例后告警仍在持续则沿用同一份档案，只追加持续判定样本；
- 告警解除时在档案上补记实际用于解除判定的两次抓取，档案置为 resolved；
- 重置演练或容器重启时，尚未解除的档案统一置为 interrupted，且同一份档案
  在任何时序下最多结束一次；
- 档案持久化在数据卷（DATA_DIR，默认 /data）上，存档出错不影响实时判定，
  但会通过 /api/state 与页面同时展示存档错误和实时告警结果。
"""

from __future__ import annotations

import os
import re
import threading
import time
import urllib.request
import urllib.error
from datetime import datetime

from flask import Flask, jsonify, render_template, request

from archive_store import load_dossiers, save_dossiers

app = Flask(__name__)

# 抓取线程访问本进程的 /metrics；容器内与本地运行都走回环地址。
SCRAPE_URL = os.environ.get("SCRAPE_URL", "http://127.0.0.1:5000/metrics")
SCRAPE_TIMEOUT = float(os.environ.get("SCRAPE_TIMEOUT", "10"))
PORT = int(os.environ.get("PORT", "5000"))
# 档案数据卷挂载点；本地直跑时默认落到项目下 data/
DATA_DIR = os.environ.get("DATA_DIR", os.path.join(os.path.dirname(os.path.abspath(__file__)), "data"))
RATE_THRESHOLD = 0.05  # 错误率 > 5% 告警，<= 5% 解除
HISTORY_LIMIT = 30
LOG_LIMIT = 60

_lock = threading.RLock()

# ---- 实例数据：A/B 各自维护单调递增的 Prometheus 计数器 ------------------
_instances = {
    "A": {"requests_total": 0, "failures_total": 0},
    "B": {"requests_total": 0, "failures_total": 0},
}
_active_instance = "A"

# ---- 轮次（round）：每次切换/重置开启新一轮，轮次号单调递增 --------------
_round_id = 0
_round = None  # 当前轮状态 dict

# ---- 演练序号（run）：每次重置 +1，重启沿用磁盘上的最大值 +1 -------------
# 档案只收录其所属 run 的判定样本；重置后新开的档案 run_id 必然不同。
_run_id = 1

# 一次性回包控制：下一次 /metrics 生效后自动复位
_pending_delay = 0.0
_pending_fail = False

# 全部抓取记录（含历史轮次，供界面展示“迟到回包”；滚动淘汰，仅留最近 30 条）
_scrapes: dict[int, dict] = {}
_scrape_seq = 0
_logs: list[dict] = []

# 全局告警：只能被“当前轮里的有效判定样本”改变；待判断/失败/迟到回包都不动它
_alarm_active = False

# ---- 告警档案 -------------------------------------------------------------
_dossiers: list[dict] = []
_active_dossier_id: int | None = None
_dossier_seq = 0
_archive_error: str | None = None


def _now() -> str:
    return datetime.now().strftime("%H:%M:%S")


def _now_full() -> str:
    """带日期的时间戳，档案要跨重启/交接班留存，仅时分秒不够用。"""
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _log(level: str, message: str) -> None:
    _logs.insert(0, {"time": _now(), "level": level, "message": message})
    del _logs[LOG_LIMIT:]


def _persist_dossiers_locked() -> None:
    """把档案落盘。调用方需持锁；任何异常都转为 _archive_error，不打断判定。"""
    global _archive_error
    try:
        save_dossiers(DATA_DIR, _dossiers)
        _archive_error = None
    except OSError as exc:
        _archive_error = f"告警档案写入 {DATA_DIR} 失败：{exc}"
        _log("error", _archive_error + "（实时告警判定不受影响）")


def _new_round(reason: str) -> None:
    """开启新一轮。调用方需持锁。旧轮次对象保持冻结，迟到回包只会落到旧对象上。"""
    global _round_id, _round
    _round_id += 1
    _round = {
        "round_id": _round_id,
        "instance": _active_instance,
        "baseline": None,       # 首份成功样本：{"requests_total", "failures_total", "scrape_id"}
        "last_sample": None,    # 最近一份成功样本
        "in_flight_id": None,   # 本轮在途抓取 id（每轮最多一笔）
        "verdict": "pending",   # pending | alarm | ok
        "last_rate": None,      # 最近一次判定用的错误率
        "reason": reason,
        "started_at": _now(),
    }


def _sample_ref(scrape_id: int, round_id: int, instance: str, sample: dict) -> dict:
    """档案里保存的一次抓取快照：计数是当时的累计值，记录淘汰后仍可复算。"""
    return {
        "scrape_id": scrape_id,
        "round_id": round_id,
        "instance": instance,
        "requests_total": sample["requests_total"],
        "failures_total": sample["failures_total"],
    }


def _interrupt_open_dossiers_locked(reason: str) -> int:
    """把所有未结束的档案置为 interrupted。返回被结束的档案数（含 0）。

    同一份档案只会结束一次：已 resolved/interrupted 的档案不再改写。
    """
    global _active_dossier_id
    ended = 0
    for d in _dossiers:
        if d["status"] == "active":
            d["status"] = "interrupted"
            d["ended_at"] = _now_full()
            d["end_reason"] = reason
            ended += 1
    _active_dossier_id = None
    if ended:
        _log("warn", f"{reason}：{ended} 份尚未解除的告警档案标记为中断")
    return ended


def _bootstrap_dossiers() -> None:
    """进程启动：载入数据卷上的档案，重启时把未解除的档案标记为中断。"""
    global _dossiers, _archive_error, _dossier_seq, _active_dossier_id, _run_id
    loaded, err = load_dossiers(DATA_DIR)
    _dossiers = loaded
    _archive_error = err
    if err:
        _log("error", err)
    max_id, max_run = 0, 0
    for d in _dossiers:
        max_id = max(max_id, int(d.get("id", 0)))
        max_run = max(max_run, int(d.get("run_id", 0)))
        if d.get("status") == "active":
            # 容器/进程重启：在途抓取全部消失，未解除档案只能中断
            d["status"] = "interrupted"
            d["ended_at"] = _now_full()
            d["end_reason"] = "容器/进程重启"
            _log("warn", f"重启：告警档案 #{d['id']} 尚未解除，标记为中断")
    _dossier_seq = max_id
    # run_id 在整个数据卷生命周期内单调，重启后也不能与旧档案的 run 撞号
    _run_id = max(max_run, 0) + 1
    _active_dossier_id = None


# 启动即有第 1 轮，并从数据卷恢复档案
_bootstrap_dossiers()
_new_round("启动")
_log("info", f"演练台启动（演练序号 run #{_run_id}），初始实例 A，第 1 轮开始（首份成功样本只做基线）")


# --------------------------------------------------------------------------
# 模拟被监控服务：两个实例轮流占用的同一个 HTTP 地址
# --------------------------------------------------------------------------
@app.get("/metrics")
def metrics():
    """Prometheus 文本格式指标端点。

    延迟与失败均为“一次性”开关，仅作用于下一次回包。
    计数器在延迟结束后才读取，并带上当前实例标签，因此切换后迟到的回包
    会体现为新实例的数据——抓取线程靠轮次号而不是靠数据内容识别它。
    """
    global _pending_delay, _pending_fail
    with _lock:
        delay = _pending_delay
        will_fail = _pending_fail
        _pending_delay = 0.0
        _pending_fail = False
        inst = _active_instance
        req = _instances[inst]["requests_total"]
        fail = _instances[inst]["failures_total"]
    if delay > 0:
        time.sleep(delay)
    if will_fail:
        return (
            "# 模拟抓取失败：服务端主动返回 500\n",
            500,
            {"Content-Type": "text/plain; charset=utf-8"},
        )
    body = (
        "# HELP http_requests_total 累计请求总数（按实例标签区分）\n"
        "# TYPE http_requests_total counter\n"
        f'http_requests_total{{instance="{inst}"}} {req}\n'
        "# HELP http_failures_total 累计失败请求总数（按实例标签区分）\n"
        "# TYPE http_failures_total counter\n"
        f'http_failures_total{{instance="{inst}"}} {fail}\n'
    )
    return body, 200, {"Content-Type": "text/plain; version=0.0.4; charset=utf-8"}


# --------------------------------------------------------------------------
# 抓取（scrape）：后台线程通过真实 HTTP 调用 /metrics
# --------------------------------------------------------------------------
def _parse_metrics(text: str) -> dict:
    """解析 Prometheus 文本，取出两个计数器与 instance 标签。"""
    out: dict = {}
    label_re = re.compile(r'^(http_requests_total|http_failures_total)\{([^}]*)\}\s+(\d+)\s*$')
    for line in text.splitlines():
        m = label_re.match(line.strip())
        if not m:
            continue
        name, labels, value = m.groups()
        label_inst = re.search(r'instance="([^"]+)"', labels)
        out[name] = int(value)
        out["instance_label"] = label_inst.group(1) if label_inst else None
    return out


def _record_alarm_verdict(scrape_id: int, sample: dict, prev: dict,
                          d_req: int, d_fail: int, rate: float) -> None:
    """错误率 > 5% 的判定落档案：新告警建档，持续告警沿用原档案。调用方持锁。"""
    global _dossier_seq, _active_dossier_id
    ref_now = _sample_ref(scrape_id, _round_id, _round["instance"], sample)
    ref_prev = _sample_ref(prev["scrape_id"], _round_id, _round["instance"], prev)
    pair = {
        "decided_at": _now_full(),
        "round_id": _round_id,
        "instance": _round["instance"],
        "first_scrape": ref_prev,
        "second_scrape": ref_now,
        "delta_requests": d_req,
        "delta_failures": d_fail,
        "error_rate": rate,
    }
    dossier = None
    if _active_dossier_id is not None:
        dossier = next((d for d in _dossiers if d["id"] == _active_dossier_id), None)
    if dossier is None:
        # 新告警：建档。run_id 锁定当前演练，重置后新档案只收录新 run 的样本。
        _dossier_seq += 1
        dossier = {
            "id": _dossier_seq,
            "run_id": _run_id,
            "status": "active",  # active | resolved | interrupted
            "started_at": pair["decided_at"],
            "alarm_at": pair["decided_at"],
            "alarm_round_id": _round_id,
            "alarm_instance": _round["instance"],
            "alarm_pair": pair,            # 实际采用的两次抓取（告警判定）
            "continuations": [],           # 换实例/同实例持续告警的后续判定
            "resolved_at": None,
            "resolve_pair": None,          # 实际用于解除判定的两次抓取
            "ended_at": None,
            "end_reason": None,
        }
        _dossiers.append(dossier)
        _active_dossier_id = dossier["id"]
        _log("error", f"已建立告警档案 #{dossier['id']}（run #{_run_id}，"
                      f"轮次 {_round_id}，抓取 #{prev['scrape_id']}→#{scrape_id}）")
    else:
        # 告警持续（含换实例后的新轮次）：沿用原档案
        dossier["continuations"].append(pair)
        _log("warn", f"告警持续，沿用档案 #{dossier['id']}：追加轮次 {_round_id} "
                     f"实例 {_round['instance']} 的判定（抓取 #{prev['scrape_id']}→#{scrape_id}）")
    _persist_dossiers_locked()


def _record_clear_verdict(scrape_id: int, sample: dict, prev: dict,
                          d_req: int, d_fail: int, rate: float) -> None:
    """错误率 <= 5% 且告警在持续：解除并在原档案补记两次抓取。调用方持锁。"""
    global _active_dossier_id
    dossier = None
    if _active_dossier_id is not None:
        dossier = next((d for d in _dossiers if d["id"] == _active_dossier_id), None)
    if dossier is None or dossier["status"] != "active":
        # 没有活动档案（本就无告警）：不建档、不落盘
        return
    # 同一份档案只能结束一次——status 已被重置/重启改成终态时直接返回
    dossier["resolve_pair"] = {
        "decided_at": _now_full(),
        "round_id": _round_id,
        "instance": _round["instance"],
        "first_scrape": _sample_ref(prev["scrape_id"], _round_id, _round["instance"], prev),
        "second_scrape": _sample_ref(scrape_id, _round_id, _round["instance"], sample),
        "delta_requests": d_req,
        "delta_failures": d_fail,
        "error_rate": rate,
    }
    dossier["status"] = "resolved"
    dossier["resolved_at"] = dossier["resolve_pair"]["decided_at"]
    dossier["ended_at"] = dossier["resolved_at"]
    dossier["end_reason"] = "告警解除"
    _active_dossier_id = None
    _log("info", f"告警解除，档案 #{dossier['id']} 补记解除判定两次抓取"
                 f"（#{prev['scrape_id']}→#{scrape_id}）并归档为已解除")
    _persist_dossiers_locked()


def _finish_scrape(scrape_id: int, round_id: int, ok: bool,
                   parsed: dict | None, error: str | None,
                   status_code: int | None, elapsed_ms: int) -> None:
    """抓取回包统一入口。旧轮次回包在此被整体丢弃。"""
    global _alarm_active

    with _lock:
        sc = _scrapes.get(scrape_id)
        if sc is None:
            return
        sc.update({
            "status": "success" if ok else "failed",
            "ok": ok,
            "error": error,
            "http_status": status_code,
            "elapsed_ms": elapsed_ms,
            "finished_at": _now(),
        })
        if parsed is not None:
            sc["metrics"] = {
                "requests_total": parsed.get("http_requests_total"),
                "failures_total": parsed.get("http_failures_total"),
                "instance_label": parsed.get("instance_label"),
            }

        # 核心保护：轮次号不匹配 => 迟到回包，冻结为 stale，不触碰任何判断状态
        if round_id != _round_id:
            sc["stale"] = True
            _log(
                "warn",
                f"第 {round_id} 轮的抓取 #{scrape_id} 迟到（当前已到第 {_round_id} 轮），"
                f"回包整体丢弃：基线、告警与档案均不改动",
            )
            return

        # 回包属于当前轮，释放本轮在途槽位
        _round["in_flight_id"] = None

        if not ok:
            # 抓取失败：待判断，原告警照旧
            _round["verdict"] = "pending"
            _log("warn", f"抓取失败（{error}）：待判断，原告警状态保持不变")
            return

        label_inst = (parsed or {}).get("instance_label")
        if label_inst and label_inst != _round["instance"]:
            # 正常情况下同一轮内实例不会变化；记录标签不匹配，便于人工核对
            _log("warn", f"回包实例标签为 {label_inst}，与本轮实例 {_round['instance']} 不一致")

        sample = {
            "requests_total": parsed["http_requests_total"],
            "failures_total": parsed["http_failures_total"],
            "scrape_id": scrape_id,
        }

        if _round["baseline"] is None:
            # 首份成功样本只做基线，不参与判断
            _round["baseline"] = sample
            _round["last_sample"] = sample
            _round["verdict"] = "pending"
            _log("info", f"首份成功样本已记录为基线（请求 {sample['requests_total']} / "
                         f"失败 {sample['failures_total']}）：本轮待判断，原告警照旧")
            return

        prev = _round["last_sample"]
        d_req = sample["requests_total"] - prev["requests_total"]
        d_fail = sample["failures_total"] - prev["failures_total"]

        if d_req <= 0:
            # 无新增请求：无法用增量判断
            _round["last_sample"] = sample
            _round["verdict"] = "pending"
            _log("info", "相邻样本间无新增请求：待判断，原告警照旧")
            return

        rate = d_fail / d_req
        _round["last_rate"] = rate
        _round["last_sample"] = sample
        if rate > RATE_THRESHOLD:
            _round["verdict"] = "alarm"
            changed = not _alarm_active
            _alarm_active = True
            _log(
                "error",
                f"错误率 {d_fail}/{d_req} = {rate:.2%} > 5%：告警"
                + ("（状态切换：新增告警）" if changed else "（告警持续）"),
            )
            # 档案写入出错不影响上面的实时告警结论，错误只挂到 _archive_error
            try:
                _record_alarm_verdict(scrape_id, sample, prev, d_req, d_fail, rate)
            except Exception as exc:  # 兜底：档案逻辑绝不能拖垮判定主流程
                _archive_error = f"告警档案更新失败：{exc}"
                _log("error", _archive_error)
        else:
            _round["verdict"] = "ok"
            changed = _alarm_active
            _alarm_active = False
            _log(
                "info",
                f"错误率 {d_fail}/{d_req} = {rate:.2%} <= 5%：解除告警"
                + ("（状态切换：告警解除）" if changed else "（本就无告警）"),
            )
            try:
                _record_clear_verdict(scrape_id, sample, prev, d_req, d_fail, rate)
            except Exception as exc:
                _archive_error = f"告警档案更新失败：{exc}"
                _log("error", _archive_error)


def _scrape_worker(scrape_id: int, round_id: int):
    start = time.monotonic()
    try:
        with urllib.request.urlopen(SCRAPE_URL, timeout=SCRAPE_TIMEOUT) as resp:
            text = resp.read().decode("utf-8")
            status = resp.status
        parsed = _parse_metrics(text)
        if "http_requests_total" not in parsed or "http_failures_total" not in parsed:
            raise ValueError("回包缺少 http_requests_total / http_failures_total 指标")
        elapsed = int((time.monotonic() - start) * 1000)
        _finish_scrape(scrape_id, round_id, True, parsed, None, status, elapsed)
    except urllib.error.HTTPError as exc:
        elapsed = int((time.monotonic() - start) * 1000)
        _finish_scrape(scrape_id, round_id, False, None,
                       f"HTTP {exc.code}", exc.code, elapsed)
    except (urllib.error.URLError, TimeoutError, OSError, ValueError) as exc:
        elapsed = int((time.monotonic() - start) * 1000)
        reason = f"超时（>{SCRAPE_TIMEOUT:g}s）" if isinstance(exc, TimeoutError) else str(exc)
        _finish_scrape(scrape_id, round_id, False, None, reason, None, elapsed)


@app.post("/api/scrape")
def api_scrape():
    global _scrape_seq
    with _lock:
        if _round["in_flight_id"] is not None:
            return jsonify({"error": "本轮已有一笔抓取在途，每轮最多一笔，请等待回包或切换实例开新轮"}), 409
        _scrape_seq += 1
        scrape_id = _scrape_seq
        round_id = _round_id
        record = {
            "scrape_id": scrape_id,
            "round_id": round_id,
            "run_id": _run_id,
            "instance": _round["instance"],
            "status": "in_flight",
            "ok": None,
            "stale": False,
            "http_status": None,
            "error": None,
            "elapsed_ms": None,
            "started_at": _now(),
            "finished_at": None,
            "metrics": None,
        }
        _scrapes[scrape_id] = record
        _round["in_flight_id"] = scrape_id
        # 只保留最近 HISTORY_LIMIT 条；档案里的计数快照不受淘汰影响
        if len(_scrapes) > HISTORY_LIMIT:
            for old_id in sorted(_scrapes)[: len(_scrapes) - HISTORY_LIMIT]:
                _scrapes.pop(old_id, None)
        _log("info", f"第 {round_id} 轮发起抓取 #{scrape_id}（目标实例 {_round['instance']}）")

    threading.Thread(
        target=_scrape_worker, args=(scrape_id, round_id), daemon=True
    ).start()
    return jsonify({"ok": True, "scrape_id": scrape_id, "round_id": round_id})


# --------------------------------------------------------------------------
# 演练操作：加计数 / 切换实例 / 回包延迟或失败 / 重置
# --------------------------------------------------------------------------
@app.post("/api/incr")
def api_incr():
    body = request.get_json(silent=True) or {}
    inst = body.get("instance")
    req = int(body.get("requests", 0) or 0)
    fail = int(body.get("failures", 0) or 0)
    if inst not in _instances:
        return jsonify({"error": "instance 必须是 A 或 B"}), 400
    if req < 0 or fail < 0 or req + fail <= 0:
        return jsonify({"error": "计数必须为非负整数，且至少增加一项"}), 400
    if fail > req:
        return jsonify({"error": "失败增量不能大于请求增量"}), 400
    with _lock:
        _instances[inst]["requests_total"] += req
        _instances[inst]["failures_total"] += fail
        _log("info", f"实例 {inst} 计数增加：请求 +{req}，失败 +{fail}")
        return jsonify({"ok": True, "instances": _snapshot_instances()})


@app.post("/api/switch")
def api_switch():
    global _active_instance
    with _lock:
        body = request.get_json(silent=True)
        target = body.get("instance") if body else None
        if target is not None and target not in _instances:
            return jsonify({"error": "instance 必须是 A 或 B"}), 400
        if target is None or target == _active_instance:
            target = "B" if _active_instance == "A" else "A"
        prev = _active_instance
        in_flight = _round["in_flight_id"]
        _active_instance = target
        _new_round(f"实例 {prev} -> {target}")
        # 切换实例本身不动告警、不动档案；告警若在新实例上持续，后续判定沿用原档案
        if in_flight is not None:
            _log("warn", f"切换到实例 {target}，立即开启第 {_round_id} 轮；"
                         f"第 {_round_id - 1} 轮在途抓取 #{in_flight} 晚到将被丢弃")
        else:
            _log("info", f"切换到实例 {target}，立即开启第 {_round_id} 轮，可马上抓取")
        return jsonify({"ok": True, "active_instance": target, "round_id": _round_id})


@app.post("/api/delay")
def api_delay():
    global _pending_delay
    body = request.get_json(silent=True) or {}
    seconds = float(body.get("seconds", 2))
    if not (0 < seconds <= 20):
        return jsonify({"error": "延迟秒数需在 (0, 20] 之间"}), 400
    with _lock:
        _pending_delay = seconds
        _log("info", f"已设置下一次 /metrics 回包延迟 {seconds:g} 秒（一次性）")
        return jsonify({"ok": True, "pending_delay": _pending_delay})


@app.post("/api/fail")
def api_fail():
    global _pending_fail
    with _lock:
        _pending_fail = True
        _log("warn", "已设置下一次 /metrics 回包返回 500（一次性）")
        return jsonify({"ok": True, "pending_fail": True})


@app.post("/api/clear-faults")
def api_clear_faults():
    global _pending_delay, _pending_fail
    with _lock:
        _pending_delay, _pending_fail = 0.0, False
        _log("info", "已清除尚未生效的延迟/失败开关")
        return jsonify({"ok": True})


@app.post("/api/reset")
def api_reset():
    """重置演练台。

    - 未解除的档案统一中断（每份只结束一次），随后落盘；
    - run_id +1：重置后新开的档案只收录本次演练的判定样本；
    - 抬高轮次号并清空抓取记录，任何在途回包回来都会因轮次/记录不匹配被丢弃，
      即使它携带“解除判定”，也无法再结束已经中断的档案（终态保护 + 活动 id 清空）。
    """
    global _alarm_active, _active_instance, _pending_delay, _pending_fail
    global _scrapes, _scrape_seq, _round_id, _run_id
    with _lock:
        ended = _interrupt_open_dossiers_locked("演练重置")
        for inst in _instances.values():
            inst["requests_total"] = 0
            inst["failures_total"] = 0
        _active_instance = "A"
        _alarm_active = False
        _pending_delay, _pending_fail = 0.0, False
        _scrapes = {}
        _scrape_seq = 0
        _run_id += 1
        _round_id = 0
        _new_round("手动重置")
        _persist_dossiers_locked()
        _log("info", f"演练台已重置：计数清零、告警清除、回到实例 A 第 1 轮"
                     f"（新演练 run #{_run_id}，{ended} 份档案已中断）")
        return jsonify({"ok": True, "run_id": _run_id, "interrupted_dossiers": ended})


# --------------------------------------------------------------------------
# 告警档案
# --------------------------------------------------------------------------
def _dossier_public(d: dict) -> dict:
    """对外快照（目前结构即存储结构，复制一份避免前端/调用方误改内部对象）。"""
    return dict(d)


@app.get("/api/dossiers")
def api_dossiers():
    with _lock:
        items = [_dossier_public(d) for d in reversed(_dossiers)]
        return jsonify({
            "dossiers": items,
            "active_dossier_id": _active_dossier_id,
            "archive_error": _archive_error,
            "data_dir": DATA_DIR,
            "current_run_id": _run_id,
        })


# --------------------------------------------------------------------------
# 状态快照与页面
# --------------------------------------------------------------------------
def _snapshot_instances():
    return {k: dict(v) for k, v in _instances.items()}


@app.get("/api/state")
def api_state():
    with _lock:
        scrape_list = [_scrapes[k] for k in sorted(_scrapes, reverse=True)]
        return jsonify({
            "active_instance": _active_instance,
            "alarm_active": _alarm_active,
            "threshold": RATE_THRESHOLD,
            "instances": _snapshot_instances(),
            "round": dict(_round),
            "current_round_id": _round_id,
            "current_run_id": _run_id,
            "in_flight": _round["in_flight_id"] is not None,
            "pending_delay": _pending_delay,
            "pending_fail": _pending_fail,
            "scrapes": scrape_list,
            "logs": list(_logs),
            # 存档出错时，实时告警结果与存档错误同时返回，由页面并列展示
            "archive_error": _archive_error,
            "active_dossier_id": _active_dossier_id,
        })


@app.get("/")
def index():
    return render_template("index.html")


@app.get("/archives")
def archives_page():
    return render_template("archives.html")


if __name__ == "__main__":
    # threaded=True：延迟回包期间界面仍可操作（例如切换实例开新轮）
    app.run(host="0.0.0.0", port=PORT, threaded=True)
