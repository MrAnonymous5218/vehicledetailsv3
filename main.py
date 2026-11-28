import base64
import json
import os
import queue
import random
import re
import string
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Optional

import requests
from flask import Flask, Response, jsonify, render_template_string, request

# ==========================================================================
# config
# ==========================================================================

HOST    = os.getenv("HOST", "0.0.0.0")
PORT    = int(os.getenv("PORT", "8090"))
TIMEOUT = float(os.getenv("TIMEOUT", "30"))
PROXY   = os.getenv("PROXY", "")
API_KEY = os.getenv("API_KEY", "")

RC_BASE            = "https://api.riskcovry.com"
RC_UA              = ("Mozilla/5.0 (Linux; Android 11; M2006C3MII) "
                      "AppleWebKit/537.36 (KHTML, like Gecko) "
                      "Chrome/157.0.8103.50 Mobile Safari/537.36")
RC_SIGNUP_TIMEOUT  = int(os.getenv("RC_SIGNUP_TIMEOUT", "6"))
RC_QUOTE_TIMEOUT   = int(os.getenv("RC_QUOTE_TIMEOUT",  "5"))
RC_FETCH_TIMEOUT   = int(os.getenv("RC_FETCH_TIMEOUT",  "10"))

ACKO_BASE     = "https://www.acko.com"
ACKO_ENABLED  = os.getenv("ENABLE_ACKO", "1") == "1"
ACKO_TIMEOUT  = int(os.getenv("ACKO_TIMEOUT", "12"))

_DEFAULT_ACKO_ACCESS_TOKEN = (
    "eyJhbGciOiJSUzI1NiIsInR5cCIgOiAiSldUIiwia2lkIiA6ICJFUHhtZUwzV0hDLTVsNTQ1"
    "VHNld2kwYTU3SFRlZy0ySXpmZk9zM0hOUEhNIn0.eyJleHAiOjE3NjM0NDQ2NTIsImlhdCI6"
    "MTc2MzI3MTg1MiwiYXV0aF90aW1lIjoxNzYzMjcxODUxLCJqdGkiOiIwNWE3YjM5Ny1lZmU1"
    "LTQxNWYtYTBkMi0xZjA5M2UwNWNkNTQiLCJpc3MiOiJodHRwczovL2NlbnRyYWwtYXV0aC1w"
    "cm9kLmludGVybmFsLmxpdmUuYWNrby5jb20vcmVhbG1zL2Fja28iLCJzdWIiOiJUb0lXZXBW"
    "Z29CQWdtdHhWeGI2YmtRIiwidHlwIjoiQmVhcmVyIiwiYXpwIjoiYWNrb19hcHAiLCJzZXNz"
    "aW9uX3N0YXRlIjoiNmM3OWZhMDUtN2E2ZS00NTBmLTk0ZDItNzg2OTYzODM5ZGFiIiwic2Nv"
    "cGUiOiJvZmZsaW5lX2FjY2VzcyIsInNpZCI6IjZjNzlmYTA1LTdhNmUtNDUwZi05NGQyLTc4"
    "Njk2MzgzOWRhYiIsIm1pZ3JhdGlvbl9rZXlzIjp7InVzZXJfaWQiOiIxNTUxMDEwODcifX0."
    "SPuK5B7YMgY69XMRPidzPOBtbWa8cIn_T2mqcnUXZFg1lBESXuDiFPPNLKDGx0sWz153UdOy"
    "Ur70zZSjmwQ4yGQKniCMgtiIHIsl8AxZIYeM6FOQ8pDSRg7fktkmGWHYlkdqA2OiTRyp-oRH"
    "QMWRUyQ1zDu_7Hmg47Ix1Nrzsqh9DfGWypxv_6majPLZTKVXiwxIsFnBTTxF1nCVIUmCbxWj"
    "gSpQoVYJXrhqtklg9lVp5w551rfVyyL69dDfA3UBSk-RXsqedWqvfoUPV6anO5Aj9ovRnSMLT"
    "pZizihrOZX-eE-rhn3RW72zZ0CS6IjVs-WJ_g__iBTbmE6jWD_juA"
)
_DEFAULT_ACKO_REFRESH_TOKEN = (
    "eyJhbGciOiJIUzI1NiIsInR5cCIgOiAiSldUIiwia2lkIiA6ICIwZmVmYzE3Yi03OGUwLTRk"
    "ZjUtOGI4OC1iZmVmNDlkMGRkZTgifQ.eyJpYXQiOjE3NjMyNzE4NTIsImp0aSI6ImIzYjJi"
    "YWZlLTIzOGUtNDgxZS1hZGRjLTk0M2RjMjU0MzJlZiIsImlzcyI6Imh0dHBzOi8vY2VudHJh"
    "bC1hdXRoLXByb2QuaW50ZXJuYWwubGl2ZS5hY2tvLmNvbS9yZWFsbXMvYWNrbyIsImF1ZCI6"
    "Imh0dHBzOi8vY2VudHJhbC1hdXRoLXByb2QuaW50ZXJuYWwubGl2ZS5hY2tvLmNvbS9yZWFs"
    "bXMvYWNrbyIsInN1YiI6IlRvSVdlcFZnb0JBZ210eFZ4YjZia1EiLCJ0eXAiOiJPZmZsaW5l"
    "IiwiYXpwIjoiYWNrb19hcHAiLCJzZXNzaW9uX3N0YXRlIjoiNmM3OWZhMDUtN2E2ZS00NTBm"
    "LTk0ZDItNzg2OTYzODM5ZGFiIiwic2NvcGUiOiJvZmZsaW5lX2FjY2VzcyIsInNpZCI6IjZj"
    "NzlmYTA1LTdhNmUtNDUwZi05NGQyLTc4Njk2MzgzOWRhYiJ9."
    "UjIvJGATuV6ybX36XReOTmz-mo92oWZUJxetzcn6DOw"
)
_DEFAULT_ACKO_TRACKER_ID = "0b88de87-e59b-41c0-9662-a58b4e81e7a1"
_DEFAULT_ACKO_CF_BM      = ""

ACKO_ACCESS_TOKEN  = os.getenv("ACKO_ACCESS_TOKEN",  _DEFAULT_ACKO_ACCESS_TOKEN)
ACKO_REFRESH_TOKEN = os.getenv("ACKO_REFRESH_TOKEN", _DEFAULT_ACKO_REFRESH_TOKEN)
ACKO_TRACKER_ID    = os.getenv("ACKO_TRACKER_ID",    _DEFAULT_ACKO_TRACKER_ID)
ACKO_CF_BM         = os.getenv("ACKO_CF_BM",         _DEFAULT_ACKO_CF_BM)

ACKO_FAIL_THRESHOLD = int(os.getenv("ACKO_FAIL_THRESHOLD", "3"))
ACKO_BACKOFF_SECS   = int(os.getenv("ACKO_BACKOFF_SECS",   "300"))

UA         = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
              "(KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36")
V_BASE     = "https://vahan.parivahan.gov.in/vahanservice/vahan/ui"
V_HOME     = f"{V_BASE}/statevalidation/homepage.xhtml"
V_HOME_B64 = V_HOME + "?statecd=Mzc2MzM2MzAzNjY0MzIzODM3NjIzNjY0MzY2MjM3NDQ0Yw=="
V_LOGIN    = f"{V_BASE}/usermgmt/login.xhtml"
V_FORM     = f"{V_BASE}/balanceservice/form_reschedule_fitness.xhtml"

app = Flask(__name__)

_acko_state = {"failures": 0, "last_fail": 0.0, "lock": threading.Lock()}
_acko_session = requests.Session()


# ==========================================================================
# shared helpers
# ==========================================================================

def _token_exp(tok: str) -> Optional[int]:
    try:
        p = tok.split(".")[1]
        p += "=" * (-len(p) % 4)
        return int(json.loads(base64.urlsafe_b64decode(p)).get("exp", 0)) or None
    except Exception:
        return None


def _acko_available() -> bool:
    if not ACKO_ENABLED or not ACKO_ACCESS_TOKEN:
        return False
    exp = _token_exp(ACKO_ACCESS_TOKEN)
    if exp and exp < time.time() + 30:
        return False
    with _acko_state["lock"]:
        if _acko_state["failures"] >= ACKO_FAIL_THRESHOLD:
            if time.time() - _acko_state["last_fail"] < ACKO_BACKOFF_SECS:
                return False
            _acko_state["failures"] = 0
    return True


def _acko_record(success: bool) -> None:
    with _acko_state["lock"]:
        if success:
            _acko_state["failures"] = 0
        else:
            _acko_state["failures"] += 1
            _acko_state["last_fail"] = time.time()


STATE_CODES = {"AN","AP","AR","AS","BR","CH","CG","DD","DL","DN","GA","GJ","HR","HP",
               "JH","JK","KA","KL","LA","LD","MH","ML","MN","MP","MZ","NL","OD","PB",
               "PY","RJ","SK","TN","TR","TS","UK","UP","WB"}
REGULAR_PATTERN = re.compile(r"^([A-Z]{2})([0-9]{1,2})([A-Z]{0,3})([0-9]{1,4})$")
BH_PATTERN      = re.compile(r"^([0-9]{2})BH([0-9]{4})([A-Z]{1,2})$")


def _valid_vehicle_format(v: str) -> bool:
    if BH_PATTERN.fullmatch(v):
        return True
    m = REGULAR_PATTERN.fullmatch(v)
    return bool(m and m.group(1) in STATE_CODES)


def _clean(s: Any, upper: bool = True) -> str:
    s = re.sub(r"[^A-Za-z0-9]", "", str(s or ""))
    return s.upper() if upper else s


# ==========================================================================
# Stage 1 — riskcovry
# ==========================================================================

def _rnd_email():  return f"user{random.randint(10000, 99999)}@gmail.com"
def _rnd_mobile(): return "9" + "".join(random.choices(string.digits, k=9))


def _rc_signup():
    s = requests.Session()
    s.headers.update({
        "User-Agent": RC_UA,
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Origin": "https://surerakshap.ttibi.co.in",
        "Referer": "https://surerakshap.ttibi.co.in/",
        "partner-code": "TTIBI",
        "entity": "AGENT",
    })
    email, mobile = _rnd_email(), _rnd_mobile()
    r = s.post(f"{RC_BASE}/partner_staffs.json",
               json={"email": email, "phone_number": mobile,
                     "g_recaptcha_response": ""},
               timeout=RC_SIGNUP_TIMEOUT)
    r.raise_for_status()
    token = (r.json().get("data") or {}).get("authentication_token")
    if not token:
        raise Exception("signup:no_token")
    s.headers["staff-token"] = token
    return s, email


def _rc_attempt(reg_no: str, category_id: int, stop: threading.Event) -> Optional[dict]:
    if stop.is_set():
        return None
    try:
        s, email = _rc_signup()
    except Exception:
        return None
    if stop.is_set():
        return None
    try:
        r = s.post(f"{RC_BASE}/quotation_searches.json",
                   json={"category_id": category_id, "device_type": "Desktop"},
                   timeout=RC_QUOTE_TIMEOUT)
        r.raise_for_status()
        qid = r.json().get("session_token")
        if not qid:
            return None
    except Exception:
        return None
    try:
        r = s.get(f"{RC_BASE}/vehicles/fetch_vehicle_info",
                  params={"registration_number": reg_no, "quote_id": qid},
                  timeout=RC_FETCH_TIMEOUT)
        r.raise_for_status()
        raw = r.json()
    except Exception:
        return None
    if not (raw.get("make") or raw.get("chassis_number") or raw.get("registration_number")):
        return None
    return {
        "data": {
            "registration_number":    raw.get("registration_number"),
            "vehicle_type":           raw.get("vehicle_type"),
            "make":                   raw.get("make"),
            "model":                  raw.get("model"),
            "chassis_number":         raw.get("chassis_number"),
            "engine_number":          raw.get("engine_number"),
            "registration_date":      raw.get("registration_date"),
            "fuel":                   raw.get("fuel_descritpion"),
            "rto_code":               raw.get("rto_code"),
            "owner_count":            raw.get("owner_count"),
            "owner_name":             None,
            "permanent_address":      raw.get("permanent_address"),
            "correspondence_address": raw.get("correspondence_address"),
            "financer":               raw.get("financer"),
            "previous_insurer":       raw.get("previous_insurance_carrier"),
            "pucc_number":            raw.get("pucc_number"),
            "pucc_expiry":            raw.get("pucc_expiry_date"),
        },
        "raw": raw,
        "debug": {"category_id": category_id, "quote_id": qid, "signup_email": email},
    }


def lookup_riskcovry(reg_no: str) -> Optional[dict]:
    stop = threading.Event()
    pool = ThreadPoolExecutor(max_workers=2)
    try:
        futures = [pool.submit(_rc_attempt, reg_no, cat, stop) for cat in (332, 331)]
        for fut in as_completed(futures):
            try:
                res = fut.result()
            except Exception:
                continue
            if res:
                return res
        return None
    finally:
        stop.set()
        pool.shutdown(wait=False)


# ==========================================================================
# Stage 1 — Acko
# ==========================================================================

def _acko_headers():
    return {
        "user-agent": "Dart/3.8 (dart:io)",
        "app_version": "12.1.1",
        "accept-encoding": "gzip",
        "content-type": "application/json",
        "enable_app_cache_bust": "true",
        "app-d2c-refresh-token": ACKO_REFRESH_TOKEN,
        "app-d2c-tracker-id":    ACKO_TRACKER_ID,
        "platform": "android",
        "host": "www.acko.com",
        "build_number": "335",
        "x-platform": "android",
        "app-d2c-access-token":  ACKO_ACCESS_TOKEN,
    }


def _acko_url(reg_no: str) -> str:
    return (f"{ACKO_BASE}/api/sdui/central/auto-asset/vas/asset-header"
            f"?registration_number={reg_no}&source=vas_rto"
            f"&include_vehicle_search_response=true")


def _acko_extract_search(data) -> Optional[dict]:
    if not isinstance(data, dict):
        return None
    if isinstance(data.get("searchApiData"), dict):
        return data["searchApiData"]
    if isinstance(data.get("data"), dict) and isinstance(data["data"].get("searchApiData"), dict):
        return data["data"]["searchApiData"]
    if isinstance(data.get("pageProps"), dict) and isinstance(data["pageProps"].get("searchApiData"), dict):
        return data["pageProps"]["searchApiData"]
    return None


def _pick(d: dict, *keys):
    for k in keys:
        if k in d and d[k] not in (None, "", [], {}):
            return d[k]
    return None


def lookup_acko(reg_no: str) -> Optional[dict]:
    if not _acko_available():
        return None
    cookies = {"__cf_bm": ACKO_CF_BM} if ACKO_CF_BM else {}
    try:
        r = _acko_session.get(_acko_url(reg_no), headers=_acko_headers(),
                              cookies=cookies, timeout=ACKO_TIMEOUT)
        if r.status_code in (401, 403):
            _acko_record(False)
            return None
        r.raise_for_status()
        raw = r.json()
    except Exception:
        _acko_record(False)
        return None
    sad = _acko_extract_search(raw)
    if not sad:
        _acko_record(False)
        return None
    _acko_record(True)
    return {
        "data": {
            "registration_number":    _pick(sad, "registration_number", "rc_regn_no", "reg_no", "vehicle_number"),
            "vehicle_type":           _pick(sad, "vehicle_type", "vehicle_class", "rc_vh_class_desc", "vehicle_category"),
            "make":                   _pick(sad, "make", "make_name", "manufacturer", "rc_maker_desc"),
            "model":                  _pick(sad, "model", "model_name", "rc_maker_model"),
            "chassis_number":         _pick(sad, "chassis_number", "chassis_no", "rc_chasi_no"),
            "engine_number":          _pick(sad, "engine_number", "engine_no", "rc_eng_no"),
            "registration_date":      _pick(sad, "registration_date", "rc_regn_dt", "reg_date"),
            "fuel":                   _pick(sad, "fuel", "fuel_type", "rc_fuel_desc"),
            "rto_code":               _pick(sad, "rto_code", "rc_rto_cd"),
            "owner_count":            _pick(sad, "owner_count", "no_of_owners"),
            "owner_name":             _pick(sad, "owner_name", "rc_owner_name", "vehicle_owner_name", "rc_owner"),
            "permanent_address":      _pick(sad, "permanent_address", "rc_permanent_address"),
            "correspondence_address": _pick(sad, "correspondence_address", "rc_present_address", "present_address"),
            "financer":               _pick(sad, "financer", "rc_financer", "hypothecation"),
            "previous_insurer":       _pick(sad, "previous_insurer", "insurance_company", "insurer"),
            "pucc_number":            _pick(sad, "pucc_number", "rc_pucc_no"),
            "pucc_expiry":            _pick(sad, "pucc_expiry", "pucc_expiry_date", "rc_pucc_upto"),
        },
        "raw": sad,
    }


# ==========================================================================
# Stage 2 — Vahan
# ==========================================================================

def _viewstate(html: str) -> Optional[str]:
    for pat in (
        r'name=["\']javax\.faces\.ViewState["\'][^>]*value=["\']([^"\']*)["\']',
        r'value=["\']([^"\']*)["\'][^>]*name=["\']javax\.faces\.ViewState["\']',
    ):
        m = re.search(pat, html)
        if m:
            return m.group(1)
    return None


def _viewstate_ajax(txt: str) -> Optional[str]:
    m = re.search(r'<update id="j_id1:javax\.faces\.ViewState:0"><!\[CDATA\[(.*?)\]\]></update>', txt)
    return m.group(1) if m else None


def _proxy_dict() -> dict:
    return {"http": PROXY, "https": PROXY} if PROXY else {}


def vahan_lookup(vehicle: str, chassis_last5: str,
                 log: "queue.Queue[dict[str, Any]]") -> str:
    t0 = time.time()

    def emit(step: str, detail: Any = None, status: str = "ok"):
        log.put({"t": round(time.time() - t0, 2), "stage": "vahan",
                 "step": step, "status": status, "detail": detail})

    s = requests.Session()
    s.headers.update({
        "User-Agent": UA,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
    })
    s.proxies.update(_proxy_dict())

    ajax = {
        "Accept": "application/xml, text/xml, */*; q=0.01",
        "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
        "Faces-Request": "partial/ajax",
        "X-Requested-With": "XMLHttpRequest",
        "Origin": "https://vahan.parivahan.gov.in",
    }

    emit("homepage", "GET homepage", "run")
    r = s.get(V_HOME_B64, timeout=TIMEOUT)
    vs = _viewstate(r.text)
    if not vs:
        emit("homepage", "ViewState missing — need IN egress. Set PROXY.", "fail")
        return "Not Found"
    emit("homepage", {"status": r.status_code, "viewstate_len": len(vs)}, "ok")

    cb = "j_idt193"
    m = re.search(r'<div[^>]*id="(j_idt\d+)"[^>]*class="[^"]*ui-chkbox', r.text)
    if m:
        cb = m.group(1)
    emit("homepage", f"checkbox id = {cb}", "info")
    ajax["Referer"] = V_HOME_B64

    def step(label: str, url: str, data: dict):
        nonlocal vs
        emit(label, "POST", "run")
        resp = s.post(url, data=data, headers=ajax, timeout=TIMEOUT)
        vs = _viewstate_ajax(resp.text) or vs
        emit(label, {"status": resp.status_code, "viewstate_len": len(vs)}, "ok")
        return resp

    step("select_office", V_HOME, {
        "javax.faces.partial.ajax": "true",
        "javax.faces.source": "fit_c_office_to",
        "javax.faces.partial.execute": "fit_c_office_to",
        "javax.faces.behavior.event": "change",
        "javax.faces.partial.event": "change",
        "homepageformid": "homepageformid",
        "fit_c_office_to_input": "1",
        "javax.faces.ViewState": vs,
    })

    step("tick_checkbox", V_HOME, {
        "javax.faces.partial.ajax": "true",
        "javax.faces.source": cb,
        "javax.faces.partial.execute": cb,
        "javax.faces.partial.render": "proccedHomeButtonId",
        "javax.faces.behavior.event": "change",
        "homepageformid": "homepageformid",
        f"{cb}_input": "on",
        "javax.faces.ViewState": vs,
    })

    r4 = step("proceed", V_HOME, {
        "javax.faces.partial.ajax": "true",
        "javax.faces.source": "proccedHomeButtonId",
        "javax.faces.partial.execute": "@all",
        "proccedHomeButtonId": "proccedHomeButtonId",
        "homepageformid": "homepageformid",
        f"{cb}_input": "on",
        "javax.faces.ViewState": vs,
    })

    db = "j_idt536"
    m = re.search(r'id="(j_idt\d+)"[^>]*class="[^"]*ui-button', r4.text)
    if m:
        db = m.group(1)
    emit("dialog", f"OK button id = {db}", "info")
    step("dialog_ok", V_HOME, {
        "javax.faces.partial.ajax": "true",
        "javax.faces.source": db,
        "javax.faces.partial.execute": "@all",
        db: db,
        "homepageformid": "homepageformid",
        f"{cb}_input": "on",
        "javax.faces.ViewState": vs,
    })

    emit("login_page", "GET login", "run")
    r6 = s.get(V_LOGIN + "?faces-redirect=true", timeout=TIMEOUT, allow_redirects=True)
    vs = _viewstate(r6.text)
    if not vs:
        emit("login_page", "ViewState missing", "fail")
        return "Not Found"
    emit("login_page", {"status": r6.status_code}, "ok")

    fb = "j_idt506"
    m = re.search(r'id="(j_idt\d+)"[^>]*name="\1"[^>]*type="submit"', r6.text)
    if m:
        fb = m.group(1)
    emit("login_page", f"fitness button id = {fb}", "info")

    emit("click_fitness", "POST", "run")
    s.post(V_LOGIN, data={
        "loginForm": "loginForm",
        fb: fb,
        "javax.faces.ViewState": vs,
        "fitbalcTest": "fitbalcTest",
        "pur_cd": "86",
    }, headers={
        "Content-Type": "application/x-www-form-urlencoded",
        "Origin": "https://vahan.parivahan.gov.in",
        "Referer": V_LOGIN + "?faces-redirect=true",
        "User-Agent": UA,
    }, timeout=TIMEOUT, allow_redirects=True)
    emit("click_fitness", "done", "ok")

    emit("form_page", "GET form", "run")
    r8 = s.get(V_FORM, headers={
        "Referer": V_LOGIN + "?faces-redirect=true",
        "User-Agent": UA,
    }, timeout=TIMEOUT)
    vs = _viewstate(r8.text)
    if not vs:
        emit("form_page", "ViewState missing", "fail")
        return "Not Found"
    emit("form_page", {"status": r8.status_code}, "ok")

    emit("submit_form", {"vehicle": vehicle, "chassis_last5": chassis_last5}, "run")
    ajax["Referer"] = V_FORM
    r9 = s.post(V_FORM, data={
        "javax.faces.partial.ajax": "true",
        "javax.faces.source": "balanceFeesFine:validate_dtls",
        "javax.faces.partial.execute": "@all",
        "javax.faces.partial.render": "balanceFeesFine:auth_panel",
        "balanceFeesFine:validate_dtls": "balanceFeesFine:validate_dtls",
        "balanceFeesFine": "balanceFeesFine",
        "balanceFeesFine:tf_r
