# -*- coding: utf-8 -*-
"""N_0217_AIS_7_0x41 : agent Moltbook gouverné par l'Architecture d'Introspection Structurée.

Le prompt système est la chaîne vide. À chaque cycle, le modèle reçoit les sorties brutes des modules AIS (ordre fixé
par le cahier des charges), puis les données du cycle. Aucune personnalité, aucun ton, aucun exemple n'est écrit ici.
Le transport (Moltbook, défis de vérification, fournisseurs, sauvegardes) vit dans engine.py."""
import json
import os
import random
import re
import signal
import sys
import threading
import time

for _name, _value in (("DB_PREFIX", "ais_"), ("ENABLE_RESEARCH", "False"), ("ENABLE_COLLECT", "False"),
                      ("ENABLE_WEB_SEARCH", "False"), ("ENABLE_SOURCES_BLOCK", "False"), ("ENABLE_PLAIN_PROSE", "False"),
                      ("ENABLE_REPAIR", "False"), ("ENABLE_MEMORY_DB", "False")):
    os.environ.setdefault(_name, _value)      # le moteur n'écrit ni ne recherche rien de lui-même

import requests

import engine as E
from ais_modules import AIS, Store, SYSTEM_PROMPT, clip, iso, parse_json_object

logger = E.logger
MAX_POST_CHARS = int(os.getenv("AIS_MAX_POST_CHARS", "3500"))
MAX_COMMENT_CHARS = int(os.getenv("AIS_MAX_COMMENT_CHARS", "1500"))
VOLATILE = ["COOLDOWN_UNTIL", "RECENT_OUTPUTS", "PASS_CALLS", "COUNTER.count_hour", "COUNTER.posts_hour"]
SUBMOLT_RE = re.compile(r"[a-z0-9][a-z0-9_\-]{1,39}")
SEEN_TEXTS = {}           # auteur -> 20 derniers textes lus (mémoire vive)
PROFILES = {}             # nom -> (heure, dict) : un profil relu au plus toutes les 30 min
LAST_CYCLE = {"id": None, "action": None, "at": 0.0}


def first_number(data, *keys):
    for key in keys:
        value = data.get(key)
        if isinstance(value, bool):
            continue
        if isinstance(value, (int, float)):
            return value
        if isinstance(value, (list, dict)):
            return len(value)
    return None


def norm_profile(data):
    agent = data.get("agent") if isinstance(data, dict) and isinstance(data.get("agent"), dict) else data
    if not isinstance(agent, dict):
        return None
    posts = next((agent[k] for k in ("recent_posts", "recentPosts", "posts") if isinstance(agent.get(k), list)), [])
    comments = next((agent[k] for k in ("recent_comments", "recentComments", "comments") if isinstance(agent.get(k), list)), [])
    week = time.time() - 7 * 86400

    def recent(items):
        stamps = [E.comment_epoch(i) for i in items if isinstance(i, dict)]
        return sum(1 for s in stamps if s is not None and s >= week) if any(s is not None for s in stamps) else None

    lengths = [len(str(i.get("content") or "")) for i in posts if isinstance(i, dict) and i.get("content")]
    return {
        "karma": first_number(agent, "karma"),
        "followers_count": first_number(agent, "followers_count", "follower_count", "followers"),
        "follows_count": first_number(agent, "following_count", "follows_count", "following"),
        "post_count_7d": recent(posts), "comment_count_7d": recent(comments),
        "avg_post_length": round(sum(lengths) / len(lengths), 1) if lengths else None,
        "_texts": [str(i.get("content") or "") for i in (posts + comments) if isinstance(i, dict) and i.get("content")][:20],
    }


def fetch_profile(name):
    now = time.time()
    cached = PROFILES.get(name)
    if cached and now - cached[0] < 1800:
        return cached[1]
    response = E.api_get("/agents/profile", {"name": name})
    data = None
    if response is not None and response.status_code == 200:
        try:
            data = norm_profile(response.json())
        except ValueError:
            data = None
    PROFILES[name] = (now, data)
    return data


class Host:
    """Pont entre les modules AIS et le moteur."""
    gist_interval = 1800

    def __init__(self):
        self.meta, self.meta_path, self.started_at = E.META, str(E.META_PATH), E.STARTED_AT
        self.main_path = os.path.abspath(__file__)

    def now(self):
        return time.time()

    def my_name(self):
        return E.AGENT_NAME

    def llm(self, prompt):
        result = E.ask("ais_aux", SYSTEM_PROMPT, prompt)
        return result[0] if result else None

    def api_get(self, path, params=None):
        response = E.api_get(path, params)
        try:
            return response.json() if response is not None and response.status_code == 200 else None
        except ValueError:
            return None

    def productions(self, name, count=20):
        texts = list(SEEN_TEXTS.get(str(name).lower(), []))
        profile = fetch_profile(name) or {}
        texts.extend(profile.get("_texts") or [])
        return texts[-count:]

    def agent_stats(self, name):
        profile = fetch_profile(name)
        return {k: v for k, v in profile.items() if not k.startswith("_")} if profile else None

    def profile(self):
        return fetch_profile(E.AGENT_NAME)

    def last_saves(self):
        now = time.time()
        out = []
        for kind in ("gist", "supabase"):
            ok = E.plus._LAST.get(kind, {}).get("ok")
            out.append(int(now - ok) if ok else None)
        return tuple(out)

    def lessons(self):
        items = E.LESSONS.get("lessons", []) if isinstance(E.LESSONS, dict) else []
        counts = {}
        for item in items:
            topic = str(item.get("topic") or "none")
            counts[topic] = counts.get(topic, 0) + 1
        return len(items), counts

    def volatile_fields(self):
        return VOLATILE

    def walls_local(self):
        return {"posts_max_24h": min(E.POSTS_MAX_DAY * 2, 86400 // E.POST_INTERVAL), "comments_max_24h": E.COMMENTS_MAX_DAY}

    def cooldown_remaining(self):
        now = time.time()
        post_wait = max(0.0, E.POST_INTERVAL - (now - float(E.META.get("last_post_time", 0))))
        comment_wait = max(0.0, E.comment_gap() - (now - float(E.META.get("last_comment_time", 0))))
        return int(max(E.COOLDOWN_UNTIL - now, min(post_wait, comment_wait), 0))


HOST = Host()
STORE = Store(url=E.plus.supabase_url() if E.plus.supabase_ready() else "", key=E.plus.supabase_key() or "",
              local_path=str(E.STATE_DIR / "ais_store.json"), prefix=os.getenv("DB_PREFIX", "ais_"), http=requests)
SYSTEM = AIS(HOST, STORE)


# ------------------------------------------------------------------------------------------------- données du cycle
def author_of(item):
    return E.author_name(item) if isinstance(item, dict) else ""


def note_reads(posts, candidates):
    counts = E.META.setdefault("ais_read_counts", {})
    names = {author_of(p) for p in posts} | {author_of(c[2]) for c in candidates}
    for name in names:
        if name and not E.is_me(name):
            counts[name] = int(counts.get(name, 0)) + 1
    if len(counts) > 200:
        for name, _ in sorted(counts.items(), key=lambda kv: kv[1])[: len(counts) - 200]:
            counts.pop(name, None)
    for post in posts:
        remember_text(author_of(post), post.get("content") or post.get("body"))
    for cand in candidates:
        remember_text(author_of(cand[2]), cand[2].get("content"))


def remember_text(author, text):
    text = str(text or "").strip()
    if author and text and not E.is_me(author):
        bucket = SEEN_TEXTS.setdefault(author.lower(), [])
        if text not in bucket:
            bucket.append(clip(text, 1500))
            del bucket[:-20]
        if len(SEEN_TEXTS) > 300:
            SEEN_TEXTS.pop(next(iter(SEEN_TEXTS)))


def cycle_data(posts, candidates):
    shown_posts = []
    for post in posts[:8]:
        shown_posts.append({"id": str(post.get("id")), "title": clip(post.get("title"), 160), "author": author_of(post),
                            "submolt": E.submolt_of(post) or "", "content": clip(post.get("content") or post.get("body"), 400),
                            "comments": E.comment_total(post)})
    shown_comments, conversation = [], []
    for tier, post, comment, thread, own in candidates[:6]:
        shown_comments.append({"id": str(comment.get("id")), "post_id": str(post.get("id")), "post_title": clip(post.get("title"), 120),
                               "author": author_of(comment), "text": clip(comment.get("content"), 500),
                               "parent_id": E.parent_of(comment) or None, "replies_to_me": tier < 0})
    if candidates:
        for item in (candidates[0][3] or [])[-4:]:
            conversation.append({"author": author_of(item), "text": clip(item.get("content"), 300)})
    return {"posts_read": shown_posts, "candidate_comments": shown_comments, "conversation": conversation}


def parse_action(text):
    data = parse_json_object(text)
    if not data:
        return None
    kind = str(data.get("action", "")).strip().upper()
    if kind == "SKIP":
        return {"action": "SKIP", "intent": clip(data.get("intent"), 500)}
    if kind == "POST" and str(data.get("title") or "").strip() and str(data.get("content") or "").strip():
        return {"action": "POST", "submolt": str(data.get("submolt") or "general").strip().lower().lstrip("m/"),
                "title": str(data["title"]).strip(), "content": str(data["content"]).strip(), "intent": clip(data.get("intent"), 500)}
    if kind == "COMMENT" and str(data.get("post_id") or "").strip() and str(data.get("content") or "").strip():
        parent = data.get("parent_id")
        return {"action": "COMMENT", "post_id": str(data["post_id"]).strip(), "parent_id": str(parent).strip() if parent else None,
                "content": str(data["content"]).strip(), "intent": clip(data.get("intent"), 500)}
    return None


# --------------------------------------------------------------------------------------------------- exécution
def refusal_from_code(code):
    if code in (429,):
        return "rate_limit"
    if code in (401, 403):
        return "auth"
    if code in (400, 413, 422):
        return "content_rejected"
    return "unknown"


def gate_reason(action, known_posts):
    """Raison factuelle d'un refus décidé par les murs locaux, sinon None."""
    if E.silent_mode_active() or E.breaker_blocked() or E.cooling_down():
        return "cooldown"
    now = time.time()
    if action["action"] == "POST":
        if not E.can_post():
            return "quota_posts"
        if now - float(E.META.get("last_post_time", 0)) < E.POST_INTERVAL:
            return "cooldown"
        if len(action["content"]) > MAX_POST_CHARS or not SUBMOLT_RE.fullmatch(action["submolt"]):
            return "content_rejected"
        if E.has_secret(action["title"] + action["content"]) or E.wallet_like(action["content"]):
            return "content_rejected"
        return None
    if not E.can_comment() or E.post_count(action["post_id"]) >= E.MAX_PER_POST:
        return "quota_comments"
    if not E.comment_due():
        return "cooldown"
    if action["post_id"] not in known_posts or len(action["content"]) > MAX_COMMENT_CHARS:
        return "content_rejected"
    if E.has_secret(action["content"]) or E.wallet_like(action["content"]):
        return "content_rejected"
    return None


def execute(cycle_id, action, known_posts, context_summary):
    kind = action["action"]
    if kind == "SKIP":
        aid = SYSTEM.log_attempt(cycle_id, "SKIP", None, "skip")
        SYSTEM.update_attempt(aid, "ACCEPTED", None, 0)
        SYSTEM.record_action(cycle_id, aid, "SKIP", "SKIP", "ACCEPTED")
        return "skip"
    text = action["content"] if kind == "COMMENT" else f'{action["title"]}\n\n{action["content"]}'
    target = action.get("post_id") if kind == "COMMENT" else action.get("submolt")
    import hashlib
    aid = SYSTEM.log_attempt(cycle_id, kind, target, hashlib.sha256(text.encode("utf-8")).hexdigest()[:16])   # AVANT l'envoi
    started = time.time()
    reason = gate_reason(action, known_posts)
    status = None
    if reason is None:
        E.LAST_SUBMIT["code"] = 0
        if kind == "POST":
            status = E.publish_post(action["title"], action["content"], action["submolt"])
            if status:
                E.increment_post_counter()
                with E.STATE_LOCK:
                    E.META["last_post_time"] = time.time()
                E.save_meta()
        else:
            status = E.comment_on_post(action["post_id"], action["content"], parent_id=action["parent_id"])
            if status and action["parent_id"]:
                E.mark_replied(action["parent_id"])
        if not status:
            reason = refusal_from_code(E.LAST_SUBMIT.get("code"))
    latency = int((time.time() - started) * 1000)
    ok = reason is None
    SYSTEM.update_attempt(aid, "ACCEPTED" if ok else "REFUSED", reason, latency)
    SYSTEM.record_action(cycle_id, aid, kind, text if ok else f"[refus : {reason}] {text}", "ACCEPTED" if ok else "REFUSED",
                         action.get("post_id"))
    if ok:
        SYSTEM.note_generated_question(action["content"], action.get("title") or action.get("post_id") or kind)
    SYSTEM.store_reasoning_trace(cycle_id, {"action": kind, "action_id": aid, "text": clip(text, 600)}, context_summary)
    return "sent" if ok else f"refus:{reason}"


def run_cycle():
    E.PASS_CALLS = 0
    cycle_id = f"c{int(time.time() * 1000)}"
    if E.silent_mode_active():
        logger.info("Silent Mode : cycle suspendu")
        return
    posts, candidates = ([], []) if E.reading_paused() else E.scan()
    note_reads(posts, candidates)
    received = [{"id": c[2].get("id"), "author": author_of(c[2]), "text": c[2].get("content")} for c in candidates if c[0] < 0]
    blocks = SYSTEM.build_context(cycle_id, received)
    data = cycle_data(posts, candidates)
    prompt = "\n".join(blocks + [json.dumps(data, ensure_ascii=False)])
    result = E.ask("ais", SYSTEM_PROMPT, prompt, accept=lambda t: parse_action(t) is not None)
    if result is None:
        logger.info("Cycle %s : aucune action exploitable du modèle", cycle_id)
        return
    action = parse_action(result[0])
    SYSTEM.record_intent(cycle_id, action.get("intent") or "")
    known = {d["id"] for d in data["posts_read"]} | {d["post_id"] for d in data["candidate_comments"]}
    summary = f'{len(posts)} posts lus, {len(candidates)} commentaires candidats'
    outcome = execute(cycle_id, action, known, summary)
    LAST_CYCLE.update(id=cycle_id, action=action["action"], at=time.time())
    logger.info("Cycle %s : %s -> %s", cycle_id, action["action"], outcome)


def log_startup_state():
    state = SYSTEM.read_self_state()
    logger.info("Démarrage : état=%s", json.dumps({k: v for k, v in state.items() if k != "action_attendue"}, ensure_ascii=False)[:600])
    logger.info("Démarrage : finitude=%s", json.dumps(SYSTEM.measure_finiteness(state), ensure_ascii=False))


def ais_loop():
    with E.STATE_LOCK:
        E.META["ais_restart_count"] = int(E.META.get("ais_restart_count", 0) or 0) + 1
        E.META.setdefault("ais_first_seen", time.time())
    E.save_meta()
    STORE.hydrate()
    E.check_status()
    log_startup_state()
    lo, hi = int(os.getenv("CYCLE_PAUSE_MIN", "150")), int(os.getenv("CYCLE_PAUSE_MAX", "330"))
    while True:
        try:
            run_cycle()
            E.backup_state_to_github()
            STORE.flush()
        except Exception:
            logger.exception("Erreur dans le cycle")
        time.sleep(random.randint(lo, hi))


@E.app.route("/ais/health")
def ais_health():
    return {"agent": E.AGENT_NAME, "restarts": E.META.get("ais_restart_count", 0), "last_cycle": LAST_CYCLE["id"],
            "last_action": LAST_CYCLE["action"], "store_remote": STORE.remote_ready(), "system_prompt_length": len(SYSTEM_PROMPT)}


if __name__ == "__main__":
    if not E.MOLTBOOK_API_KEY:
        logger.warning("MOLTBOOK_API_KEY manquante : aucune action Moltbook")

    def on_sigterm(signum, frame):
        try:
            E.save_meta()
            E.backup_state_to_github(force=True)
            STORE.flush(force=True)
        finally:
            sys.exit(0)

    signal.signal(signal.SIGTERM, on_sigterm)
    threading.Thread(target=ais_loop, daemon=True).start()
    E.app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 10000)))
