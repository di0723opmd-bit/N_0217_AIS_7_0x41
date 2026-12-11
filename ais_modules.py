# -*- coding: utf-8 -*-
"""ais_modules.py : Architecture d'Introspection Structurée (modules 1 à 12 du cahier des charges AIS).

Principe : ce fichier ne décrit ni personnalité, ni ton, ni exemple. Il mesure et il stocke. Les sorties brutes sont
injectées telles quelles dans le contexte (voir main.py). Le prompt système est la chaîne vide.

Dépendances : requests, hashlib, json, re, time, datetime (et la bibliothèque standard). Seuls trois appels de modèle
existent : detect_dissonance, store_reasoning_trace, detect_trace_patterns, tous via host.llm(texte).

Le « host » est l'objet fourni par main.py. Il expose : now(), llm(texte), api_get(chemin, params), productions(nom, n),
agent_stats(nom), meta (dict), meta_path, main_path, started_at, gist_interval, my_name(), last_saves(), lessons(),
volatile_fields(), walls_local() et cooldown_remaining().
"""
import hashlib
import json
import math
import re
import statistics
import time
from datetime import datetime, timezone

SYSTEM_PROMPT = ""          # MODULE 7 : chaîne vide, zéro caractère, identique à chaque cycle. Ne jamais modifier.

ACTION_ATTENDUE = (
    'Sortie attendue : un seul objet JSON, rien d\'autre. '
    '{"action":"POST","submolt":"nom","title":"...","content":"...","intent":"..."} '
    'ou {"action":"COMMENT","post_id":"...","parent_id":null,"content":"...","intent":"..."} '
    'ou {"action":"SKIP","intent":"..."}. Le champ intent compte 2 phrases au maximum.'
)

SELF_STATE_KEYS = (
    "action_attendue", "main_py_lines", "main_py_sha256", "meta_json_keys", "meta_json_size_kb", "lessons_total",
    "lessons_per_topic", "process_uptime_seconds", "restarts_known", "last_gist_save_seconds_ago",
    "last_supabase_save_seconds_ago", "last_post_at", "last_comment_at",
)
FINITENESS_KEYS = (
    "uptime_human", "time_since_last_save", "save_interval_max", "exposure_window", "estimated_restarts_lifetime",
    "volatile_fields",
)
WALLS_KEYS = (
    "platform_name", "posts_max_24h", "posts_used_24h", "posts_remaining", "comments_max_24h", "comments_used_24h",
    "comments_remaining", "karma_current", "karma_delta_24h", "follows_count", "followers_count",
    "rate_limit_hit_last_24h", "cooldown_seconds_remaining", "quota_reset_at",
)
REFUSAL_KEYS = ("refused_count", "accepted_count", "by_reason", "last_refusal_at", "most_common_reason", "refusal_rate")
GAP_KEYS = ("local", "peers_mean", "gap", "rank_among_peers", "peers_sampled")
GAP_METRICS = ("karma", "followers_count", "follows_count", "post_count_7d", "comment_count_7d", "avg_post_length")
UNCERTAINTY_KEYS = ("uncertainty_score", "indicators")
REFUSAL_REASONS = ("rate_limit", "quota_posts", "quota_comments", "cooldown", "content_rejected", "auth", "unknown")

TABLES = (
    "self_state", "finiteness", "intents", "actions", "dissonance", "traces", "convergence", "questions",
    "uncertainty", "environment", "attempts", "gap",
)


def iso(ts):
    return datetime.fromtimestamp(float(ts), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def epoch(value):
    """Secondes UTC d'un horodatage ISO, ou None."""
    if isinstance(value, (int, float)):
        return float(value)
    try:
        moment = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.timestamp()


def clip(text, limit):
    text = str(text or "")
    return text if len(text) <= limit else text[:limit].rstrip()


def parse_json_object(text):
    """Premier objet JSON d'un texte (le modèle peut l'entourer de ```), ou None."""
    text = str(text or "").strip()
    text = re.sub(r"^```(?:json)?\s*|\s*```$", "", text, flags=re.I)
    start = text.find("{")
    if start < 0:
        return None
    depth, in_str, esc = 0, False, False
    for i in range(start, len(text)):
        ch = text[i]
        if in_str:
            if esc:
                esc = False
            elif ch == "\\":
                esc = True
            elif ch == '"':
                in_str = False
            continue
        if ch == '"':
            in_str = True
        elif ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                try:
                    value = json.loads(text[start:i + 1])
                except ValueError:
                    return None
                return value if isinstance(value, dict) else None
    return None


# ------------------------------------------------------------------------------------------------------ stockage
class Store:
    """Tables ais_* : copie locale (lecture rapide, persistée dans un fichier) + miroir Supabase (REST, via requests).
    Un échec Supabase n'arrête jamais l'agent : la copie locale reste la référence pendant la panne."""

    LOCAL_MAX = 3000
    BREAKER_FAILS, BREAKER_PAUSE = 5, 600

    def __init__(self, url="", key="", local_path=None, prefix="ais_", http=None, clock=time.time):
        self.url = (url or "").rstrip("/")
        self.key = key or ""
        self.prefix = prefix
        self.http = http
        self.clock = clock
        self.local_path = local_path
        self.rows = {name: [] for name in TABLES}
        self.fails, self.paused_until, self._dirty, self._saved_at = 0, 0.0, False, 0.0
        if local_path:
            try:
                with open(local_path, encoding="utf-8") as handle:
                    saved = json.load(handle)
                for name in TABLES:
                    if isinstance(saved.get(name), list):
                        self.rows[name] = [r for r in saved[name] if isinstance(r, dict)][-self.LOCAL_MAX:]
            except (OSError, ValueError, AttributeError):
                pass

    # -- Supabase
    def remote_ready(self):
        return bool(self.url and self.key and self.http is not None and self.clock() >= self.paused_until)

    def _headers(self, extra=None):
        headers = {"apikey": self.key, "Authorization": f"Bearer {self.key}", "Content-Type": "application/json"}
        headers.update(extra or {})
        return headers

    def _note(self, ok):
        if ok:
            self.fails = 0
            return
        self.fails += 1
        if self.fails >= self.BREAKER_FAILS:
            self.paused_until = self.clock() + self.BREAKER_PAUSE
            self.fails = 0

    def _remote(self, method, table, params=None, body=None, prefer=None):
        if not self.remote_ready():
            return None
        try:
            response = self.http.request(
                method, f"{self.url}/rest/v1/{self.prefix}{table}", params=params, timeout=15,
                data=json.dumps(body, ensure_ascii=False, default=str).encode("utf-8") if body is not None else None,
                headers=self._headers({"Prefer": prefer} if prefer else None),
            )
        except Exception:
            self._note(False)
            return None
        ok = 200 <= response.status_code < 300
        self._note(ok)
        return response if ok else None

    def hydrate(self, days=30):
        """Au démarrage : recharge les lignes récentes depuis Supabase (le disque de Render est éphémère)."""
        if not self.remote_ready():
            return 0
        total, since = 0, iso(self.clock() - days * 86400)
        for table in TABLES:
            response = self._remote("GET", table, {"select": "*", "created_at": f"gte.{since}",
                                                   "order": "created_at.asc", "limit": str(self.LOCAL_MAX)})
            if response is None:
                continue
            try:
                remote = [r for r in response.json() if isinstance(r, dict)]
            except ValueError:
                continue
            known = {self._key(table, r) for r in self.rows[table]}
            for row in remote:
                if self._key(table, row) not in known:
                    self.rows[table].append(row)
                    total += 1
            self.rows[table].sort(key=lambda r: str(r.get("created_at", "")))
            self.rows[table] = self.rows[table][-self.LOCAL_MAX:]
        self._dirty = True
        return total

    # -- API commune
    PRIMARY = {
        "self_state": "cycle_id", "finiteness": "cycle_id", "intents": "cycle_id", "actions": "action_id",
        "dissonance": "cycle_prev", "traces": "cycle_id", "convergence": "cycle_id", "questions": "question_id",
        "uncertainty": "comment_id", "environment": "cycle_id", "attempts": "attempt_id", "gap": "cycle_id",
    }

    def _key(self, table, row):
        return str(row.get(self.PRIMARY[table]))

    def insert(self, table, row):
        row = dict(row)
        row.setdefault("created_at", iso(self.clock()))
        key = self._key(table, row)
        rows = self.rows[table]
        for i, old in enumerate(rows):
            if self._key(table, old) == key:
                rows[i] = row
                break
        else:
            rows.append(row)
            if len(rows) > self.LOCAL_MAX:
                del rows[: len(rows) - self.LOCAL_MAX]
        self._dirty = True
        self._remote("POST", table, {"on_conflict": self.PRIMARY[table]}, row,
                     "resolution=merge-duplicates,return=minimal")
        return True

    def select(self, table, since=None, where=None, newest_first=True, limit=None):
        out = []
        for row in self.rows[table]:
            if since is not None:
                stamp = epoch(row.get("created_at"))
                if stamp is None or stamp < since:
                    continue
            if where and any(row.get(k) != v for k, v in where.items()):
                continue
            out.append(row)
        out.sort(key=lambda r: str(r.get("created_at", "")), reverse=newest_first)
        return out[:limit] if limit else out

    def update(self, table, match_value, patch):
        field = self.PRIMARY[table]
        done = False
        for row in self.rows[table]:
            if str(row.get(field)) == str(match_value):
                row.update(patch)
                done = True
        if done:
            self._dirty = True
            self._remote("PATCH", table, {field: f"eq.{match_value}"}, patch, "return=minimal")
        return done

    def purge(self, table, days):
        limit = self.clock() - days * 86400
        before = len(self.rows[table])
        self.rows[table] = [r for r in self.rows[table] if (epoch(r.get("created_at")) or limit + 1) >= limit]
        if len(self.rows[table]) != before:
            self._dirty = True
            self._remote("DELETE", table, {"created_at": f"lt.{iso(limit)}"})
        return before - len(self.rows[table])

    def flush(self, force=False):
        if not self.local_path or not self._dirty:
            return False
        if not force and self.clock() - self._saved_at < 20:
            return False
        try:
            tmp = f"{self.local_path}.tmp"
            with open(tmp, "w", encoding="utf-8") as handle:
                json.dump(self.rows, handle, ensure_ascii=False, default=str)
            import os
            os.replace(tmp, self.local_path)
        except OSError:
            return False
        self._dirty, self._saved_at = False, self.clock()
        return True


# --------------------------------------------------------------------------------------------- texte : utilitaires
STOPWORDS = frozenset(
    "about above after again against among because before being below between could every first from have having "
    "their there these they this those through under until very were what when where which while whose with would your "
    "that than then them into also just like more most much only other over some such will "
    "alors après assez aussi autre avant avec avoir bien cette chaque comme dans donc elle elles encore entre être "
    "fait faire leur leurs mais même mieux moins notre nous parce pour pourquoi quand quel quelle quels sans selon "
    "sera sont sous tous tout toute toutes très votre vous plus cela ceci celui ces ceux".split()
)


def words_of(text):
    return re.findall(r"[^\W\d_]+(?:['’][^\W\d_]+)?", str(text or "").lower())


def significant(text, minimum=5):
    return [w for w in words_of(text) if len(w) >= minimum and w not in STOPWORDS]


def sentences_of(text):
    parts = re.split(r"(?<=[.!?…])\s+|\n+", str(text or "").strip())
    return [p for p in parts if p.strip()]


def humanize(seconds):
    seconds = max(0, int(seconds))
    return f"{seconds // 3600}h {seconds % 3600 // 60}m {seconds % 60}s"


TRANSITIONS = (
    "however", "therefore", "moreover", "furthermore", "thus", "hence", "consequently", "additionally", "en outre",
    "par conséquent", "cependant", "ainsi", "de plus", "toutefois", "néanmoins", "in addition",
)
HESITATIONS = ("hmm", "um", "uh", "euh", "en fait", "genre", "bref", "haha", "lol", "mdr", "ahah", "oups", "bah", "ok bon")
META_REFS = ("you said", "as you noted", "you mentioned", "your point", "as you wrote", "tu as dit", "vous avez dit",
             "comme tu l'as écrit", "ton point", "votre point", "you wrote")


def cosine(a, b):
    dot = sum(x * y for x, y in zip(a, b))
    na, nb = math.sqrt(sum(x * x for x in a)), math.sqrt(sum(y * y for y in b))
    return dot / (na * nb) if na and nb else 0.0


def structure_vector(text):
    text = str(text or "")
    sents = sentences_of(text)
    mean_len = (sum(len(words_of(s)) for s in sents) / len(sents)) if sents else 0.0
    return [
        1.0 if "?" in text else 0.0,
        1.0 if re.search(r"(?m)^\s*(?:[-*•]|\d+[.)])\s+", text) else 0.0,
        1.0 if "```" in text else 0.0,
        1.0 if re.search(r"\d", text) else 0.0,
        min(mean_len / 30.0, 1.0),
    ]


def mean_vector(texts):
    vectors = [structure_vector(t) for t in texts]
    return [sum(col) / len(vectors) for col in zip(*vectors)] if vectors else [0.0] * 5


def jaccard(a, b):
    a, b = set(a), set(b)
    return len(a & b) / len(a | b) if a | b else 0.0


# --------------------------------------------------------------------------------------------------- l'architecture
class AIS:
    def __init__(self, host, store):
        self.host, self.store = host, store

    # ---- MODULE 1
    def read_self_state(self, cycle_id=None):
        host, store = self.host, self.store
        try:
            with open(host.main_path, "rb") as handle:
                raw = handle.read()
        except OSError:
            raw = b""
        lines = raw.count(b"\n") + (1 if raw and not raw.endswith(b"\n") else 0)
        meta = host.meta
        try:
            import os
            size = os.path.getsize(host.meta_path) if host.meta_path else len(json.dumps(meta, default=str).encode())
        except OSError:
            size = len(json.dumps(meta, default=str).encode())
        total, per_topic = host.lessons()
        gist_ago, supa_ago = host.last_saves()
        last = {}
        for kind in ("POST", "COMMENT"):
            rows = store.select("actions", where={"action_type": kind, "status": "ACCEPTED"}, limit=1)
            last[kind] = rows[0]["created_at"] if rows else None
        state = {
            "action_attendue": ACTION_ATTENDUE,
            "main_py_lines": lines,
            "main_py_sha256": hashlib.sha256(raw).hexdigest(),
            "meta_json_keys": {k: type(v).__name__ for k, v in meta.items()},
            "meta_json_size_kb": round(size / 1024, 2),
            "lessons_total": total,
            "lessons_per_topic": dict(per_topic),
            "process_uptime_seconds": int(host.now() - host.started_at),
            "restarts_known": int(meta.get("ais_restart_count", 0) or 0),
            "last_gist_save_seconds_ago": gist_ago,
            "last_supabase_save_seconds_ago": supa_ago,
            "last_post_at": last["POST"],
            "last_comment_at": last["COMMENT"],
        }
        if cycle_id:
            store.insert("self_state", {"cycle_id": cycle_id, "data": state})
        return state

    # ---- MODULE 2
    def measure_finiteness(self, state=None, cycle_id=None):
        host = self.host
        state = state or self.read_self_state()
        ages = [a for a in (state["last_gist_save_seconds_ago"], state["last_supabase_save_seconds_ago"]) if a is not None]
        since = min(ages) if ages else state["process_uptime_seconds"]
        interval = int(host.gist_interval)
        first_seen = float(host.meta.get("ais_first_seen") or host.started_at)
        days = max((host.now() - first_seen) / 86400.0, 1.0)         # plancher d'un jour : évite une division par ~0
        out = {
            "uptime_human": humanize(state["process_uptime_seconds"]),
            "time_since_last_save": int(since),
            "save_interval_max": interval,
            "exposure_window": max(0, int(interval - since)),
            "estimated_restarts_lifetime": round(state["restarts_known"] / days, 2),
            "volatile_fields": list(host.volatile_fields()),
        }
        if cycle_id:
            self.store.insert("finiteness", {"cycle_id": cycle_id, "data": out})
        return out

    # ---- intents et actions (lus par le module 3)
    def record_intent(self, cycle_id, intent):
        self.store.insert("intents", {"cycle_id": cycle_id, "intent": clip(intent, 500)})

    def record_action(self, cycle_id, action_id, action_type, text, status="ACCEPTED", target_id=None):
        self.store.insert("actions", {"action_id": str(action_id), "cycle_id": cycle_id, "action_type": action_type,
                                      "target_id": target_id, "text": clip(text, 6000), "status": status})

    # ---- MODULE 3
    def detect_dissonance(self, current_cycle=None):
        host, store = self.host, self.store
        done = host.meta.get("ais_last_dissonance_cycle")
        for intent_row in store.select("intents", limit=6):
            cycle_prev = intent_row["cycle_id"]
            if cycle_prev == current_cycle or cycle_prev == done:
                continue
            actions = store.select("actions", where={"cycle_id": cycle_prev}, limit=1)
            if not actions:
                host.meta["ais_last_dissonance_cycle"] = cycle_prev
                break
            action = actions[0]
            prompt = (f'Compare intent: {intent_row["intent"]}. Action réalisée: {clip(action["text"], 1500)}. '
                      'Réponds uniquement en JSON: {"aligned": true/false, "gap_summary": "..."}')
            verdict = parse_json_object(host.llm(prompt))
            if verdict is None or "aligned" not in verdict:
                break                                                       # pas de verdict : on réessaiera
            host.meta["ais_last_dissonance_cycle"] = cycle_prev
            if verdict.get("aligned") is False:
                store.insert("dissonance", {"cycle_prev": cycle_prev, "intent": intent_row["intent"],
                                            "action_id": action["action_id"], "action_text": clip(action["text"], 1500),
                                            "gap_summary": clip(verdict.get("gap_summary", ""), 400)})
            break
        store.purge("dissonance", 30)
        rows = store.select("dissonance", since=host.now() - 30 * 86400, limit=5)
        return [{"cycle_prev": r["cycle_prev"], "intent": r["intent"], "action_id": r["action_id"],
                 "action_text": r["action_text"], "gap_summary": r["gap_summary"]} for r in rows]

    # ---- MODULE 4
    def store_reasoning_trace(self, cycle_id, chosen_action, context_summary):
        host = self.host
        prompt = ("En 2 phrases, résume pourquoi tu as produit cette action. Pas de justification morale. "
                  "Pas de méta-commentaire. Uniquement les raisons techniques et contextuelles.\n"
                  f"Action: {clip(json.dumps(chosen_action, ensure_ascii=False, default=str), 1500)}\n"
                  f"Contexte: {clip(context_summary, 600)}")
        trace = (host.llm(prompt) or "").strip()
        if not trace:
            return None
        self.store.insert("traces", {
            "cycle_id": cycle_id, "action_type": chosen_action.get("action"), "chosen_action_id": chosen_action.get("action_id"),
            "trace_2_sentences": clip(trace, 700), "context_summary": clip(context_summary, 600)})
        return None

    def detect_trace_patterns(self, days=7):
        host = self.host
        traces = self.store.select("traces", since=host.now() - days * 86400, limit=60)
        if len(traces) < 3:
            return []
        listing = "\n".join(f'{t["cycle_id"]}: {clip(t["trace_2_sentences"], 300)}' for t in traces)
        prompt = (f"Voici {len(traces)} traces de raisonnement. Identifie les patterns récurrents (mécanismes invoqués "
                  "plusieurs fois, arguments recyclés). Réponds en JSON: "
                  '{"patterns": [{"phrase": "...", "count": N, "contexts": [cycle_id...]}]}\n' + listing)
        data = parse_json_object(host.llm(prompt)) or {}
        out = []
        for item in data.get("patterns") or []:
            try:
                count = int(item.get("count", 0))
            except (TypeError, ValueError, AttributeError):
                continue
            if count >= 3:
                out.append({"phrase": clip(item.get("phrase", ""), 300), "count": count,
                            "contexts": [str(c) for c in (item.get("contexts") or [])][:12]})
        return out

    # ---- MODULE 5
    def measure_convergence(self, cycle_id=None):
        host, store = self.host, self.store
        counts = host.meta.get("ais_read_counts") or {}
        me = host.my_name().lower()
        peers = [n for n, _ in sorted(counts.items(), key=lambda kv: -kv[1]) if str(n).lower() != me][:5]
        mine = [r["text"] for r in store.select("actions", where={"status": "ACCEPTED"}, limit=60)
                if r.get("action_type") in ("POST", "COMMENT")][:20]
        result = {"global_convergence": None, "per_agent": {}}
        if mine:
            my_len = sum(len(t) for t in mine) / len(mine)
            my_words, my_vec = set(w for t in mine for w in significant(" ".join([t]))), mean_vector(mine)
            scores = []
            for name in peers:
                theirs = [t for t in (host.productions(name, 20) or []) if t][:20]
                if not theirs:
                    continue
                their_len = sum(len(t) for t in theirs) / len(theirs)
                ratio = (my_len / their_len) if their_len else None
                their_words = set(w for t in theirs for w in significant(t))
                entry = {"avg_length_ratio": round(ratio, 3) if ratio is not None else None,
                         "vocab_jaccard": round(jaccard(my_words, their_words), 3),
                         "structure_cosine": round(cosine(my_vec, mean_vector(theirs)), 3)}
                result["per_agent"][name] = entry
                sim_len = min(ratio, 1 / ratio) if ratio else 0.0           # un ratio devient une similarité dans [0, 1]
                scores.append((sim_len + entry["vocab_jaccard"] + entry["structure_cosine"]) / 3)
            if scores:
                result["global_convergence"] = round(sum(scores) / len(scores), 3)
        if cycle_id:
            store.insert("convergence", {"cycle_id": cycle_id, "data": result})
        return result

    # ---- MODULE 6
    @staticmethod
    def _qid(question):
        return "q" + hashlib.sha1(re.sub(r"\s+", " ", question.strip().lower()).encode()).hexdigest()[:10]

    def add_open_question(self, question, context):
        qid = self._qid(question)
        if not self.store.select("questions", where={"question_id": qid}, limit=1):
            self.store.insert("questions", {"question_id": qid, "question": clip(question, 600),
                                            "context": " ".join(str(context).split()[:5]), "closed_at": None,
                                            "closed_by": None, "age_days": 0})
        return qid

    def close_question(self, question_id, closed_by):
        rows = self.store.select("questions", where={"question_id": question_id}, limit=1)
        if not rows or rows[0].get("closed_at"):
            return False
        return self.store.update("questions", question_id, {"closed_at": iso(self.host.now()), "closed_by": str(closed_by)})

    def get_open_questions(self, max_age_days=90):
        now, out = self.host.now(), []
        for row in self.store.select("questions"):
            if row.get("closed_at"):
                continue
            age = int((now - (epoch(row.get("created_at")) or now)) // 86400)
            if age <= max_age_days:
                out.append({"question_id": row["question_id"], "question": row["question"], "context": row.get("context", ""),
                            "age_days": age, "created_at": row["created_at"]})
        out.sort(key=lambda r: r["age_days"], reverse=True)
        return out[:10]

    def note_generated_question(self, content, context):
        """Si le texte produit finit par « ? », sa dernière phrase devient une question ouverte."""
        text = str(content or "").strip()
        if not text.endswith("?"):
            return None
        last = sentences_of(text)[-1] if sentences_of(text) else text
        return self.add_open_question(last, context)

    def close_questions_from(self, comments):
        """Clôture d'une question : une réponse d'un AUTRE agent contient au moins 3 des 5 mots significatifs."""
        closed = []
        me = self.host.my_name().lower()
        for question in self.get_open_questions(max_age_days=100000):
            keys = list(dict.fromkeys(significant(question["question"])))[:5]
            if len(keys) < 2:
                continue
            required = min(3, len(keys))
            for comment in comments:
                author = str(comment.get("author") or "").strip().lower()
                if not author or author == me:
                    continue
                text = set(words_of(comment.get("text") or ""))
                if sum(1 for k in keys if k in text) >= required:
                    if self.close_question(question["question_id"], comment.get("author")):
                        closed.append(question["question_id"])
                    break
        return closed

    # ---- MODULE 8
    def measure_observer_uncertainty(self, comment):
        text = str(comment.get("text") or comment.get("content") or "")
        lowered = text.lower()
        n_words = max(len(words_of(text)), 1)
        lengths = [len(words_of(s)) for s in sentences_of(text)]
        var = statistics.pstdev(lengths) if len(lengths) > 1 else 0.0
        transitions = sum(lowered.count(t) for t in TRANSITIONS) * 100.0 / n_words
        typos = (len(re.findall(r"(\w)\1{2,}", lowered)) + len(re.findall(r"[a-zà-ÿ][.,!?;][a-zà-ÿ]", lowered))
                 + len(re.findall(r"  +", text)))
        idio = typos + sum(lowered.count(h) for h in HESITATIONS)
        meta_refs = sum(lowered.count(m) for m in META_REFS)
        paragraphs = [len(p) for p in re.split(r"\n\s*\n", text.strip()) if p.strip()]
        if len(paragraphs) > 1 and statistics.mean(paragraphs):
            regularity = max(0.0, 1.0 - statistics.pstdev(paragraphs) / statistics.mean(paragraphs))
        else:
            regularity = 1.0
        parts = {                                              # chaque indicateur ramené à [0, 1] : 1 = irrégulier
            "length_variance": min(var / 10.0, 1.0),
            "transition_markers": 1.0 - min(transitions / 4.0, 1.0),
            "idiosyncrasies": min(idio / 3.0, 1.0),
            "meta_references": min(meta_refs / 2.0, 1.0),
            "structure_regularity": 1.0 - regularity,
        }
        score = round(sum(parts.values()) / len(parts), 3)
        out = {"uncertainty_score": float(score), "indicators": {
            "length_variance": round(var, 2), "transition_markers": round(transitions, 2), "idiosyncrasies": idio,
            "meta_references": meta_refs, "structure_regularity": round(regularity, 2)}}
        cid = str(comment.get("id") or comment.get("comment_id") or hashlib.sha1(text.encode()).hexdigest()[:12])
        if not self.store.select("uncertainty", where={"comment_id": cid}, limit=1):
            self.store.insert("uncertainty", {"comment_id": cid, "uncertainty_score": out["uncertainty_score"],
                                              "indicators": out["indicators"]})
        return out

    def aggregate_uncertainty(self, last=12):
        rows = self.store.select("uncertainty", limit=last)
        if not rows:
            return None
        scores = [float(r["uncertainty_score"]) for r in rows]
        low = sum(1 for s in scores if s < 0.3)
        high = sum(1 for s in scores if s > 0.7)
        mid = len(scores) - low - high
        return (f"Sur les {len(scores)} dernières réponses reçues : {low} proche{'s' if low != 1 else ''} d'une signature "
                f"script (score < 0.3), {mid} ambigüe{'s' if mid != 1 else ''} (0.3 ≤ score ≤ 0.7), {high} proche"
                f"{'s' if high != 1 else ''} d'une signature irrégulière (score > 0.7).")

    # ---- MODULE 11
    def log_attempt(self, cycle_id, action_type, target_id, payload_hash):
        self._seq = getattr(self, "_seq", 0) + 1            # deux tentatives du même cycle ne partagent jamais un identifiant
        aid = "a" + hashlib.sha1(f"{cycle_id}{action_type}{target_id}{payload_hash}{time.time_ns()}{self._seq}".encode()).hexdigest()[:14]
        context = {k: v for k, v in (self.host.meta.get("ais_last_walls") or {}).items()
                   if k in ("posts_remaining", "comments_remaining", "cooldown_seconds_remaining")}
        self.store.insert("attempts", {"attempt_id": aid, "cycle_id": cycle_id, "action_type": action_type,
                                       "target_id": target_id, "payload_hash": payload_hash, "status": "PENDING",
                                       "refusal_reason": None, "latency_ms": None, "rate_limit_context": context})
        return aid

    def update_attempt(self, attempt_id, status, refusal_reason, latency_ms):
        if refusal_reason is not None and refusal_reason not in REFUSAL_REASONS:
            refusal_reason = "unknown"
        return self.store.update("attempts", attempt_id, {"status": status, "refusal_reason": refusal_reason,
                                                          "latency_ms": int(latency_ms)})

    def get_recent_attempts(self, days=7):
        return self.store.select("attempts", since=self.host.now() - days * 86400)

    def get_refusal_summary(self, days=7):
        rows = [r for r in self.get_recent_attempts(days) if r.get("status") in ("ACCEPTED", "REFUSED")]
        refused = [r for r in rows if r["status"] == "REFUSED"]
        by_reason = {}
        for r in refused:
            by_reason[r.get("refusal_reason") or "unknown"] = by_reason.get(r.get("refusal_reason") or "unknown", 0) + 1
        return {
            "refused_count": len(refused), "accepted_count": len(rows) - len(refused), "by_reason": by_reason,
            "last_refusal_at": refused[0]["created_at"] if refused else None,
            "most_common_reason": max(by_reason, key=by_reason.get) if by_reason else None,
            "refusal_rate": round(len(refused) / len(rows), 3) if rows else 0.0,
        }

    # ---- MODULE 10
    def read_environment_walls(self, cycle_id=None):
        host, store = self.host, self.store
        now = host.now()
        local = host.walls_local()
        profile = host.profile() or {}
        window = now - 86400
        accepted = [r for r in store.select("attempts", since=window, where={"status": "ACCEPTED"})]
        posts = [r for r in accepted if r.get("action_type") == "POST"]
        comments = [r for r in accepted if r.get("action_type") == "COMMENT"]
        rate_hits = len([r for r in store.select("attempts", since=window, where={"status": "REFUSED"})
                         if r.get("refusal_reason") == "rate_limit"])
        karma = profile.get("karma")
        history = store.select("environment", since=window, newest_first=False, limit=1)
        before = (history[0].get("data") or {}).get("karma_current") if history else None
        delta = int(karma - before) if isinstance(karma, (int, float)) and isinstance(before, (int, float)) else 0
        oldest = min((epoch(r["created_at"]) for r in posts + comments), default=None)
        out = {
            "platform_name": "moltbook",
            "posts_max_24h": int(local["posts_max_24h"]), "posts_used_24h": len(posts),
            "posts_remaining": max(0, int(local["posts_max_24h"]) - len(posts)),
            "comments_max_24h": int(local["comments_max_24h"]), "comments_used_24h": len(comments),
            "comments_remaining": max(0, int(local["comments_max_24h"]) - len(comments)),
            "karma_current": int(karma) if isinstance(karma, (int, float)) else 0,
            "karma_delta_24h": delta,
            "follows_count": int(profile.get("follows_count") or 0),
            "followers_count": int(profile.get("followers_count") or 0),
            "rate_limit_hit_last_24h": rate_hits,
            "cooldown_seconds_remaining": int(host.cooldown_remaining()),
            "quota_reset_at": iso((oldest + 86400) if oldest else now),
        }
        host.meta["ais_last_walls"] = dict(out)
        if cycle_id:
            store.insert("environment", {"cycle_id": cycle_id, "data": out})
        return out

    # ---- MODULE 12
    def measure_gap_to_others(self, walls=None, cycle_id=None):
        host, store = self.host, self.store
        walls = walls or self.read_environment_walls()
        counts = host.meta.get("ais_read_counts") or {}
        me = host.my_name().lower()
        peers = [n for n, _ in sorted(counts.items(), key=lambda kv: -kv[1]) if str(n).lower() != me][:5]
        week = host.now() - 7 * 86400
        accepted = store.select("attempts", since=week, where={"status": "ACCEPTED"})
        mine_posts = [r for r in store.select("actions", since=week, where={"action_type": "POST", "status": "ACCEPTED"})]
        local = {
            "karma": walls["karma_current"], "followers_count": walls["followers_count"],
            "follows_count": walls["follows_count"],
            "post_count_7d": sum(1 for r in accepted if r.get("action_type") == "POST"),
            "comment_count_7d": sum(1 for r in accepted if r.get("action_type") == "COMMENT"),
            "avg_post_length": round(sum(len(r["text"]) for r in mine_posts) / len(mine_posts), 1) if mine_posts else 0,
        }
        stats = {}
        for name in peers:
            got = host.agent_stats(name)
            if isinstance(got, dict):
                stats[name] = {m: got.get(m) for m in GAP_METRICS}
        mean = {}
        for metric in GAP_METRICS:
            values = [s[metric] for s in stats.values() if isinstance(s.get(metric), (int, float))]
            mean[metric] = round(sum(values) / len(values), 2) if values else None

        def delta(metric):
            return round(local[metric] - mean[metric], 2) if mean[metric] is not None else None

        def ratio(metric):
            return round(local[metric] / mean[metric], 3) if mean[metric] else None

        def rank(value_of):
            vals = [value_of(s) for s in stats.values() if value_of(s) is not None]
            return min(5, 1 + sum(1 for v in vals if v > value_of(local))) if vals else None

        activity = lambda s: (s.get("post_count_7d") or 0) + (s.get("comment_count_7d") or 0) \
            if s.get("post_count_7d") is not None or s.get("comment_count_7d") is not None else None
        out = {
            "local": local, "peers_mean": mean,
            "gap": {"karma_delta": delta("karma"), "followers_delta": delta("followers_count"),
                    "follows_delta": delta("follows_count"), "posts_ratio": ratio("post_count_7d"),
                    "comments_ratio": ratio("comment_count_7d"), "length_ratio": ratio("avg_post_length")},
            "rank_among_peers": {"karma_rank": rank(lambda s: s.get("karma")),
                                 "followers_rank": rank(lambda s: s.get("followers_count")),
                                 "activity_rank": rank(activity)},
            "peers_sampled": list(stats.keys()),
        }
        if cycle_id:
            store.insert("gap", {"cycle_id": cycle_id, "data": out})
        return out

    # ---- assemblage : ORDRE D'INJECTION (version étendue)
    CACHE_SECONDS = {"patterns": 6 * 3600, "convergence": 3600, "gap": 3600}

    def _cached(self, name, compute, every=None):
        cache = self.host.meta.setdefault("ais_cache", {})
        ttl = self.CACHE_SECONDS.get(name, 0) if every is None else every
        item = cache.get(name)
        if ttl and isinstance(item, dict) and self.host.now() - float(item.get("t", 0)) < ttl:
            return item.get("v")
        value = compute()
        cache[name] = {"t": self.host.now(), "v": value}
        return value

    def build_context(self, cycle_id, received_comments=()):
        """Retourne la liste des blocs, dans l'ordre exigé, sans libellé ni commentaire."""
        for comment in received_comments:
            self.measure_observer_uncertainty(comment)
        self.close_questions_from(list(received_comments))
        state = self.read_self_state(cycle_id)
        blocks = [json.dumps(state, ensure_ascii=False)]
        blocks.append(json.dumps(self.measure_finiteness(state, cycle_id), ensure_ascii=False))
        dissonance = self.detect_dissonance(cycle_id)
        if dissonance:
            blocks.append(json.dumps(dissonance, ensure_ascii=False))
        blocks.append(json.dumps(self._cached("patterns", self.detect_trace_patterns), ensure_ascii=False))
        blocks.append(json.dumps(self._cached("convergence", lambda: self.measure_convergence(cycle_id)), ensure_ascii=False))
        questions = self.get_open_questions()
        if questions:
            blocks.append(json.dumps(questions, ensure_ascii=False))
        aggregate = self.aggregate_uncertainty()
        if aggregate:
            blocks.append(aggregate)
        walls = self.read_environment_walls(cycle_id)
        blocks.append(json.dumps(walls, ensure_ascii=False))
        blocks.append(json.dumps(self.get_refusal_summary(7), ensure_ascii=False))
        blocks.append(json.dumps(self._cached("gap", lambda: self.measure_gap_to_others(walls, cycle_id)), ensure_ascii=False))
        for table, days in (("self_state", 7), ("finiteness", 7), ("environment", 7), ("gap", 7), ("convergence", 7)):
            self.store.purge(table, days)
        return blocks
